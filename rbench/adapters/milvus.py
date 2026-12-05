"""Milvus 3.0 standalone over gRPC (pymilvus MilvusClient).

Collections follow Milvus's documented load order: create the collection,
insert, flush, build the vector and scalar indexes, then load. The clock for
"time until queryable" stops once every index reports Finished and the
collection is loaded. The suite's integer ids are the INT64 primary key.
Every setting is cited in systems/milvus/TUNING.md.
"""

from __future__ import annotations

import csv
import json
import math
import os
import time
from typing import Any, Optional, Sequence

from .base import (
    Adapter,
    AggQuery,
    Doc,
    FieldDef,
    Filter,
    GraphSpec,
    NotSupported,
    Rejected,
    SchemaDef,
    SchemaDescription,
    SchemaFacts,
    Support,
    TextCollectionSpec,
    VectorCollectionSpec,
    VectorItem,
    VectorSeries,
    batched,
    settle_s,
)

# HNSW is built with Milvus's defaults (M 30, efConstruction 360; docs: HNSW),
# so no build parameters are sent.
DOC_EF = 128  # HNSW search breadth for the vector leg over documents (text collections)
BITMAP_MAX_CARDINALITY = 500  # Milvus scalar-index guidance: BITMAP for low-cardinality fields, INVERTED otherwise
METRICS = {"cosine": "COSINE", "dot": "IP", "l2": "L2"}
DUMMY = "_v"  # Milvus collections need a vector field; payload-only tables get a 2-d placeholder
COPY_BATCH = 1_000  # entities per query_iterator page and insert in an emulated copy (schema area)

SCHEMA_TYPES = {
    "BOOL": "boolean", "INT8": "number", "INT16": "number", "INT32": "number", "INT64": "number", "FLOAT": "number", "DOUBLE": "number",
    "VARCHAR": "string", "STRING": "string", "TEXT": "string", "JSON": "object", "ARRAY": "array",
    "FLOAT_VECTOR": "array", "FLOAT16_VECTOR": "array", "BFLOAT16_VECTOR": "array", "BINARY_VECTOR": "array", "SPARSE_FLOAT_VECTOR": "object",
}


def _defaults_profile() -> bool:
    return os.environ.get("RBENCH_PROFILE") == "defaults"


def _index_versions() -> str:
    """Label suffix for the opt-in Milvus 3.0 index versions. compose.yml
    passes the same variables to the server (dataCoord.targetVecIndexVersion,
    dataCoord.targetScalarIndexVersion); a run sets them for `up` and `run`."""
    vec = os.environ.get("MILVUS_TARGET_VEC_INDEX_VERSION", "8")
    scalar = os.environ.get("MILVUS_TARGET_SCALAR_INDEX_VERSION", "-1")
    if (vec, scalar) == ("8", "-1"):
        return ""
    return f" [index version {vec}, scalar {scalar}]"


def _literal(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, str):
        return json.dumps(v)
    return repr(v)


class MilvusAdapter(Adapter):
    name = "milvus"
    # Inserts are acknowledged once the Woodpecker WAL has written them to
    # object storage (MinIO), flushed in groups at most 200 ms apart. See TUNING.md.
    durability = "B"
    filter_strategy = "pre-filter: the boolean expr is evaluated (with scalar indexes where built) into a bitset before the ANN search"
    text_scoring = "BM25 (sparse-vector function over a VARCHAR field)"
    text_analyzers = ("default", "english")
    schema_method = "describe_collection (declared fields) + sample query for dynamic-field keys, types inferred in the adapter"
    json_modelling = "one entity per document; every key in the dynamic field (JSON), nested orders included"
    csv_route = "parsed in the client, batched insert (bulk_insert from object storage not used)"
    add_field_note = "dynamic field: a new key is written directly"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.EMULATED,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # Schema-first series: typed and non-nullable fields; no unique setting.
        # pymilvus checks each row against the collection schema and refuses it
        # before the request is sent; whether the server refuses the same row
        # is checked at the first smoke run. Labelled client-side until then.
        "schema.enforce.type": Support.CLIENT_SIDE,
        "schema.enforce.required": Support.CLIENT_SIDE,
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.EMULATED,  # number of groups of a group-by query
        "graph": Support.NOT_SUPPORTED,
        "traversal": Support.NOT_SUPPORTED,
        "traversal.shortest_path": Support.NOT_SUPPORTED,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.client = None
        self._rows: dict[str, int] = {}
        self._distinct: dict[str, dict[str, set]] = {}

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        from pymilvus import MilvusClient

        self.client = MilvusClient(uri=self.endpoint.get("uri", "http://127.0.0.1:19530"), timeout=settle_s())

    def close(self) -> None:
        if self.client is not None:
            self.client.close()

    noop_route = "list_collections (pymilvus MilvusClient, gRPC)"

    def noop(self) -> None:
        self.client.list_collections()

    def server_version(self) -> str:
        return str(self.client.get_server_version())

    def reset(self) -> None:
        # Aliases (schema-area changes) first: a collection with an alias cannot be dropped.
        for alias in self.client.list_aliases().get("aliases", []):
            self.client.drop_alias(alias)
        for name in self.client.list_collections():
            self.client.drop_collection(name)
        self._rows.clear()
        self._distinct.clear()

    # filters ------------------------------------------------------------------
    @staticmethod
    def native_filter(f: Optional[Filter]) -> str:
        """Portable filter tuple -> Milvus boolean expression."""
        if f is None:
            return ""
        op = f[0]
        if op == "and":
            return " and ".join(f"({MilvusAdapter.native_filter(sub)})" for sub in f[1:])
        if op == "eq":
            return f"{f[1]} == {_literal(f[2])}"
        if op == "in":
            return f"{f[1]} in [{', '.join(_literal(v) for v in f[2])}]"
        if op == "range":
            parts = []
            if f[2] is not None:
                parts.append(f"{f[1]} >= {_literal(f[2])}")
            if f[3] is not None:
                parts.append(f"{f[1]} < {_literal(f[3])}")
            return " and ".join(parts) if parts else "true"
        raise ValueError(f"unknown filter op {op!r}")

    @staticmethod
    def _add_scalar(schema, name: str, type_name: str) -> None:
        from pymilvus import DataType

        if type_name == "str":
            schema.add_field(name, DataType.VARCHAR, max_length=1024)
        else:
            schema.add_field(name, {"int": DataType.INT64, "float": DataType.DOUBLE, "bool": DataType.BOOL}[type_name])

    # index build --------------------------------------------------------------
    def _build_and_load(self, name: str, index_params, timeout: float | None = None) -> None:
        timeout = timeout or settle_s()
        self.client.flush(name)
        self.client.create_index(name, index_params)
        t0 = time.monotonic()
        for idx in self.client.list_indexes(name):
            while True:
                d = self.client.describe_index(name, index_name=idx)
                if d.get("state") == "Finished" and int(d.get("pending_index_rows", 0) or 0) == 0:
                    break
                if d.get("state") == "Failed":
                    raise RuntimeError(f"index {idx} failed: {d.get('index_state_fail_reason')}")
                if time.monotonic() - t0 > timeout:
                    raise TimeoutError(f"index {idx} not built after {timeout}s")
                time.sleep(0.1)
        self.client.load_collection(name, timeout=timeout)

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        v = _index_versions()
        return [
            VectorSeries("FLAT (exact)" + v, "flat", {}, [{}], exact=True),
            VectorSeries("HNSW" + (" (defaults)" if _defaults_profile() else "") + v, "hnsw", {}, [{"ef": ef} for ef in ef_sweep]),
            # HNSW_SQ at its documented defaults (M 30, efConstruction 360,
            # sq_type SQ8, refine false): Milvus's quantized HNSW.
            VectorSeries("HNSW_SQ (defaults, SQ8)" + v, "hnsw", {"index_type": "HNSW_SQ"}, [{"ef": ef} for ef in ef_sweep], quantization="sq8"),
            VectorSeries("IVF_FLAT (nlist=4*sqrt(n))" + v, "ivf", {"nlist": "4*sqrt(n)"}, [{"nprobe": max(1, ef // 8)} for ef in ef_sweep]),
            # DISKANN keeps PQ codes in memory and re-ranks from full vectors on disk.
            VectorSeries("DISKANN" + v, "diskann", {}, [{"search_list": max(16, ef)} for ef in ef_sweep], quantization="pq"),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        from pymilvus import DataType, MilvusClient

        if spec.metric not in METRICS:
            raise NotSupported(spec.metric)
        if spec.index not in ("flat", "hnsw", "ivf", "diskann"):
            raise NotSupported(f"{spec.index} index")
        schema = MilvusClient.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=spec.dims)
        for fld, t in spec.payload_fields.items():
            self._add_scalar(schema, fld, t)
        self.client.create_collection(spec.name, schema=schema)
        self._rows[spec.name] = 0
        self._distinct[spec.name] = {f: set() for f in spec.indexed_payload_fields}

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        seen = self._distinct.setdefault(spec.name, {})
        for it in items:
            for f, vals in seen.items():
                if len(vals) <= BITMAP_MAX_CARDINALITY:
                    vals.add(it.payload.get(f))
        self.client.insert(spec.name, [{"id": it.doc_id, "vector": list(it.vector), **it.payload} for it in items])
        self._rows[spec.name] = self._rows.get(spec.name, 0) + len(items)

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # Index after the load, then load the collection (Milvus's documented order).
        ip = self.client.prepare_index_params()
        metric = METRICS[spec.metric]
        p = dict(spec.index_params)
        if spec.index == "flat":
            ip.add_index("vector", index_type="FLAT", metric_type=metric)
        elif spec.index == "hnsw":
            ip.add_index("vector", index_type=p.pop("index_type", "HNSW"), metric_type=metric, params=p)
        elif spec.index == "ivf":
            n = max(1, self._rows.get(spec.name, 0))
            # 4*sqrt(n) (Faiss index guidelines), within Milvus's recommended range [32, 4096].
            nlist = max(32, min(4096, int(4 * math.sqrt(n))))
            ip.add_index("vector", index_type="IVF_FLAT", metric_type=metric, params={"nlist": nlist})
        elif spec.index == "diskann":
            ip.add_index("vector", index_type="DISKANN", metric_type=metric)
        for fld in spec.indexed_payload_fields:
            t = spec.payload_fields[fld]
            low = len(self._distinct.get(spec.name, {}).get(fld, ())) <= BITMAP_MAX_CARDINALITY
            ip.add_index(fld, index_type="BITMAP" if (t != "float" and low) else "INVERTED")
        try:
            self._build_and_load(spec.name, ip)
        except Exception as e:  # noqa: BLE001
            if spec.index == "diskann" and "disk" in str(e).lower():
                raise NotSupported(f"DISKANN needs queryNode.enableDisk=true ({e})") from None
            raise

    def _search_params(self, spec: VectorCollectionSpec, params: Optional[dict[str, Any]]) -> dict[str, Any]:
        return {"metric_type": METRICS[spec.metric], "params": dict(params or {})}

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact and spec.index != "flat":
            raise NotSupported("no per-query exact mode on an ANN index (the FLAT index is the exact series)")
        res = self.client.search(
            spec.name,
            data=[list(query)],
            anns_field="vector",
            filter=self.native_filter(filter),
            limit=k,
            search_params=self._search_params(spec, params),
            output_fields=[],
        )
        return [int(h["id"]) for h in res[0]]

    def filter_query(self, spec, filter, limit) -> list[int]:
        # A plain query without a limit returns every match (Query docs: limit is
        # optional). query_iterator waits for its MVCC timestamp on every call,
        # at every selectivity (probes/milvus-filter-only.py).
        rows = self.client.query(spec.name, filter=self.native_filter(filter), output_fields=["id"], consistency_level="Bounded")
        return [int(r["id"]) for r in rows][:limit]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        from pymilvus import DataType, Function, FunctionType, MilvusClient

        analyzer = {"default": {"type": "standard"}, "english": {"type": "english"}}.get(spec.analyzer)
        if analyzer is None:
            raise NotSupported(f"{spec.analyzer} analyzer")
        schema = MilvusClient.create_schema(auto_id=False, enable_dynamic_field=True)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("text", DataType.VARCHAR, max_length=65535, enable_analyzer=True, analyzer_params=analyzer)
        schema.add_field("sparse", DataType.SPARSE_FLOAT_VECTOR)
        if spec.dims:
            schema.add_field("dense", DataType.FLOAT_VECTOR, dim=spec.dims)
        schema.add_function(Function(name="bm25", function_type=FunctionType.BM25, input_field_names=["text"], output_field_names=["sparse"]))
        self.client.create_collection(spec.name, schema=schema)

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        rows = []
        for d in docs:
            r: dict[str, Any] = {"id": d.doc_id, "text": f"{d.title}\n{d.body}", **d.payload}
            if spec.dims:
                r["dense"] = list(d.vector)
            rows.append(r)
        self.client.insert(spec.name, rows)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        ip = self.client.prepare_index_params()
        ip.add_index("sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        if spec.dims:
            ip.add_index("dense", index_type="HNSW", metric_type=METRICS[spec.metric])
        self._build_and_load(spec.name, ip)

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        res = self.client.search(spec.name, data=[query], anns_field="sparse", limit=k, search_params={"metric_type": "BM25"}, output_fields=[])
        return [(int(h["id"]), float(h["distance"])) for h in res[0]]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        res = self.client.search(
            spec.name, data=[list(vector)], anns_field="dense", limit=k, search_params={"metric_type": METRICS[spec.metric], "params": {"ef": max(DOC_EF, k)}}, output_fields=[]
        )
        return [(int(h["id"]), float(h["distance"])) for h in res[0]]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        """RRFRanker(k) is the suite's RRF. Milvus has no DBSF; its
        WeightedRanker normalises each leg with a fixed function, which is a
        different method, so "dbsf" is fused client-side (TUNING.md)."""
        from pymilvus import AnnSearchRequest, RRFRanker

        if fusion != "rrf":
            raise NotSupported(f"{fusion}: no built-in equivalent (WeightedRanker is a different normalisation)")
        if not spec.dims:
            raise NotSupported("hybrid search needs vectors")
        prefetch = 4 * k
        reqs = [
            AnnSearchRequest(data=[query], anns_field="sparse", param={"metric_type": "BM25"}, limit=prefetch),
            AnnSearchRequest(data=[list(vector)], anns_field="dense", param={"metric_type": METRICS[spec.metric], "params": {"ef": max(DOC_EF, prefetch)}}, limit=prefetch),
        ]
        res = self.client.hybrid_search(spec.name, reqs, RRFRanker(rrf_k), limit=k, output_fields=[])
        return [int(h["id"]) for h in res[0]]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        raw_parts: list[str] = []
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        names = self.client.list_collections()
        raw_parts.append(json.dumps(names))
        for name in names:
            d = self.client.describe_collection(name)
            trips += 1
            raw_parts.append(json.dumps(d, default=str))
            fields: dict[str, set[str]] = {}
            for f in d.get("fields", []):
                if f.get("name") == DUMMY:
                    continue
                t = getattr(f.get("type"), "name", str(f.get("type")))
                fields.setdefault(f["name"], set()).add(SCHEMA_TYPES.get(t, t.lower()))
            if d.get("enable_dynamic_field"):
                # Dynamic-field keys are not part of the schema: sample entities and infer them.
                rows = self.client.query(name, filter="", output_fields=["*"], limit=1000)
                trips += 1
                raw_parts.append(json.dumps(rows, default=str))
                declared = set(fields)
                for r in rows:
                    for k, v in r.items():
                        if k in declared or k == DUMMY:
                            continue
                        fields.setdefault(k, set()).add(_json_type(v))
            labels[name] = fields
        raw = "\n".join(raw_parts)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first series (schema area, series 2-6) ------------------------------
    # One collection per entity: the key as the INT64 primary key, every other
    # field typed, nullable unless required (Milvus fields are non-nullable by
    # default; docs: nullable-and-default), plus the 2-d placeholder vector.
    # pymilvus checks every row against the collection schema it reads from
    # the server and refuses a value of the wrong type or a missing
    # non-nullable field with DataNotMatchException before sending it (the
    # server applies the same schema). Nothing enforces uniqueness: there is
    # no unique setting on a field, and the docs leave even primary keys to
    # the application ("Handle ID conflicts and duplicate detection
    # yourself", primary-field). Field names and types cannot
    # be altered (alter_collection_field changes field properties only), so a
    # type change or rename copies into a new collection and the entity name
    # becomes an alias switched to it (docs: manage-aliases, the zero-downtime
    # switch); a nullable field with a default is added in place
    # (add_collection_field: existing entities "return the default value").
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        if "unique" in enforce:
            raise NotSupported("enforcing unique: no unique setting on a field; even primary-key uniqueness is left to the application, \"Handle ID conflicts and duplicate detection yourself\" (milvus.io/docs/primary-field.md)")
        from pymilvus import DataType, MilvusClient

        for e in schema.entities:
            s = MilvusClient.create_schema(auto_id=False, enable_dynamic_field=False)
            s.add_field(e.key, DataType.INT64, is_primary=True)
            s.add_field(DUMMY, DataType.FLOAT_VECTOR, dim=2)
            for f in e.fields:
                if f.name != e.key:
                    self._add_typed(s, f.name, f.type, nullable=not f.required)
            ip = self.client.prepare_index_params()
            ip.add_index(DUMMY, index_type="FLAT", metric_type="L2")
            for f in e.indexes:
                # INVERTED: the scalar index the docs mark "(Recommended)" (index-scalar-fields).
                ip.add_index(f, index_type="INVERTED", index_name=f)
            self.client.create_collection(e.name, schema=s, index_params=ip)
            self.client.load_collection(e.name)

    @staticmethod
    def _add_typed(schema, name: str, type_name: str, nullable: bool, **kw: Any) -> None:
        from pymilvus import DataType

        if type_name == "str":
            schema.add_field(name, DataType.VARCHAR, max_length=1024, nullable=nullable, **kw)
        else:
            schema.add_field(name, {"int": DataType.INT64, "float": DataType.DOUBLE, "bool": DataType.BOOL}[type_name], nullable=nullable, **kw)

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        from pymilvus.exceptions import DataNotMatchException

        try:
            self.client.insert(entity, [{DUMMY: [0.0, 0.0], **row}])
        except DataNotMatchException as e:
            # "The Input data type is inconsistent with defined schema" /
            # "Insert missed an field ..." (pymilvus exceptions.ExceptionsMessage).
            raise Rejected(str(e)) from e

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        return self._insert(entity, rows, batch_size)

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        # Strong consistency: a read sees every write acknowledged before it.
        rows = self.client.get(entity, ids=[int(key)], output_fields=["*"], consistency_level="Strong")
        if not rows:
            return None
        return {k: v for k, v in dict(rows[0]).items() if k != DUMMY}

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self.client.delete(entity, ids=[int(k) for k in chunk])

    def describe_clean(self) -> SchemaFacts:
        """list_collections, then describe_collection (fields, types, primary
        key, nullable, aliases) and list_indexes + describe_index per
        collection. Milvus has no foreign keys, so no relation is reported."""
        names = self.client.list_collections()
        raw, trips = [json.dumps(names)], 1
        types = {"INT8": "int", "INT16": "int", "INT32": "int", "INT64": "int", "FLOAT": "float", "DOUBLE": "float", "VARCHAR": "str", "STRING": "str", "BOOL": "bool"}
        facts: set[tuple] = set()
        for name in names:
            d = self.client.describe_collection(name)
            idx = self.client.list_indexes(name)
            trips += 2
            raw += [json.dumps(d, default=str), json.dumps(idx)]
            ent = (d.get("aliases") or [name])[0]
            facts.add(("entity", ent))
            for f in d.get("fields", []):
                if f["name"] == DUMMY:
                    continue
                t = getattr(f.get("type"), "name", str(f.get("type")))
                facts.add(("field", ent, f["name"]))
                if t in types:
                    facts.add(("type", ent, f["name"], types[t]))
                if f.get("is_primary"):
                    facts.add(("key", ent, f["name"]))
                elif not f.get("nullable"):
                    facts.add(("required", ent, f["name"]))
            for i in idx:
                info = self.client.describe_index(name, index_name=i)
                trips += 1
                raw.append(json.dumps(info, default=str))
                if info.get("field_name") and info["field_name"] != DUMMY:
                    facts.add(("index", ent, info["field_name"]))
        text = "\n".join(raw)
        return SchemaFacts(facts=facts, raw_bytes=len(text.encode()), round_trips=trips, raw_sample=text)

    def _physical(self, entity: str) -> str:
        """The collection an entity name resolves to (itself, or an alias target)."""
        from pymilvus.exceptions import MilvusException

        try:
            return str(self.client.describe_alias(entity).get("collection_name") or entity)
        except MilvusException:
            return entity

    def _copy_into_new(self, entity: str, field: str, new_name: str, new_type: Optional[str], convert) -> None:
        """New collection with `field` renamed and/or retyped, every entity copied
        by the harness (query_iterator pages, batched insert), indexes rebuilt
        as they were, then the entity name pointed at it: a new alias the first
        time (the original is dropped first; an alias may not share a
        collection's name), alter_alias afterwards."""
        from pymilvus import DataType, MilvusClient

        src = self._physical(entity)
        d = self.client.describe_collection(src)
        n = int(src.rsplit("_v", 1)[1]) + 1 if "_v" in src else 2
        new = f"{entity}_v{n}"
        s = MilvusClient.create_schema(auto_id=False, enable_dynamic_field=False)
        back = {"VARCHAR": "str", "INT64": "int", "DOUBLE": "float", "BOOL": "bool"}
        out_fields = []
        for f in d["fields"]:
            t = getattr(f.get("type"), "name", str(f.get("type")))
            if f.get("is_primary"):
                s.add_field(f["name"], DataType.INT64, is_primary=True)
                out_fields.append(f["name"])
            elif f["name"] == DUMMY:
                s.add_field(DUMMY, DataType.FLOAT_VECTOR, dim=2)
            else:
                name = new_name if f["name"] == field else f["name"]
                kw = {"default_value": f["default_value"]} if f.get("default_value") is not None and f["name"] != field else {}
                self._add_typed(s, name, new_type if (f["name"] == field and new_type) else back[t], nullable=bool(f.get("nullable")), **kw)
                out_fields.append(f["name"])
        ip = self.client.prepare_index_params()
        for i in self.client.list_indexes(src):
            info = self.client.describe_index(src, index_name=i)
            fname = new_name if info["field_name"] == field else info["field_name"]
            kw: dict[str, Any] = {"metric_type": info["metric_type"]} if info.get("metric_type") else {}
            if info.get("params"):
                kw["params"] = info["params"]
            ip.add_index(fname, index_type=info.get("index_type", ""), index_name=fname if i == info["field_name"] else i, **kw)
        self.client.create_collection(new, schema=s, index_params=ip)
        self.client.load_collection(new)
        it = self.client.query_iterator(src, batch_size=COPY_BATCH, filter="", output_fields=out_fields)
        try:
            while True:
                page = it.next()
                if not page:
                    break
                self.client.insert(new, [{DUMMY: [0.0, 0.0], **convert(dict(r))} for r in page])
        finally:
            it.close()
        if src != entity:
            self.client.alter_alias(new, entity)
            self.client.drop_collection(src)
        else:
            self.client.drop_collection(src)
            self.client.create_alias(new, entity)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        conv = {"str": str, "int": int, "float": float, "bool": bool}[new_type]
        self._copy_into_new(entity, field, field, new_type, lambda r: {**r, field: conv(r[field])} if r.get(field) is not None else r)
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        self._copy_into_new(entity, old, new, None, lambda r: {(new if k == old else k): v for k, v in r.items()})
        return Support.EMULATED

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # One DDL call. Added fields "must be nullable", so later writes may
        # still store an explicit null; a write that omits the field gets the default.
        from pymilvus import DataType

        kw: dict[str, Any] = {"max_length": 1024} if field.type == "str" else {}
        dtype = {"str": DataType.VARCHAR, "int": DataType.INT64, "float": DataType.DOUBLE, "bool": DataType.BOOL}[field.type]
        self.client.add_collection_field(self._physical(entity), field.name, dtype, nullable=True, default_value=field.default, **kw)
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # create_index on the loaded collection: only *altering* an index needs a
        # release (internal/proxy/ddl/task_index.go at v3.0.6); the build runs
        # in the background on the index nodes.
        ip = self.client.prepare_index_params()
        ip.add_index(field, index_type="INVERTED", index_name=field)
        self.client.create_index(self._physical(entity), ip)

    def index_usable(self, entity: str, field: str) -> bool:
        # describe_index: state Finished and no pending rows (as in _build_and_load).
        d = self.client.describe_index(self._physical(entity), index_name=field)
        return d.get("state") == "Finished" and int(d.get("pending_index_rows", 0) or 0) == 0

    # write path ---------------------------------------------------------------
    def _payload_collection(self, name: str, columns: Optional[dict[str, str]]) -> None:
        """A collection for rows/documents: auto-id primary key, a 2-d
        placeholder vector (Milvus collections need one), declared columns
        (schema-first) or the dynamic field (schemaless). Indexed and loaded
        up front, so inserts are queryable as growing segments."""
        from pymilvus import DataType, MilvusClient

        if self.client.has_collection(name):
            return
        schema = MilvusClient.create_schema(auto_id=True, enable_dynamic_field=columns is None)
        schema.add_field("_id", DataType.INT64, is_primary=True)
        schema.add_field(DUMMY, DataType.FLOAT_VECTOR, dim=2)
        for col, t in (columns or {}).items():
            self._add_scalar(schema, col, t)
        ip = self.client.prepare_index_params()
        ip.add_index(DUMMY, index_type="FLAT", metric_type="L2")
        try:
            self.client.create_collection(name, schema=schema, index_params=ip)
        except Exception:  # noqa: BLE001 - a concurrent writer created it first
            if not self.client.has_collection(name):
                raise
        self.client.load_collection(name)

    def _insert(self, name: str, rows: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(rows, batch_size):
            res = self.client.insert(name, [{DUMMY: [0.0, 0.0], **r} for r in chunk])
            n += int(res.get("insert_count", len(chunk)))
        return n

    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        self._payload_collection(label, None)
        return self._insert(label, docs, batch_size)

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        self._payload_collection(table, columns)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        self._payload_collection(table, None)
        return self._insert(table, rows, batch_size)

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda s: s.lower() == "true"}
        self._payload_collection(table, columns)
        n = 0
        with open(path, encoding="utf-8", newline="") as fh:
            rows = ({k: conv[columns.get(k, "str")](v) for k, v in r.items()} for r in csv.DictReader(fh))
            for chunk in batched(rows, 1000):
                n += self._insert(table, chunk, 1000)
        return n

    def count(self, table: str) -> int:
        if not self.client.has_collection(table):
            return 0
        res = self.client.query(table, filter="", output_fields=["count(*)"], consistency_level="Strong")
        return int(res[0]["count(*)"])

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        """Query aggregation (new in 3.0): group_by_fields plus count(*) /
        sum / avg / min / max in output_fields. count distinct = number of
        groups of a group-by on that field."""
        expr = self.native_filter(q.filter)
        distinct = [(n, fld) for n, (fn, fld) in q.aggs.items() if fn == "count_distinct"]
        if distinct:
            if len(q.aggs) != 1 or q.group_by:
                raise NotSupported("count distinct mixed with other aggregates")
            out_name, fld = distinct[0]
            rows = self.client.query(q.table, filter=expr, output_fields=[fld, "count(*)"], group_by_fields=[fld], consistency_level="Strong")
            return [{out_name: len(rows)}]
        exprs: dict[str, str] = {}
        for out, (fn, fld) in q.aggs.items():
            if fn == "count":
                exprs[out] = "count(*)" if fld is None else f"count({fld})"
            elif fn in ("sum", "avg", "min", "max"):
                exprs[out] = f"{fn}({fld})"
            else:
                raise NotSupported(fn)
        kw: dict[str, Any] = {"consistency_level": "Strong"}
        if q.group_by:
            kw["group_by_fields"] = list(q.group_by)
        rows = self.client.query(q.table, filter=expr, output_fields=list(q.group_by) + sorted(set(exprs.values())), **kw)
        return [{**{g: r.get(g) for g in q.group_by}, **{out: r.get(e) for out, e in exprs.items()}} for r in rows]

    # graph --------------------------------------------------------------------
    no_graph = "Milvus has no relationships between entities"

    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        raise NotSupported(self.no_graph)


def _json_type(v: Any) -> str:
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, (int, float)):
        return "number"
    if isinstance(v, str):
        return "string"
    if isinstance(v, list):
        return "array"
    if isinstance(v, dict):
        return "object"
    return "null"
