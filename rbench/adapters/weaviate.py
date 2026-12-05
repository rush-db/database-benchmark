"""Weaviate 1.40 over gRPC (weaviate-client v4), REST only for raw introspection.

Vectors are supplied by the client (`Configure.Vectors.self_provided`, no
vectorizer module), quantization is left at the server default (none) except
in the labelled RQ series, HNSW is built with Weaviate's defaults, and objects
are imported with the client's batch API. The tuned stack runs with
ASYNC_INDEXING on, so an import is acknowledged before its vectors are indexed;
the adapter waits for the indexing queue before the clock stops. Object UUIDs are derived
from the suite's integer ids (UUID(int=doc_id)), so results map back to ids
without reading properties. Every setting is cited in systems/weaviate/TUNING.md.
"""

from __future__ import annotations

import csv
import os
import time
import uuid
from typing import Any, Optional, Sequence

import httpx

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

HNSW_M = 32  # maxConnections, Weaviate's default
HNSW_EF_CONSTRUCTION = 128  # Weaviate's default
DYNAMIC_THRESHOLD = 10_000  # Weaviate's default flat -> HNSW switch point
GROUP_LIMIT = 1_000_000
COPY_BATCH = 1_000  # objects per iterator page and per batch in an emulated copy or backfill (schema area)

SCHEMA_TYPES = {
    "text": "string", "uuid": "string", "date": "string", "blob": "string", "geoCoordinates": "object", "phoneNumber": "object",
    "int": "number", "number": "number", "boolean": "boolean", "object": "object",
}


def _defaults_profile() -> bool:
    return os.environ.get("RBENCH_PROFILE") == "defaults"


def _class(name: str) -> str:
    """Weaviate collection names start with a capital letter."""
    return name[:1].upper() + name[1:]


def _uuid(doc_id: int) -> uuid.UUID:
    return uuid.UUID(int=int(doc_id))


def _ref_name(relation: str) -> str:
    """Cross-reference property name for a relation type (LIVES_AT -> lives_at)."""
    return relation.lower()


class WeaviateAdapter(Adapter):
    name = "weaviate"
    # The LSM write-ahead logs are written (not fsynced) before a batch is
    # acknowledged; fsync happens in the background flush cycle. See TUNING.md.
    durability = "C"
    filter_strategy = "acorn (Weaviate's default filterStrategy since 1.34); below flatSearchCutoff (40,000 matches) a flat scan of the allow-list"
    text_scoring = "BM25F"
    text_analyzers = ("default", "english")
    schema_method = "GET /v1/schema (auto-schema on)"
    json_modelling = "one object per document; nested objects as auto-schema object / object[] properties"
    csv_route = "parsed in the client, batch import (Weaviate has no CSV import)"
    add_field_note = "auto-schema: a new property is added on first write"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # Schema-first series: typed properties reject a mismatched value; no
        # required or unique setting. Index on loaded data: runtime reindex.
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.NOT_SUPPORTED,
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.BUILTIN,
        # The runtime reindex endpoint is in the 1.40.5 OpenAPI spec, but 1.40.5
        # refuses submissions unless RUNTIME_REINDEX_ENABLED is set, which no
        # configuration doc lists (see create_index): not supported.
        "schema.index": Support.NOT_SUPPORTED,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.EMULATED,  # number of groups of a groupBy
        "graph": Support.NOT_SUPPORTED,
        "traversal": Support.NOT_SUPPORTED,
        "traversal.shortest_path": Support.NOT_SUPPORTED,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.client = None
        self.http: Optional[httpx.Client] = None
        self._ef: dict[str, int] = {}
        self._strategy: dict[str, str] = {}
        self._sweep: list[int] = []
        self._types: dict[str, dict[str, str]] = {}
        self._keys: dict[str, str] = {}  # collection -> key field (schema-first series)
        self._relations: list = []  # RelationDef of the declared schema

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        import weaviate
        from weaviate.classes.init import AdditionalConfig, Timeout

        host = self.endpoint.get("host", "127.0.0.1")
        port = int(self.endpoint.get("http_port", 18080))
        self.client = weaviate.connect_to_local(
            host=host,
            port=port,
            grpc_port=int(self.endpoint.get("grpc_port", 18051)),
            additional_config=AdditionalConfig(timeout=Timeout(init=30, query=int(settle_s()), insert=int(settle_s()))),
            skip_init_checks=False,
        )
        self.http = httpx.Client(base_url=f"http://{host}:{port}", timeout=httpx.Timeout(settle_s()))

    def close(self) -> None:
        if self.client is not None:
            self.client.close()
        if self.http is not None:
            self.http.close()

    noop_route = "is_ready (weaviate-client, REST; queries use gRPC)"

    def noop(self) -> None:
        self.client.is_ready()

    def server_version(self) -> str:
        assert self.http is not None
        return self.http.get("/v1/meta").json().get("version", "unknown")

    def reset(self) -> None:
        # Aliases (schema-area changes) first: they outlive their collection.
        for alias in self.client.alias.list_all() or {}:
            self.client.alias.delete(alias_name=alias)
        self.client.collections.delete_all()
        self._keys.clear()
        self._relations = []
        self._ef.clear()
        self._strategy.clear()
        self._types.clear()

    # filters ------------------------------------------------------------------
    @staticmethod
    def native_filter(f: Optional[Filter]):
        """Portable filter tuple -> weaviate.classes.query.Filter."""
        from weaviate.classes.query import Filter as F

        if f is None:
            return None
        op = f[0]
        if op == "and":
            return F.all_of([WeaviateAdapter.native_filter(sub) for sub in f[1:]])
        prop = F.by_property(f[1])
        if op == "eq":
            return prop.equal(f[2])
        if op == "in":
            return prop.contains_any(list(f[2]))
        if op == "range":
            parts = []
            if f[2] is not None:
                parts.append(F.by_property(f[1]).greater_or_equal(f[2]))
            if f[3] is not None:
                parts.append(F.by_property(f[1]).less_than(f[3]))
            return parts[0] if len(parts) == 1 else F.all_of(parts)
        raise ValueError(f"unknown filter op {op!r}")

    @staticmethod
    def _property(name: str, type_name: str, indexed: bool = True):
        from weaviate.classes.config import DataType, Property, Tokenization

        dt = {"str": DataType.TEXT, "int": DataType.INT, "float": DataType.NUMBER, "bool": DataType.BOOL}[type_name]
        kw: dict[str, Any] = {"index_filterable": indexed}
        if dt == DataType.TEXT:
            # Categorical strings: `field` tokenization keeps the whole value as one token.
            kw.update(tokenization=Tokenization.FIELD, index_searchable=False)
        if dt in (DataType.INT, DataType.NUMBER):
            kw["index_range_filters"] = indexed
        return Property(name=name, data_type=dt, **kw)

    # import -------------------------------------------------------------------
    def _import(self, name: str, objects: Sequence[tuple[Optional[uuid.UUID], dict, Optional[Sequence[float]]]], batch_size: int, strict: bool = True) -> int:
        """Client batch import (fixed size, the suite's batch size). Returns
        the number of objects stored; failures are counted, not hidden."""
        col = self.client.collections.use(name)
        with col.batch.fixed_size(batch_size=max(1, batch_size)) as batch:
            for oid, props, vec in objects:
                batch.add_object(properties=props, uuid=oid, vector=list(vec) if vec is not None else None)
        failed = col.batch.failed_objects
        if failed and strict:
            raise RuntimeError(f"batch import failed: {failed[0].message}")
        return len(objects) - len(failed)

    def _wait_indexed(self, name: str, timeout: float | None = None) -> None:
        """Shards READY and, with ASYNC_INDEXING on, the vector queue empty."""
        assert self.http is not None
        timeout = timeout or settle_s()
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            nodes = self.http.get("/v1/nodes", params={"output": "verbose", "collection": name}).json().get("nodes", [])
            shards = [s for n in nodes for s in (n.get("shards") or []) if s.get("class") == name]
            if shards and all(s.get("vectorQueueLength", 0) == 0 and s.get("vectorIndexingStatus", "READY") == "READY" for s in shards):
                return
            time.sleep(0.1)
        raise TimeoutError(f"{name}: indexing queue not empty after {timeout}s")

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        self._sweep = list(ef_sweep)
        sweep = [{"ef": ef} for ef in ef_sweep]
        if _defaults_profile():
            return [
                VectorSeries("flat (exact)", "flat", {}, [{}], exact=True),
                VectorSeries("hnsw (defaults, dynamic ef)", "hnsw", {}, [{}]),
            ]
        build = {"max_connections": HNSW_M, "ef_construction": HNSW_EF_CONSTRUCTION}
        return [
            VectorSeries("flat (exact)", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw", "hnsw", build, sweep),
            VectorSeries(f"dynamic (flat until {DYNAMIC_THRESHOLD:,} objects, then hnsw)", "dynamic", {**build, "threshold": DYNAMIC_THRESHOLD}, sweep),
            # Rotational quantization, the compression Weaviate recommends, at
            # its defaults (8 bits, rescoreLimit 20 on HNSW).
            VectorSeries("hnsw + rq (8-bit, rescoreLimit 20, vendor defaults)", "hnsw", {**build, "quantizer": "rq"}, sweep, quantization="rq8"),
        ]

    @staticmethod
    def _distance(metric: str):
        from weaviate.classes.config import VectorDistances

        try:
            return {"cosine": VectorDistances.COSINE, "dot": VectorDistances.DOT, "l2": VectorDistances.L2_SQUARED}[metric]
        except KeyError:
            raise NotSupported(metric) from None

    def _index_config(self, index: str, params: dict[str, Any], metric: str):
        from weaviate.classes.config import Configure

        dist = self._distance(metric)
        hnsw = Configure.VectorIndex.hnsw(
            distance_metric=dist,
            max_connections=params.get("max_connections"),
            ef_construction=params.get("ef_construction"),
            quantizer=Configure.VectorIndex.Quantizer.rq() if params.get("quantizer") == "rq" else None,
        )
        if index == "flat":
            return Configure.VectorIndex.flat(distance_metric=dist)
        if index == "hnsw":
            return hnsw
        if index == "dynamic":
            return Configure.VectorIndex.dynamic(distance_metric=dist, threshold=params.get("threshold"), hnsw=hnsw, flat=Configure.VectorIndex.flat(distance_metric=dist))
        raise NotSupported(f"{index} index")

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        from weaviate.classes.config import Configure

        name = _class(spec.name)
        props = [self._property(f, t, indexed=f in spec.indexed_payload_fields) for f, t in spec.payload_fields.items()]
        try:
            self.client.collections.create(
                name,
                vector_config=Configure.Vectors.self_provided(vector_index_config=self._index_config(spec.index, dict(spec.index_params), spec.metric)),
                properties=props,
            )
        except Exception as e:  # noqa: BLE001
            if "async indexing" in str(e):
                raise NotSupported("the dynamic index needs ASYNC_INDEXING=true (the stack runs with WEAVIATE_ASYNC_INDEXING=false)") from None
            raise
        self._types[name] = dict(spec.payload_fields)

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        self._import(_class(spec.name), [(_uuid(it.doc_id), dict(it.payload), it.vector) for it in items], batch_size=len(items))

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        self._wait_indexed(_class(spec.name))

    def _set_ef(self, name: str, ef: int, dynamic: bool = False) -> None:
        """`ef` is a mutable collection setting in Weaviate, not a query parameter."""
        from weaviate.classes.config import Reconfigure

        if self._ef.get(name) == ef:
            return
        col = self.client.collections.use(name)
        vic = Reconfigure.VectorIndex.hnsw(ef=ef)
        if dynamic:
            vic = Reconfigure.VectorIndex.dynamic(hnsw=vic)
        col.config.update(vector_config=Reconfigure.Vectors.update(name="default", vector_index_config=vic))
        deadline = time.monotonic() + settle_s()
        while True:
            vic = col.config.get().vector_config["default"].vector_index_config
            current = getattr(vic, "ef", None) if not hasattr(vic, "hnsw") else getattr(vic.hnsw, "ef", None)
            if current == ef:
                break
            if time.monotonic() > deadline:
                raise TimeoutError(f"{name}: ef={ef} not applied after {settle_s():.0f} s")
            time.sleep(0.05)
        self._ef[name] = ef

    def filter_routes(self) -> list[tuple[str, dict[str, Any], str]]:
        # filterStrategy pathseer (since 1.40): "the fastest strategy, or within
        # a few percent of the fastest" in Weaviate's own filtering benchmarks,
        # with ACORN "faster for sparse filters that are negatively correlated
        # with the query" (concepts/filtering). The default (acorn) is the
        # main series; pathseer is measured over the same ef sweep.
        if _defaults_profile():
            return []
        return [(f"hnsw + pathseer ef={ef}", {"ef": ef, "filter_strategy": "pathseer"}, Support.BUILTIN.value) for ef in self._sweep]

    def _set_filter_strategy(self, name: str, strategy: str) -> None:
        """filterStrategy is a mutable collection setting, like ef."""
        from weaviate.classes.config import Reconfigure, VectorFilterStrategy

        if self._strategy.get(name, "acorn") == strategy:
            return
        col = self.client.collections.use(name)
        col.config.update(vector_config=Reconfigure.Vectors.update(name="default", vector_index_config=Reconfigure.VectorIndex.hnsw(filter_strategy=VectorFilterStrategy(strategy))))
        deadline = time.monotonic() + settle_s()
        while True:
            vic = col.config.get().vector_config["default"].vector_index_config
            if str(getattr(getattr(vic, "filter_strategy", None), "value", getattr(vic, "filter_strategy", ""))) == strategy:
                break
            if time.monotonic() > deadline:
                raise TimeoutError(f"{name}: filterStrategy {strategy} not applied after {settle_s():.0f} s")
            time.sleep(0.05)
        self._strategy[name] = strategy

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        unindexed = [f for f in _fields(filter) if f not in spec.indexed_payload_fields]
        if unindexed:
            raise NotSupported(f"Weaviate filters only through its inverted index; {', '.join(sorted(set(unindexed)))} not indexFilterable")
        if exact and spec.index != "flat":
            raise NotSupported("no per-query exact mode on an HNSW index (the flat index is the exact series)")
        name = _class(spec.name)
        if params and "ef" in params and spec.index in ("hnsw", "dynamic"):
            self._set_ef(name, int(params["ef"]), dynamic=spec.index == "dynamic")
        if filter is not None and spec.index == "hnsw":
            self._set_filter_strategy(name, (params or {}).get("filter_strategy", "acorn"))
        resp = self.client.collections.use(name).query.near_vector(near_vector=list(query), limit=k, filters=self.native_filter(filter), return_properties=[])
        return [o.uuid.int for o in resp.objects]

    def filter_query(self, spec, filter, limit) -> list[int]:
        unindexed = [f for f in _fields(filter) if f not in spec.indexed_payload_fields]
        if unindexed:
            raise NotSupported(f"Weaviate filters only through its inverted index; {', '.join(sorted(set(unindexed)))} not indexFilterable")
        resp = self.client.collections.use(_class(spec.name)).query.fetch_objects(filters=self.native_filter(filter), limit=limit, return_properties=[])
        return [o.uuid.int for o in resp.objects]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        from weaviate.classes.config import Configure, DataType, Property, Tokenization

        if spec.analyzer != "default":
            raise NotSupported(
                f"{spec.analyzer} analyzer: Weaviate has no stemming tokenizer; its default (`word` tokenization, `en` stop-word preset) is the closest match"
            )
        props = [
            Property(name="title", data_type=DataType.TEXT, tokenization=Tokenization.WORD),
            Property(name="body", data_type=DataType.TEXT, tokenization=Tokenization.WORD),
            Property(name="topic", data_type=DataType.INT),
            Property(name="year", data_type=DataType.INT),
        ]
        if spec.dims:
            params = {} if _defaults_profile() else {"max_connections": HNSW_M, "ef_construction": HNSW_EF_CONSTRUCTION}
            vc = Configure.Vectors.self_provided(vector_index_config=self._index_config("hnsw", params, spec.metric))
        else:
            vc = Configure.Vectors.self_provided(vector_index_config=Configure.VectorIndex.flat())
        self.client.collections.create(_class(spec.name), vector_config=vc, properties=props)

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        objs = [(_uuid(d.doc_id), {"title": d.title, "body": d.body, **d.payload}, d.vector if spec.dims else None) for d in docs]
        self._import(_class(spec.name), objs, batch_size=len(objs))

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._wait_indexed(_class(spec.name))

    def text_search(self, spec, query: str, k: int) -> list[int]:
        resp = self.client.collections.use(_class(spec.name)).query.bm25(query=query, query_properties=["title", "body"], limit=k, return_properties=[])
        return [o.uuid.int for o in resp.objects]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        resp = self.client.collections.use(_class(spec.name)).query.near_vector(near_vector=list(vector), limit=k, return_properties=[])
        return [o.uuid.int for o in resp.objects]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        """rrf -> rankedFusion (constant 60 over 0-based ranks, not settable);
        dbsf -> relativeScoreFusion (min-max per leg, close to but not DBSF)."""
        from weaviate.classes.query import HybridFusion

        if fusion == "rrf":
            if rrf_k != 60:
                raise NotSupported("rankedFusion's constant is fixed")
            ft = HybridFusion.RANKED
        elif fusion == "dbsf":
            ft = HybridFusion.RELATIVE_SCORE
        else:
            raise NotSupported(f"{fusion} fusion")
        resp = self.client.collections.use(_class(spec.name)).query.hybrid(
            query=query, vector=list(vector), alpha=0.5, fusion_type=ft, query_properties=["title", "body"], limit=k, return_properties=[]
        )
        return [o.uuid.int for o in resp.objects]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        assert self.http is not None
        r = self.http.get("/v1/schema")
        raw = r.text
        labels: dict[str, dict[str, set[str]]] = {}
        for cls in r.json().get("classes", []):
            fields: dict[str, set[str]] = {}
            for p in cls.get("properties", []):
                for dt in p.get("dataType", []):
                    t = "array" if dt.endswith("[]") else SCHEMA_TYPES.get(dt, dt)
                    fields.setdefault(p["name"], set()).add(t)
            labels[cls["class"]] = fields
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=1, raw_sample=raw)

    # schema-first series (schema area, series 2-6) ------------------------------
    # Collections are declared with typed properties. A value that does not
    # match a declared property's type is refused with 422 "invalid object:
    # invalid integer property ..." (usecases/objects/validation, v1.40.5);
    # auto-schema adds only missing properties and also throws "if an object
    # being added contains a property that conflicts with an existing schema
    # type" (config-refs/collections#auto-schema), so the server-wide
    # AUTOSCHEMA_ENABLED setting does not change the type rule. There is no
    # required or unique property setting. The key is the object UUID (`id` is
    # a reserved property name), relations are cross-reference properties.
    # Property name and dataType are not mutable (config-refs/collections), so
    # a type change or rename goes into a new collection, copied by the
    # harness, and the entity name becomes a collection alias switched to it
    # (manage-collections/collection-aliases: create, import, update the
    # alias); a new property is added in place and the default backfilled.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        from weaviate.classes.config import Configure, ReferenceProperty

        for rule in enforce:
            if rule in ("required", "unique"):
                raise NotSupported(f"enforcing {rule}: Weaviate properties have no required or unique setting (docs.weaviate.io/weaviate/config-refs/collections)")
        for e in schema.entities:
            props = [self._schema_property(f.name, f.type, indexed=f.name in e.indexes) for f in e.fields if f.name != e.key]
            refs = [ReferenceProperty(name=_ref_name(r.name), target_collection=_class(r.target)) for r in schema.relations if r.source == e.name]
            self.client.collections.create(_class(e.name), vector_config=Configure.Vectors.self_provided(), properties=props, references=refs or None)
            self._keys[_class(e.name)] = e.key
        self._relations = list(schema.relations)

    @staticmethod
    def _schema_property(name: str, type_name: str, indexed: bool):
        """A declared field: filterable (and range) index only where the schema
        declares a secondary index; text kept as one token, not searchable."""
        from weaviate.classes.config import DataType, Property, Tokenization

        dt = {"str": DataType.TEXT, "int": DataType.INT, "float": DataType.NUMBER, "bool": DataType.BOOL}[type_name]
        kw: dict[str, Any] = {"index_filterable": indexed, "index_searchable": False}
        if dt == DataType.TEXT:
            kw["tokenization"] = Tokenization.FIELD
        if dt in (DataType.INT, DataType.NUMBER):
            kw["index_range_filters"] = indexed
        return Property(name=name, data_type=dt, **kw)

    def _split(self, entity: str, row: dict) -> tuple[uuid.UUID, dict, dict]:
        key = self._keys.get(_class(entity), "id")
        props = {k: v for k, v in row.items() if k != key and v is not None}
        refs = {_ref_name(r.name): _uuid(row[r.field]) for r in self._relations if r.source == entity and row.get(r.field) is not None}
        return _uuid(row[key]), props, refs

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        from weaviate.exceptions import UnexpectedStatusCodeError

        oid, props, refs = self._split(entity, row)
        try:
            self.client.collections.use(_class(entity)).data.insert(properties=props, references=refs or None, uuid=oid)
        except UnexpectedStatusCodeError as e:
            # Validation failures are ErrInvalidUserInput -> 422 "invalid object: ..."
            # (adapters/handlers/rest/handlers_objects.go); a taken UUID is also 422
            # but "id ... already exists", not a schema violation.
            if e.status_code == 422 and "invalid object" in str(e):
                raise Rejected(str(e)) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        col = self.client.collections.use(_class(entity))
        with col.batch.fixed_size(batch_size=max(1, batch_size)) as batch:
            for r in rows:
                oid, props, refs = self._split(entity, r)
                batch.add_object(properties=props, references=refs or None, uuid=oid)
        failed = col.batch.failed_objects
        if failed:
            raise RuntimeError(f"batch import failed: {failed[0].message}")
        return len(rows)

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        o = self.client.collections.use(_class(entity)).query.fetch_object_by_id(_uuid(key))
        if o is None:
            return None
        return {self._keys.get(_class(entity), "id"): key, **dict(o.properties)}

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        from weaviate.classes.query import Filter

        coll = self.client.collections.use(_class(entity))
        for chunk in batched(list(keys), 5_000):
            coll.data.delete_many(where=Filter.by_id().contains_any([_uuid(k) for k in chunk]))

    def describe_clean(self) -> SchemaFacts:
        """GET /v1/schema (every collection with its properties, data types,
        index flags and cross-references) and GET /v1/aliases, so a collection
        that an entity name now points to is reported under that name. The
        object UUID is the key but is not part of the schema response, so no
        key fact is reported."""
        assert self.http is not None
        r = self.http.get("/v1/schema")
        a = self.http.get("/v1/aliases")
        raw = r.text + a.text
        alias = {x["class"]: x["alias"] for x in (a.json().get("aliases") or [])}
        classes = r.json().get("classes", [])
        names = {c["class"] for c in classes}
        types = {"text": "str", "int": "int", "number": "float", "boolean": "bool"}
        facts: set[tuple] = set()
        for c in classes:
            ent = alias.get(c["class"], c["class"])
            facts.add(("entity", ent))
            for p in c.get("properties", []):
                dts = p.get("dataType", [])
                targets = [d for d in dts if d in names]
                if targets:
                    facts |= {("relation", ent, alias.get(t, t)) for t in targets}
                    continue
                facts.add(("field", ent, p["name"]))
                if len(dts) == 1 and dts[0] in types:
                    facts.add(("type", ent, p["name"], types[dts[0]]))
                if p.get("indexFilterable") or p.get("indexRangeFilters"):
                    facts.add(("index", ent, p["name"]))
        return SchemaFacts(facts=facts, raw_bytes=len(raw.encode()), round_trips=2, raw_sample=raw)

    def _physical(self, entity: str) -> str:
        """The collection an entity name resolves to (itself, or an alias target)."""
        a = self.client.alias.get(alias_name=_class(entity))
        return a.collection if a is not None else _class(entity)

    def _class_def(self, name: str) -> dict:
        assert self.http is not None
        r = self.http.get(f"/v1/schema/{name}")
        r.raise_for_status()
        return r.json()

    @staticmethod
    def _rest_property(p: dict):
        """A REST property definition -> weaviate-client Property (primitive types)."""
        from weaviate.classes.config import DataType, Property, Tokenization

        dt = {"text": DataType.TEXT, "int": DataType.INT, "number": DataType.NUMBER, "boolean": DataType.BOOL}[p["dataType"][0]]
        kw: dict[str, Any] = {"index_filterable": bool(p.get("indexFilterable")), "index_searchable": bool(p.get("indexSearchable"))}
        if dt == DataType.TEXT:
            kw["tokenization"] = Tokenization(p.get("tokenization") or "field")
        if dt in (DataType.INT, DataType.NUMBER):
            kw["index_range_filters"] = bool(p.get("indexRangeFilters"))
        return Property(name=p["name"], data_type=dt, **kw)

    def _copy_into_new(self, entity: str, props: list[dict], convert) -> None:
        """Create the next collection with `props`, copy every object into it
        (same UUID, properties through `convert`) with the batch API, then point
        the entity name at it: a new alias the first time (the original
        collection is dropped first, since an alias may not share a collection's
        name), an alias update afterwards."""
        from weaviate.classes.config import Configure

        src = self._physical(entity)
        if any(p["dataType"][0] not in ("text", "int", "number", "boolean") for p in props):
            raise NotSupported("copying cross-reference properties into a new collection (the populated entity has none)")
        n = int(src.rsplit("_v", 1)[1]) + 1 if "_v" in src else 2
        new = f"{_class(entity)}_v{n}"
        self.client.collections.create(new, vector_config=Configure.Vectors.self_provided(), properties=[self._rest_property(p) for p in props])
        dst = self.client.collections.use(new)
        with dst.batch.fixed_size(batch_size=COPY_BATCH) as batch:
            for o in self.client.collections.use(src).iterator(cache_size=COPY_BATCH):
                batch.add_object(properties=convert(dict(o.properties)), uuid=o.uuid)
        failed = dst.batch.failed_objects
        if failed:
            raise RuntimeError(f"copy into {new} failed: {failed[0].message}")
        if src != _class(entity):
            self.client.alias.update(alias_name=_class(entity), new_target_collection=new)
            self.client.collections.delete(src)
        else:
            self.client.collections.delete(src)
            self.client.alias.create(alias_name=_class(entity), target_collection=new)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        props = self._class_def(self._physical(entity)).get("properties", [])
        dt = {"str": "text", "int": "int", "float": "number", "bool": "boolean"}[new_type]
        conv = {"str": str, "int": int, "float": float, "bool": bool}[new_type]
        new_props = [{**p, "dataType": [dt], "tokenization": "field" if dt == "text" else None, "indexRangeFilters": False if dt == "text" else p.get("indexRangeFilters")}
                     if p["name"] == field else p for p in props]
        self._copy_into_new(entity, new_props, lambda d: {**d, field: conv(d[field])} if d.get(field) is not None else d)
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        props = self._class_def(self._physical(entity)).get("properties", [])
        new_props = [{**p, "name": new} if p["name"] == old else p for p in props]
        self._copy_into_new(entity, new_props, lambda d: {(new if k == old else k): v for k, v in d.items()})
        return Support.EMULATED

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # add_property is built in ("After you create a collection, you can add
        # new properties"); existing objects get no value and Weaviate has no
        # default, so the harness re-imports each object with the default
        # (batch import with the same UUID replaces the object).
        col = self.client.collections.use(self._physical(entity))
        col.config.add_property(self._schema_property(field.name, field.type, indexed=False))
        with col.batch.fixed_size(batch_size=COPY_BATCH) as batch:
            for o in col.iterator(cache_size=COPY_BATCH):
                props = dict(o.properties)
                if props.get(field.name) is None:
                    batch.add_object(properties={**props, field.name: field.default}, uuid=o.uuid)
        failed = col.batch.failed_objects
        if failed:
            raise RuntimeError(f"backfill of {field.name} failed: {failed[0].message}")
        return Support.EMULATED

    def create_index(self, entity: str, field: str) -> None:
        # Runtime property reindex (REST, v1.40.5 OpenAPI): PUT
        # /v1/schema/{class}/properties/{prop}/index/filterable with {} builds the
        # missing filterable index from the stored objects in the background
        # (202 + taskId; 200 NO_OP if it already exists).
        assert self.http is not None
        r = self.http.put(f"/v1/schema/{self._physical(entity)}/properties/{field}/index/filterable", json={})
        # 1.40.5 gates runtime reindex behind RUNTIME_REINDEX_ENABLED, off by
        # default ("new reindex submissions are refused", config_handler.go at
        # v1.40.5); the setting is in no configuration doc (environment
        # variables reference) and the feature is first released as a preview
        # in v1.41.0, so it stays off and the series has no route.
        if "runtime reindex is disabled" in r.text:
            raise NotSupported("index on loaded data: runtime reindex is off by default in 1.40.5 (RUNTIME_REINDEX_ENABLED, not in the configuration docs)")
        if r.status_code not in (200, 202):
            raise RuntimeError(f"index upsert on {entity}.{field}: HTTP {r.status_code} {r.text[:400]}")

    def index_usable(self, entity: str, field: str) -> bool:
        # GET /v1/schema/{class}/indexes: the property's filterable entry is
        # `ready` with no taskId once the migration has finished; an enabled
        # index answers queries only then (IndexStatus in the OpenAPI spec).
        assert self.http is not None
        r = self.http.get(f"/v1/schema/{self._physical(entity)}/indexes")
        r.raise_for_status()
        for p in r.json().get("properties") or []:
            if p.get("name") == field:
                return any(i.get("type") == "filterable" and i.get("status") == "ready" and not i.get("taskId") for i in p.get("indexes") or [])
        return False

    # write path ---------------------------------------------------------------
    def _ensure_collection(self, name: str) -> None:
        from weaviate.classes.config import Configure

        if self.client.collections.exists(name):
            return
        try:
            self.client.collections.create(name, vector_config=Configure.Vectors.self_provided())
        except Exception:  # noqa: BLE001 - a concurrent writer created it first
            if not self.client.collections.exists(name):
                raise

    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        """Auto-schema: the collection is created on first write and each new
        property's type is inferred from its first value. Objects whose value
        conflicts with an inferred type are rejected by Weaviate and are not
        counted."""
        name = _class(label)
        n = 0
        for chunk in batched(docs, batch_size):
            n += self._import(name, [(None, _strip_nulls(d), None) for d in chunk], batch_size=batch_size, strict=False)
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        from weaviate.classes.config import Configure

        name = _class(table)
        if not self.client.collections.exists(name):
            try:
                self.client.collections.create(name, vector_config=Configure.Vectors.self_provided(), properties=[self._property(c, t) for c, t in columns.items()])
            except Exception:  # noqa: BLE001 - a concurrent writer created it first
                if not self.client.collections.exists(name):
                    raise
        self._types[name] = dict(columns)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        name = _class(table)
        self._ensure_collection(name)
        if len(rows) == 1:
            self.client.collections.use(name).data.insert(properties=dict(rows[0]))
            return 1
        return self._import(name, [(None, dict(r), None) for r in rows], batch_size=batch_size)

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda s: s.lower() == "true"}
        self.create_table(table, columns)
        n = 0
        with open(path, encoding="utf-8", newline="") as fh:
            rows = ({k: conv[columns.get(k, "str")](v) for k, v in r.items()} for r in csv.DictReader(fh))
            for chunk in batched(rows, 1000):
                n += self._import(_class(table), [(None, r, None) for r in chunk], batch_size=1000)
        return n

    def count(self, table: str) -> int:
        name = _class(table)
        if not self.client.collections.exists(name):
            return 0
        return int(self.client.collections.use(name).aggregate.over_all(total_count=True).total_count or 0)

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        """Aggregate API: total_count, sum/mean/min/max per numeric property,
        group by one property. count distinct = number of groups."""
        from weaviate.classes.aggregate import GroupByAggregate
        from weaviate.classes.query import Metrics

        name = _class(q.table)
        col = self.client.collections.use(name)
        flt = self.native_filter(q.filter)
        if len(q.group_by) > 1:
            raise NotSupported("Aggregate groups by one property")
        distinct = [(n, fld) for n, (fn, fld) in q.aggs.items() if fn == "count_distinct"]
        if distinct:
            if len(q.aggs) != 1 or q.group_by:
                raise NotSupported("count distinct mixed with other aggregates")
            out_name, fld = distinct[0]
            resp = col.aggregate.over_all(filters=flt, group_by=GroupByAggregate(prop=fld, limit=GROUP_LIMIT), total_count=True)
            return [{out_name: len(resp.groups)}]
        metrics: dict[str, Any] = {}
        for _, (fn, fld) in q.aggs.items():
            if fn == "count" and fld is None:
                continue
            if fn not in ("sum", "avg", "min", "max", "count"):
                raise NotSupported(fn)
            metrics.setdefault(fld, set()).add(fn)
        ret = [self._metric(Metrics(fld), fld, fns, q.table) for fld, fns in metrics.items()]
        if not q.group_by:
            resp = col.aggregate.over_all(filters=flt, total_count=True, return_metrics=ret or None)
            return [self._row(q, {}, resp.total_count, resp.properties)]
        key = q.group_by[0]
        resp = col.aggregate.over_all(filters=flt, group_by=GroupByAggregate(prop=key, limit=GROUP_LIMIT), total_count=True, return_metrics=ret or None)
        conv = {"int": int, "float": float, "str": str, "bool": bool}.get(self._column_type(q.table, key), lambda v: v)
        return [self._row(q, {key: conv(g.grouped_by.value)}, g.total_count, g.properties) for g in resp.groups]

    def _column_type(self, table: str, col: str) -> str:
        name = _class(table)
        if name not in self._types:
            cfg = self.client.collections.use(name).config.get()
            self._types[name] = {p.name: {"int": "int", "number": "float", "text": "str", "boolean": "bool"}.get(p.data_type.value, "str") for p in cfg.properties}
        return self._types[name].get(col, "str")

    def _metric(self, m, fld: str, fns: set[str], table: str):
        kw = {"sum_": "sum" in fns, "mean": "avg" in fns, "minimum": "min" in fns, "maximum": "max" in fns, "count": "count" in fns}
        return m.integer(**kw) if self._column_type(table, fld) == "int" else m.number(**kw)

    @staticmethod
    def _row(q: AggQuery, row: dict[str, Any], total: Optional[int], props: dict[str, Any]) -> dict[str, Any]:
        attr = {"sum": "sum_", "avg": "mean", "min": "minimum", "max": "maximum", "count": "count"}
        for out, (fn, fld) in q.aggs.items():
            if fn == "count" and fld is None:
                row[out] = total
            else:
                row[out] = getattr(props[fld], attr[fn])
        return row

    # graph --------------------------------------------------------------------
    no_graph = (
        "cross-references are followed one hop per query and the hop count is fixed in the query shape; "
        "multi-hop neighbourhoods would be computed in the harness, which this suite does not count as a traversal"
    )

    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        raise NotSupported(self.no_graph)


def _fields(f: Optional[Filter]) -> list[str]:
    if f is None:
        return []
    if f[0] == "and":
        return [x for sub in f[1:] for x in _fields(sub)]
    return [f[1]]


def _strip_nulls(d: Any) -> Any:
    """Weaviate stores absent properties as missing, not null."""
    if isinstance(d, dict):
        return {k: _strip_nulls(v) for k, v in d.items() if v is not None}
    if isinstance(d, list):
        return [_strip_nulls(v) for v in d]
    return d
