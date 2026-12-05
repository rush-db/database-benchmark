"""Qdrant 1.20 over gRPC (qdrant-client), REST only for raw introspection.

Collections follow Qdrant's documented best practice: payload indexes are
created before the upload (so the HNSW graph gets its filter-aware links),
indexing is switched off during a bulk load (`indexing_threshold: 0`) and
restored afterwards, and measurement starts once the collection is green.
Every setting is cited in systems/qdrant/TUNING.md.
"""

from __future__ import annotations

import csv
import os
import time
import uuid
from typing import Any, Callable, Optional, Sequence

import httpx

from .base import (
    Adapter,
    AggQuery,
    Doc,
    FieldDef,
    Filter,
    GraphSpec,
    NotSupported,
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

DENSE = "dense"  # named dense vector of text collections
TEXT = "text"  # payload field holding title + body, with a BM25-scored text index

HNSW_M = 16
HNSW_EF_CONSTRUCT = 100  # Qdrant's default (every HNSW is built with its vendor's defaults)
# Bulk-upload guide (manage-data/bulk-upload): "64-256 points per batch",
# "two to four concurrent threads"; its upload_points example uses
# batch_size=128, parallel=4.
UPLOAD_BATCH = 128
UPLOAD_PARALLEL = 4
BULK = "bulk"  # write route: upload_points with the guide's batch size and parallel streams
FACET_LIMIT = 1_000_000  # larger than any group count in the suite, so facets list every value
SCHEMA_SAMPLE = 1000  # payloads sampled per collection for a description (the `sample: random` query)
SCHEMA_BATCH = 1000  # points per scroll page and per batch_update_points call in an emulated change
DISTINCT_LIMIT = 1000  # distinct values set by filter in a change; more fall back to per-point operations


def _defaults_profile() -> bool:
    return os.environ.get("RBENCH_PROFILE") == "defaults"


class QdrantAdapter(Adapter):
    name = "qdrant"
    # The WAL is memory-mapped and flushed by a background worker every
    # optimizers.flush_interval_sec (5 s); upserts with wait=true are
    # acknowledged once applied, before that flush. See TUNING.md.
    durability = "C"
    filter_strategy = "filterable HNSW: the query planner picks a payload-index pre-filter scan or a filtered graph search from the estimated cardinality"
    text_scoring = "BM25 (text index with scoring)"
    text_analyzers = ("default", "english")
    schema_method = "collection info (payload_schema lists indexed fields) + random-sample query, types inferred in the adapter"
    json_modelling = "one point per document, the nested JSON as its payload (no vector)"
    csv_route = "parsed in the client, batched upsert (Qdrant has no CSV import)"
    add_field_note = "schemaless payload: a new field is written directly"
    schema_sample = SCHEMA_SAMPLE  # points read per collection by describe_schema / describe_clean
    #: set by the write area for a route from write_routes(); None = the default route
    write_route: Optional[str] = None
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.EMULATED,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # Schema-first series: no rule is enforced (schemaless payload); the
        # clean description is collection info plus a sample.
        "schema.enforce.type": Support.NOT_SUPPORTED,
        "schema.enforce.required": Support.NOT_SUPPORTED,
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.EMULATED,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.NOT_SUPPORTED,
        "agg.count": Support.BUILTIN,  # count API and exact facet counts
        "agg.count_distinct": Support.EMULATED,  # number of values an exact facet returns
        "graph": Support.NOT_SUPPORTED,
        "traversal": Support.NOT_SUPPORTED,
        "traversal.shortest_path": Support.NOT_SUPPORTED,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.client = None
        self.http: Optional[httpx.Client] = None
        self._quantized: dict[str, float] = {}  # collection -> query-time oversampling
        self._default_threshold: dict[str, Optional[int]] = {}
        self._keys: dict[str, str] = {}  # entity -> key field (schema-first series)
        self._field_types: dict[tuple[str, str], str] = {}  # (entity, field) -> suite type

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        from qdrant_client import QdrantClient

        url = self.endpoint.get("url", "http://127.0.0.1:16333")
        self.client = QdrantClient(url=url, grpc_port=int(self.endpoint.get("grpc_port", 16334)), prefer_grpc=True, timeout=int(settle_s()))
        self.http = httpx.Client(base_url=url, timeout=httpx.Timeout(settle_s()))

    def close(self) -> None:
        if self.client is not None:
            self.client.close()
        if self.http is not None:
            self.http.close()

    noop_route = "get_collections (qdrant-client, gRPC)"

    def noop(self) -> None:
        self.client.get_collections()

    def server_version(self) -> str:
        assert self.http is not None
        return self.http.get("/").json().get("version", "unknown")

    def reset(self) -> None:
        for c in self.client.get_collections().collections:
            self.client.delete_collection(c.name)
        self._quantized.clear()
        self._default_threshold.clear()
        self._keys.clear()
        self._field_types.clear()

    # filters ------------------------------------------------------------------
    @staticmethod
    def native_filter(f: Optional[Filter]):
        """Portable filter tuple -> qdrant_client.models.Filter."""
        from qdrant_client import models as m

        if f is None:
            return None

        def cond(f):
            op = f[0]
            if op == "and":
                return m.Filter(must=[cond(sub) for sub in f[1:]])
            if op == "eq":
                return m.FieldCondition(key=f[1], match=m.MatchValue(value=f[2]))
            if op == "in":
                return m.FieldCondition(key=f[1], match=m.MatchAny(any=list(f[2])))
            if op == "range":
                return m.FieldCondition(key=f[1], range=m.Range(gte=f[2], lt=f[3]))
            raise ValueError(f"unknown filter op {op!r}")

        out = cond(f)
        return out if isinstance(out, m.Filter) else m.Filter(must=[out])

    @staticmethod
    def _schema_type(type_name: str):
        from qdrant_client import models as m

        return {
            "str": m.PayloadSchemaType.KEYWORD,
            "int": m.PayloadSchemaType.INTEGER,
            "float": m.PayloadSchemaType.FLOAT,
            "bool": m.PayloadSchemaType.BOOL,
        }[type_name]

    # bulk-load helpers --------------------------------------------------------
    def _begin_bulk(self, name: str) -> None:
        """Bulk-upload guide: disable indexing during the load, restore after."""
        from qdrant_client import models as m

        if _defaults_profile():
            return
        self._default_threshold[name] = self.client.get_collection(name).config.optimizer_config.indexing_threshold
        self.client.update_collection(name, optimizers_config=m.OptimizersConfigDiff(indexing_threshold=0))

    def _end_bulk(self, name: str, timeout: float | None = None) -> None:
        from qdrant_client import models as m

        if name in self._default_threshold:
            self.client.update_collection(name, optimizers_config=m.OptimizersConfigDiff(indexing_threshold=self._default_threshold.pop(name) or 10000))
        self._wait_green(name, timeout)

    def _wait_green(self, name: str, timeout: float | None = None) -> None:
        from qdrant_client import models as m

        timeout = timeout or settle_s()
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            info = self.client.get_collection(name)
            if info.status == m.CollectionStatus.GREEN:
                return
            if info.status == m.CollectionStatus.GREY:
                # Optimizations pending but not triggered: any update triggers them.
                self.client.update_collection(name, optimizers_config=m.OptimizersConfigDiff())
            time.sleep(0.1)
        raise TimeoutError(f"collection {name} not green after {timeout}s")

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        sweep = [{"hnsw_ef": ef} for ef in ef_sweep]
        if _defaults_profile():
            return [
                VectorSeries("exact", "flat", {}, [{}], exact=True),
                VectorSeries("hnsw (defaults)", "hnsw", {}, sweep),
            ]
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw", "hnsw", {"m": HNSW_M, "ef_construct": HNSW_EF_CONSTRUCT}, sweep),
            VectorSeries(
                "hnsw + int8 scalar quantization (rescore, oversampling 2)",
                "hnsw",
                {"m": HNSW_M, "ef_construct": HNSW_EF_CONSTRUCT, "quantization": "int8"},
                sweep,
                quantization="int8",
            ),
            # Quantization guide: "We recommend using binary quantization with
            # rescoring enabled" for 1536-d OpenAI embeddings, oversampling from 3.
            VectorSeries(
                "hnsw + binary quantization (rescore, oversampling 3)",
                "hnsw",
                {"m": HNSW_M, "ef_construct": HNSW_EF_CONSTRUCT, "quantization": "binary"},
                sweep,
                quantization="binary",
            ),
        ]

    @staticmethod
    def _distance(metric: str):
        from qdrant_client import models as m

        try:
            return {"cosine": m.Distance.COSINE, "dot": m.Distance.DOT, "l2": m.Distance.EUCLID}[metric]
        except KeyError:
            raise NotSupported(metric) from None

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        from qdrant_client import models as m

        params = dict(spec.index_params)
        quant = params.pop("quantization", None)
        if spec.index == "flat":
            # Exact series: no graph to build (m=0); every query runs with exact=true.
            hnsw = m.HnswConfigDiff(m=0)
        elif spec.index == "hnsw":
            hnsw = m.HnswConfigDiff(m=params.get("m"), ef_construct=params.get("ef_construct")) if params else None
        else:
            raise NotSupported(f"{spec.index} index")
        quantization = None
        if quant == "int8":
            quantization = m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type=m.ScalarType.INT8, quantile=0.99, always_ram=True))
            self._quantized[spec.name] = 2.0
        elif quant == "binary":
            quantization = m.BinaryQuantization(binary=m.BinaryQuantizationConfig(always_ram=True))
            self._quantized[spec.name] = 3.0
        self.client.create_collection(
            spec.name,
            vectors_config=m.VectorParams(size=spec.dims, distance=self._distance(spec.metric)),
            hnsw_config=hnsw,
            quantization_config=quantization,
        )
        # Payload indexes before the upload, so the graph is built with them.
        for fld in spec.indexed_payload_fields:
            self.client.create_payload_index(spec.name, fld, self._schema_type(spec.payload_fields[fld]), wait=True)
        self._begin_bulk(spec.name)

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        from qdrant_client import models as m

        self.client.upsert(spec.name, points=[m.PointStruct(id=it.doc_id, vector=list(it.vector), payload=dict(it.payload)) for it in items], wait=True)

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        self._end_bulk(spec.name)

    def filter_routes(self) -> list[tuple[str, dict[str, Any], str]]:
        # ACORN (search/search#acorn-search-algorithm, since 1.16): off by
        # default; when enabled it is used for filters whose estimated
        # selectivity is below max_selectivity (default 0.4) and explores
        # neighbours of neighbours during the graph search. Measured at the
        # widest ef of the sweep, with the vendor's default threshold.
        if _defaults_profile():
            return []
        return [("hnsw + ACORN (max_selectivity 0.4) hnsw_ef=512", {"hnsw_ef": 512, "acorn": True}, Support.BUILTIN.value)]

    def _search_params(self, name: str, exact: bool, params: Optional[dict[str, Any]]):
        from qdrant_client import models as m

        if exact:
            return m.SearchParams(exact=True)
        p = params or {}
        quant = m.QuantizationSearchParams(rescore=True, oversampling=self._quantized[name]) if name in self._quantized else None
        acorn = m.AcornSearchParams(enable=True, max_selectivity=0.4) if p.get("acorn") else None
        if not p and quant is None:
            return None
        return m.SearchParams(hnsw_ef=p.get("hnsw_ef"), quantization=quant, acorn=acorn)

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        resp = self.client.query_points(
            spec.name,
            query=list(query),
            query_filter=self.native_filter(filter),
            search_params=self._search_params(spec.name, exact, params),
            limit=k,
            with_payload=False,
        )
        return [int(p.id) for p in resp.points]

    def filter_query(self, spec, filter, limit) -> list[int]:
        out: list[int] = []
        offset = None
        flt = self.native_filter(filter)
        while len(out) < limit:
            points, offset = self.client.scroll(spec.name, scroll_filter=flt, limit=min(10_000, limit - len(out)), offset=offset, with_payload=False, with_vectors=False)
            out += [int(p.id) for p in points]
            if offset is None:
                break
        return out

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        from qdrant_client import models as m

        if spec.analyzer == "default":
            text_params = m.TextIndexParams(type=m.TextIndexType.TEXT, tokenizer=m.TokenizerType.WORD, scoring=True)
        elif spec.analyzer == "english":
            text_params = m.TextIndexParams(
                type=m.TextIndexType.TEXT,
                tokenizer=m.TokenizerType.WORD,
                stemmer=m.SnowballParams(type=m.Snowball.SNOWBALL, language=m.SnowballLanguage.ENGLISH),
                stopwords=m.Language.ENGLISH,
                scoring=True,
            )
        else:
            raise NotSupported(f"{spec.analyzer} analyzer")
        vectors: dict[str, Any] = {}
        if spec.dims:
            vectors[DENSE] = m.VectorParams(size=spec.dims, distance=self._distance(spec.metric))
        hnsw = None if _defaults_profile() else m.HnswConfigDiff(m=HNSW_M, ef_construct=HNSW_EF_CONSTRUCT)
        self.client.create_collection(spec.name, vectors_config=vectors, hnsw_config=hnsw)
        self.client.create_payload_index(spec.name, TEXT, text_params, wait=True)
        self._begin_bulk(spec.name)

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        from qdrant_client import models as m

        points = []
        for d in docs:
            vec = {DENSE: list(d.vector)} if spec.dims and d.vector is not None else {}
            points.append(m.PointStruct(id=d.doc_id, vector=vec, payload={TEXT: f"{d.title}\n{d.body}", "title": d.title, **d.payload}))
        self.client.upsert(spec.name, points=points, wait=True)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._end_bulk(spec.name)

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        from qdrant_client import models as m

        resp = self.client.query_points(spec.name, query=m.TextQuery(text=query), using=TEXT, limit=k, with_payload=False)
        return [(int(p.id), float(p.score)) for p in resp.points]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        resp = self.client.query_points(spec.name, query=list(vector), using=DENSE, limit=k, with_payload=False)
        return [(int(p.id), float(p.score)) for p in resp.points]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        from qdrant_client import models as m

        if not spec.dims:
            raise NotSupported("hybrid search needs vectors")
        prefetch_limit = 4 * k  # the suite's prefetch depth (4 x page), the same for every built-in fusion
        prefetch = [
            m.Prefetch(query=m.TextQuery(text=query), using=TEXT, limit=prefetch_limit),
            m.Prefetch(query=list(vector), using=DENSE, limit=prefetch_limit),
        ]
        if fusion == "rrf":
            q = m.RrfQuery(rrf=m.Rrf(k=rrf_k))
        elif fusion == "dbsf":
            q = m.FusionQuery(fusion=m.Fusion.DBSF)
        else:
            raise NotSupported(f"{fusion} fusion")
        resp = self.client.query_points(spec.name, prefetch=prefetch, query=q, limit=k, with_payload=False)
        return [int(p.id) for p in resp.points]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        """Collection info reports only indexed payload fields, so the adapter
        also asks for a random sample of points (the `sample` query) and infers
        field types from their payloads, as an agent would."""
        assert self.http is not None
        raw = ""
        trips = 0
        r = self.http.get("/collections")
        trips += 1
        raw += r.text
        labels: dict[str, dict[str, set[str]]] = {}
        for c in r.json()["result"]["collections"]:
            name = c["name"]
            fields: dict[str, set[str]] = {}
            info = self.http.get(f"/collections/{name}")
            trips += 1
            raw += info.text
            for fld, s in (info.json()["result"].get("payload_schema") or {}).items():
                fields.setdefault(fld, set()).add({"keyword": "string", "text": "string", "integer": "number", "float": "number", "bool": "boolean"}.get(s.get("data_type"), s.get("data_type", "")))
            sample = self.http.post(f"/collections/{name}/points/query", json={"query": {"sample": "random"}, "limit": 1000, "with_payload": True, "with_vector": False})
            trips += 1
            raw += sample.text
            for p in sample.json()["result"]["points"]:
                for k, v in (p.get("payload") or {}).items():
                    fields.setdefault(k, set()).add(_json_type(v))
            labels[name] = fields
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first series (schema area, series 2-6) ------------------------------
    # The payload is schemaless JSON (concepts/payload). A payload index has a
    # type, but a value of another type is stored and simply not indexed, and
    # strict mode (ops-configuration/administration#strict-mode) limits sizes,
    # rates and unindexed filtering only: no option checks a type, a required
    # field or uniqueness. So no rule is enforced. One vectorless collection per
    # entity; the key is the point id (and kept in the payload, as written).
    # Changes go through the payload update API (concepts/payload#update-payload):
    # set_payload over a filter is one server-side command. Qdrant has no cast
    # or rename, so a converted type or a renamed field is set with one
    # set_payload per distinct value (a FilterSelector matching that value),
    # read first from the points that carry the field; labelled emulated. Only
    # values a match condition cannot select (floats) or a field with more than
    # DISTINCT_LIMIT values fall back to per-point set_payload operations.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        for rule in enforce:
            raise NotSupported(
                f"enforcing {rule}: the payload is schemaless; a payload index does not reject values of another type and strict mode "
                "has no type, required or unique check (qdrant.tech/documentation/ops-configuration/administration/#strict-mode)"
            )
        for e in schema.entities:
            self._keys[e.name] = e.key
            self._ensure_payload_collection(e.name)
            for f in e.fields:
                self._field_types[(e.name, f.name)] = f.type
            # Declared secondary indexes before the load, as for every collection.
            for f in e.indexes:
                self.client.create_payload_index(e.name, f, self._schema_type(self._field_types[(e.name, f)]), wait=True)

    def _point(self, entity: str, row: dict):
        from qdrant_client import models as m

        return m.PointStruct(id=int(row[self._keys.get(entity, "id")]), vector={}, payload=dict(row))

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        # Nothing is ever refused for a schema violation (see create_schema).
        self.client.upsert(entity, points=[self._point(entity, row)], wait=True)

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        n = 0
        for chunk in batched(rows, batch_size):
            self.client.upsert(entity, points=[self._point(entity, r) for r in chunk], wait=True)
            n += len(chunk)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        pts = self.client.retrieve(entity, ids=[int(key)], with_payload=True, with_vectors=False)
        return dict(pts[0].payload or {}) if pts else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        from qdrant_client import models as m

        for chunk in batched(list(keys), 5_000):
            self.client.delete(entity, points_selector=m.PointIdsList(points=[int(k) for k in chunk]), wait=True)

    def describe_clean(self) -> SchemaFacts:
        """Collection list, then per collection its info (`payload_schema`:
        indexed fields with their index type) and a random sample of
        SCHEMA_SAMPLE payloads, from which the other fields and their types are
        read. Qdrant reports no key, required or unique field."""
        assert self.http is not None
        r = self.http.get("/collections")
        raw, trips = r.text, 1
        facts: set[tuple] = set()
        index_types = {"keyword": "str", "text": "str", "integer": "int", "float": "float", "bool": "bool"}
        for c in r.json()["result"]["collections"]:
            name = c["name"]
            facts.add(("entity", name))
            info = self.http.get(f"/collections/{name}")
            sample = self.http.post(f"/collections/{name}/points/query", json={"query": {"sample": "random"}, "limit": SCHEMA_SAMPLE, "with_payload": True, "with_vector": False})
            trips += 2
            raw += info.text + sample.text
            for fld, s in (info.json()["result"].get("payload_schema") or {}).items():
                facts |= {("field", name, fld), ("index", name, fld)}
                if s.get("data_type") in index_types:
                    facts.add(("type", name, fld, index_types[s["data_type"]]))
            for p in sample.json()["result"]["points"]:
                for k, v in (p.get("payload") or {}).items():
                    facts.add(("field", name, k))
                    t = _suite_type(v)
                    if t:
                        facts.add(("type", name, k, t))
        return SchemaFacts(facts=facts, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    def _scroll_payloads(self, entity: str, fields: list[str]):
        """The id and the given payload keys of every point that carries the
        first of them (probe rows without it are skipped), SCHEMA_BATCH per page."""
        from qdrant_client import models as m

        has = m.Filter(must_not=[m.IsEmptyCondition(is_empty=m.PayloadField(key=fields[0]))])
        offset = None
        while True:
            self.check_deadline(f"scroll over {entity}")
            points, offset = self.client.scroll(entity, scroll_filter=has, limit=SCHEMA_BATCH, offset=offset, with_payload=fields, with_vectors=False)
            if points:
                yield points
            if offset is None:
                return

    def _set_per_point(self, entity: str, values: list[tuple[Any, dict]]) -> None:
        from qdrant_client import models as m

        if not values:  # 1.20 rejects an empty operations list (INVALID_ARGUMENT)
            return
        self.check_deadline(f"per-point update of {entity}")
        ops = [m.SetPayloadOperation(set_payload=m.SetPayload(payload=p, points=[pid])) for pid, p in values]
        self.client.batch_update_points(entity, update_operations=ops, wait=True)

    def _distinct(self, entity: str, field: str) -> Optional[list[Any]]:
        """The distinct values of a field, or None when a match condition cannot
        select them all (a float) or there are more than DISTINCT_LIMIT."""
        seen: set[Any] = set()
        for points in self._scroll_payloads(entity, [field]):
            for p in points:
                v = (p.payload or {}).get(field)
                if v is None:
                    continue
                if isinstance(v, float) or len(seen) >= DISTINCT_LIMIT:
                    return None
                seen.add(v)
        return sorted(seen, key=lambda v: (type(v).__name__, v))

    def _set_by_value(self, entity: str, field: str, values: list[Any], payload: Callable[[Any], dict]) -> None:
        """One server-side set_payload per distinct value of `field`."""
        from qdrant_client import models as m

        for v in values:
            self.check_deadline(f"update of {entity}.{field}")
            flt = m.Filter(must=[m.FieldCondition(key=field, match=m.MatchValue(value=v))])
            self.client.set_payload(entity, payload=payload(v), points=m.FilterSelector(filter=flt), wait=True)

    def _move_index(self, entity: str, old: str, new: str, new_type: str) -> None:
        """A payload index follows the field: drop the old one, build the new one."""
        if old in (self.client.get_collection(entity).payload_schema or {}):
            self.client.delete_payload_index(entity, old, wait=True)
            self.client.create_payload_index(entity, new, self._schema_type(new_type), wait=True)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # No cast in the update API: one set_payload per distinct value
        # (filter: the old value), else per point in batches of SCHEMA_BATCH.
        conv = {"str": str, "int": int, "float": float, "bool": bool}[new_type]
        values = self._distinct(entity, field)
        if values is not None and all(type(conv(v)) is not type(v) for v in values):
            # A converted value no longer matches its old one, so no point is
            # converted twice.
            self._set_by_value(entity, field, values, lambda v: {field: conv(v)})
        else:
            for points in self._scroll_payloads(entity, [field]):
                self._set_per_point(entity, [(p.id, {field: conv(p.payload[field])}) for p in points if (p.payload or {}).get(field) is not None])
        self._move_index(entity, field, field, new_type)
        self._field_types[(entity, field)] = new_type
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # Values copied to the new key with one set_payload per distinct value
        # (per point only as the fallback), then the old key removed from every
        # point with one delete_payload over an empty filter.
        from qdrant_client import models as m

        values = self._distinct(entity, old)
        if values is not None:
            self._set_by_value(entity, old, values, lambda v: {new: v})
        else:
            for points in self._scroll_payloads(entity, [old]):
                self._set_per_point(entity, [(p.id, {new: p.payload[old]}) for p in points if old in (p.payload or {})])
        self.client.delete_payload(entity, keys=[old], points=m.FilterSelector(filter=m.Filter()), wait=True)
        t = self._field_types.pop((entity, old), "str")
        self._field_types[(entity, new)] = t
        self._move_index(entity, old, new, t)
        return Support.EMULATED

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # One set_payload over the points that lack the key (is_empty), served
        # by the server. Qdrant has no required declaration, so later writes
        # are not forced to carry the field.
        from qdrant_client import models as m

        flt = m.Filter(must=[m.IsEmptyCondition(is_empty=m.PayloadField(key=field.name))])
        self.client.set_payload(entity, payload={field.name: field.default}, points=m.FilterSelector(filter=flt), wait=True)
        self._field_types[(entity, field.name)] = field.type
        return Support.EMULATED  # filled on the server, not required for later writes (spec: add-required rule)

    def create_index(self, entity: str, field: str) -> None:
        # Payload index on loaded data (concepts/indexing#payload-index); wait=false
        # returns once the operation is accepted, the build runs in the optimizer.
        self.client.create_payload_index(entity, field, self._schema_type(self._field_types.get((entity, field), "str")), wait=False)

    def index_usable(self, entity: str, field: str) -> bool:
        # Listed in payload_schema and the collection green (no optimization or
        # index build pending; concepts/collections#collection-info).
        from qdrant_client import models as m

        info = self.client.get_collection(entity)
        return field in (info.payload_schema or {}) and info.status == m.CollectionStatus.GREEN

    # write path ---------------------------------------------------------------
    def _ensure_payload_collection(self, name: str) -> None:
        if not self.client.collection_exists(name):
            try:
                self.client.create_collection(name, vectors_config={})
            except Exception:  # noqa: BLE001 - a concurrent writer created it first
                if not self.client.collection_exists(name):
                    raise

    def _upsert_payloads(self, name: str, payloads: Sequence[dict]) -> None:
        from qdrant_client import models as m

        self.client.upsert(name, points=[m.PointStruct(id=str(uuid.uuid4()), vector={}, payload=dict(p)) for p in payloads], wait=True)

    def write_routes(self) -> list[dict[str, Any]]:
        # The bulk-upload guide's client route: upload_points with its batch
        # size and parallel streams (the suite's batch sizes are not used).
        return [{"label": f"upload_points batch={UPLOAD_BATCH} parallel={UPLOAD_PARALLEL}", "route": BULK, "json_batches": [UPLOAD_BATCH], "csv": True}]

    def _upload(self, name: str, payloads) -> int:
        """upload_points: the client batches the iterator and sends the batches
        over UPLOAD_PARALLEL worker processes (wait=false, the client's
        default; the write area's count check closes the clock)."""
        from qdrant_client import models as m

        rows = [dict(p) for p in payloads]
        self.client.upload_points(
            name,
            points=(m.PointStruct(id=str(uuid.uuid4()), vector={}, payload=p) for p in rows),
            batch_size=UPLOAD_BATCH,
            parallel=UPLOAD_PARALLEL,
        )
        return len(rows)

    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        self._ensure_payload_collection(label)
        if self.write_route == BULK:
            return self._upload(label, docs)
        n = 0
        for chunk in batched(docs, batch_size):
            self._upsert_payloads(label, chunk)
            n += len(chunk)
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        """Schema-first: a vectorless collection with a payload index per
        column, created before the load (facets need keyword/integer indexes)."""
        self._ensure_payload_collection(table)
        for col, t in columns.items():
            self.client.create_payload_index(table, col, self._schema_type(t), wait=True)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        self._ensure_payload_collection(table)
        n = 0
        for chunk in batched(rows, batch_size):
            self._upsert_payloads(table, chunk)
            n += len(chunk)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda s: s.lower() == "true"}
        self._ensure_payload_collection(table)
        n = 0
        with open(path, encoding="utf-8", newline="") as fh:
            rows = ({k: conv[columns.get(k, "str")](v) for k, v in r.items()} for r in csv.DictReader(fh))
            if self.write_route == BULK:
                return self._upload(table, rows)
            for chunk in batched(rows, 500):
                self._upsert_payloads(table, chunk)
                n += len(chunk)
        return n

    def count(self, table: str) -> int:
        if not self.client.collection_exists(table):
            return 0
        return int(self.client.count(table, exact=True).count)

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        """Only what the count and facet APIs answer exactly: count(*), a count
        per value of one key, and count distinct (number of facet values)."""
        flt = self.native_filter(q.filter)
        fns = [fn for fn, _ in q.aggs.values()]
        if any(fn not in ("count", "count_distinct") for fn in fns):
            raise NotSupported("Qdrant has facet counts only (no sum/avg/min/max)")
        if len(q.group_by) > 1:
            raise NotSupported("facets group by one key")
        if not q.group_by:
            row: dict[str, Any] = {}
            for name, (fn, fld) in q.aggs.items():
                if fn == "count" and fld is None:
                    row[name] = int(self.client.count(q.table, count_filter=flt, exact=True).count)
                elif fn == "count_distinct":
                    row[name] = len(self._facet(q.table, fld, flt))
                else:
                    raise NotSupported("count of a field")
            return [row]
        if any(fn != "count" or fld is not None for fn, fld in q.aggs.values()):
            raise NotSupported("facets give count(*) per value only")
        key = q.group_by[0]
        return [{key: h.value, **{name: h.count for name in q.aggs}} for h in self._facet(q.table, key, flt)]

    def _facet(self, table: str, key: str, flt):
        return self.client.facet(table, key, facet_filter=flt, limit=FACET_LIMIT, exact=True).hits

    # graph --------------------------------------------------------------------
    no_graph = "Qdrant has no relationships between points"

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


def _suite_type(v: Any) -> Optional[str]:
    """A JSON payload value -> the suite's int|float|str|bool (None otherwise)."""
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "str"
    return None
