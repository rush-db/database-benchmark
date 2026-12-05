"""Elasticsearch 9 (single node, Basic licence, security off on the loopback)
over the official Python client.

One index per collection (one primary shard, no replica on a single node).
Vectors are ``dense_vector`` fields; the exact series stores them without an
index (``index: false``) and scores every candidate with ``script_score``. The
indexed series follow the vendor's defaults (``bbq_hnsw`` for 384 dimensions
and more), plus full-precision ``hnsw`` and ``int8_hnsw`` as labelled series.
Bulk loads follow "Tune for indexing speed": refresh off during the load, then
a refresh and a force merge to one segment, as "Tune approximate kNN search"
recommends for read-only indices. Every route is described in
systems/elasticsearch/TUNING.md.
"""

from __future__ import annotations

import csv
import json
import time
from typing import Any, Optional, Sequence

from .base import (
    Adapter,
    AggQuery,
    Doc,
    FieldDef,
    Filter,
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

FIELD_TYPES = {"int": "long", "float": "double", "str": "keyword", "bool": "boolean"}
# mapping types -> the suite's canonical type names
TYPE_MAP = {
    "long": "number", "integer": "number", "short": "number", "byte": "number", "double": "number", "float": "number",
    "half_float": "number", "scaled_float": "number", "unsigned_long": "number",
    "text": "string", "keyword": "string", "match_only_text": "string", "date": "string",
    "boolean": "boolean", "object": "object", "nested": "array", "flattened": "object",
}  # fmt: skip
SIMILARITY = {"cosine": "cosine", "dot": "dot_product", "l2": "l2_norm"}
EXACT_SCRIPT = {
    "cosine": "cosineSimilarity(params.q, 'embedding') + 1.0",
    "dot": "double s = dotProduct(params.q, 'embedding'); return s < 0 ? 1 / (1 - s) : s + 1;",
    "l2": "1 / (1 + l2norm(params.q, 'embedding'))",
}  # the documented script_score forms (scores must be non-negative)
ANALYZERS = {"default": "standard", "english": "english"}
# mapping types -> the suite's field types (schema-first series)
SUITE_TYPES = {"long": "int", "integer": "int", "double": "float", "float": "float", "keyword": "str", "boolean": "bool"}
# Error types of a write refused by the declared schema: a value the mapping
# cannot parse (document_parsing_exception, formerly mapper_parsing_exception),
# a field a strict mapping does not declare, and the fail processor of the
# index's default pipeline (the required-field check).
REJECTED_TYPES = {"document_parsing_exception", "mapper_parsing_exception", "strict_dynamic_mapping_exception", "fail_processor_exception"}
INDEXED = "idx"  # the keyword sub-field create_index adds to a loaded field
MAX_NUM_CANDIDATES = 10_000  # the knn option's documented limit
PAGE = 10_000  # index.max_result_window: deep reads page with search_after


def es_filter(f: Optional[Filter]) -> dict[str, Any]:
    """Portable filter -> query DSL (filter context: no scoring)."""
    if f is None:
        return {"match_all": {}}
    op = f[0]
    if op == "and":
        return {"bool": {"filter": [es_filter(sub) for sub in f[1:]]}}
    if op == "eq":
        return {"term": {f[1]: f[2]}}
    if op == "in":
        return {"terms": {f[1]: list(f[2])}}
    if op == "range":
        r: dict[str, Any] = {}
        if f[2] is not None:
            r["gte"] = f[2]
        if f[3] is not None:
            r["lt"] = f[3]
        return {"range": {f[1]: r}}
    raise ValueError(op)


def _index_name(name: str) -> str:
    return name.lower()  # index names are lower case


def _error_types(e: Exception) -> set[str]:
    """Every error `type` in an Elasticsearch error body (root causes and
    caused_by chains included)."""
    out: set[str] = set()

    def walk(x: Any) -> None:
        if isinstance(x, dict):
            if isinstance(x.get("type"), str):
                out.add(x["type"])
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(getattr(e, "body", None) or getattr(e, "info", None))
    err = getattr(e, "error", None)
    if isinstance(err, str):
        out.add(err)
    return out


def _required_processor(field: str) -> dict[str, Any]:
    # The fail processor "raises an exception"; the tag names the rule, and
    # describe_clean reads it back from the stored pipeline.
    return {"fail": {"if": f"ctx['{field}'] == null", "message": f"{field} is required", "tag": f"required:{field}"}}


def _indexed(p: dict[str, Any]) -> bool:
    """A mapped field is searchable through an index: not `index: false`, or
    an indexed sub-field."""
    return p.get("index", True) is not False or any(sub.get("index", True) is not False for sub in (p.get("fields") or {}).values())


class ElasticsearchAdapter(Adapter):
    name = "elasticsearch"
    durability = "A"  # index.translog.durability "request" (default): the translog is fsynced before a write is acknowledged
    filter_strategy = "pre-filter (knn.filter: the filter is applied during the approximate kNN search)"
    text_scoring = "BM25 (Lucene, k1 1.2, b 0.75)"
    text_analyzers = ("default", "english")  # standard (the default) and the built-in english analyzer
    schema_method = "GET /<index>/_mapping (dynamic mapping: types inferred on first sight of each field)"
    json_modelling = "one document per customer, orders and items as arrays of objects (object mapping, the default)"
    csv_route = "client-side CSV parse, _bulk requests of 5,000 documents (Elasticsearch has no server-side CSV loader; Logstash/Filebeat/Kibana uploads are separate tools)"
    add_field_note = "dynamic mapping: a new field is mapped on first write; PUT _mapping is the explicit route, used here"
    noop_route = "HEAD / (client ping)"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.BUILTIN,  # composite aggregation over the field, buckets counted (exact; cardinality is approximate)
        # schema-first series (2-6)
        "schema.enforce.type": Support.BUILTIN,  # dynamic: strict + index.mapping.coerce: false
        "schema.enforce.required": Support.EMULATED,  # no mapping rule: a fail processor in the index's default ingest pipeline
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.BUILTIN,  # GET _mapping + the stored default pipelines
        "schema.index": Support.BUILTIN,  # every mapped field is indexed at write: a keyword sub-field + _update_by_query
    }
    index_note = "every mapped field is indexed at write; an index on loaded data = a new keyword sub-field + _update_by_query (Elasticsearch's documented route)"
    BULK = 5000

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.es = None
        self._columns: dict[str, dict[str, str]] = {}
        self._index_tasks: dict[tuple[str, str], str] = {}

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        from elasticsearch import Elasticsearch

        self.es = Elasticsearch(self.endpoint.get("url", "http://127.0.0.1:19200"), request_timeout=settle_s(), retry_on_timeout=False)

    def close(self) -> None:
        if self.es is not None:
            self.es.close()

    def noop(self) -> None:
        self.es.ping()

    def server_version(self) -> str:
        return self.es.info()["version"]["number"]

    def reset(self) -> None:
        names = [n for n in self.es.indices.get(index="*", expand_wildcards="open,closed").keys() if not n.startswith(".")]
        if names:
            self.es.indices.delete(index=",".join(names))
        pipelines = [n for n in self.es.options(ignore_status=404).ingest.get_pipeline(id="rbench-*").keys() if n.startswith("rbench-")]
        for n in pipelines:
            self.es.ingest.delete_pipeline(id=n)
        self._columns.clear()
        self._index_tasks.clear()

    # indexes ------------------------------------------------------------------
    def _create(self, name: str, mappings: dict[str, Any], settings: Optional[dict[str, Any]] = None) -> None:
        base = {"number_of_shards": 1, "number_of_replicas": 0}  # one node: a replica could never be assigned
        self.es.indices.create(index=_index_name(name), settings={**base, **(settings or {})}, mappings=mappings)

    def _bulk(self, index: str, docs: Sequence[tuple[Optional[Any], dict]]) -> int:
        from elasticsearch import helpers

        actions = ({"_index": _index_name(index), **({"_id": i} if i is not None else {}), "_source": d} for i, d in docs)
        ok, errors = helpers.bulk(self.es, actions, chunk_size=self.BULK, raise_on_error=False, request_timeout=settle_s())
        if errors:
            raise RuntimeError(f"bulk: {len(errors)} documents rejected, first: {str(errors[0])[:500]}")
        return ok

    def _finish_bulk(self, index: str, merge: bool = False) -> None:
        name = _index_name(index)
        self.es.indices.put_settings(index=name, settings={"index": {"refresh_interval": None}})  # back to the default
        self.es.indices.refresh(index=name)
        if merge:
            self.es.indices.forcemerge(index=name, max_num_segments=1, wait_for_completion=True, request_timeout=settle_s())
            self.es.indices.refresh(index=name)

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Exact: script_score over unindexed vectors (the documented exact
        # route). Approximate: knn with num_candidates swept; the index type is
        # the vendor default for >= 384 dimensions (bbq_hnsw, binary quantized,
        # re-scored with oversample 3 by default), then full-precision hnsw and
        # int8_hnsw at the default graph settings (m 16, ef_construction 100).
        sweep = [{"num_candidates": min(MAX_NUM_CANDIDATES, max(10, ef))} for ef in ef_sweep]
        return [
            VectorSeries("exact (script_score, no vector index)", "flat", {}, [{}], exact=True),
            VectorSeries("bbq_hnsw (default for >= 384 dims)", "hnsw", {}, sweep, quantization="binary"),
            VectorSeries("hnsw (full precision, defaults m=16 ef_construction=100)", "hnsw", {"type": "hnsw"}, sweep),
            VectorSeries("int8_hnsw (defaults m=16 ef_construction=100)", "hnsw", {"type": "int8_hnsw"}, sweep, quantization="int8"),
        ]

    def _vector_mapping(self, dims: int, metric: str, index: str, build: dict[str, Any]) -> dict[str, Any]:
        if index in ("flat", "none") and not build.get("type"):
            return {"type": "dense_vector", "dims": int(dims), "index": False}
        m: dict[str, Any] = {"type": "dense_vector", "dims": int(dims), "index": True, "similarity": SIMILARITY[metric]}
        if build.get("type"):
            m["index_options"] = {"type": build["type"]}
        return m

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        props: dict[str, Any] = {"doc_id": {"type": "long"}, "embedding": self._vector_mapping(spec.dims, spec.metric, spec.index, spec.index_params)}
        for f, kind in spec.payload_fields.items():
            m: dict[str, Any] = {"type": FIELD_TYPES[kind]}
            if f not in spec.indexed_payload_fields:
                # "no payload index": not indexed, still queryable from doc
                # values (slower), as the mapping docs describe for index: false
                m["index"] = False
            props[f] = m
        self._create(spec.name, {"dynamic": "strict", "properties": props}, {"refresh_interval": "-1"})

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        self._bulk(spec.name, [(it.doc_id, {"doc_id": it.doc_id, **it.payload, "embedding": [float(x) for x in it.vector]}) for it in items])

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        self._finish_bulk(spec.name, merge=True)
        # Record the index type the server actually built (the default one is
        # chosen by the server from dims and licence).
        m = self.es.indices.get_mapping(index=_index_name(spec.name))[_index_name(spec.name)]["mappings"]["properties"]["embedding"]
        opts = m.get("index_options", {})
        want = spec.index_params.get("type")
        got = opts.get("type", "none (not indexed)" if m.get("index") is False else "unreported")
        self.method_check(want is None or got == want, f"embedding index_options: {opts or got} (requested {want or 'the default'})")

    def _search(self, index: str, body: dict[str, Any]) -> list[dict]:
        return self.es.search(index=_index_name(index), **body, source=False, track_total_hits=False)["hits"]["hits"]

    def _knn(self, index: str, query: Sequence[float], k: int, *, filter: Optional[Filter] = None, num_candidates: Optional[int] = None) -> list[dict]:
        knn: dict[str, Any] = {"field": "embedding", "query_vector": [float(x) for x in query], "k": int(k), "num_candidates": max(int(k), int(num_candidates or 10 * k))}
        if filter is not None:
            knn["filter"] = es_filter(filter)
        return self._search(index, {"knn": knn, "size": int(k)})

    def _exact(self, index: str, metric: str, query: Sequence[float], k: int, filter: Optional[Filter]) -> list[dict]:
        q = {"script_score": {"query": es_filter(filter), "script": {"source": EXACT_SCRIPT[metric], "params": {"q": [float(x) for x in query]}}}}
        return self._search(index, {"query": q, "size": int(k)})

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact or spec.index in ("flat", "none"):
            hits = self._exact(spec.name, spec.metric, query, k, filter)
        else:
            hits = self._knn(spec.name, query, k, filter=filter, num_candidates=(params or {}).get("num_candidates"))
        return [int(h["_id"]) for h in hits]

    def filter_query(self, spec, filter, limit) -> list[int]:
        # Deep reads page with search_after on doc_id (from + size stops at
        # index.max_result_window, 10,000).
        out: list[int] = []
        after = None
        while len(out) < limit:
            body: dict[str, Any] = {"query": {"bool": {"filter": [es_filter(filter)]}}, "size": min(PAGE, limit - len(out)), "sort": [{"doc_id": "asc"}]}
            if after is not None:
                body["search_after"] = after
            hits = self._search(spec.name, body)
            if not hits:
                break
            out += [int(h["_id"]) for h in hits]
            after = hits[-1]["sort"]
        return out

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in ANALYZERS:
            raise NotSupported(f"{spec.analyzer} analyzer")
        text = {"type": "text", "analyzer": ANALYZERS[spec.analyzer]}
        props: dict[str, Any] = {"title": text, "body": text}
        if spec.dims:
            # Documents with vectors (hybrid): a flat (brute-force, exact)
            # vector index over a few thousand documents.
            props["embedding"] = {"type": "dense_vector", "dims": int(spec.dims), "index": True, "similarity": SIMILARITY[spec.metric], "index_options": {"type": "flat"}}
        self._create(spec.name, {"properties": props}, {"refresh_interval": "-1"})

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        out = []
        for d in docs:
            src: dict[str, Any] = {"title": d.title, "body": d.body}
            if spec.dims and d.vector is not None:
                src["embedding"] = [float(x) for x in d.vector]
            out.append((d.doc_id, src))
        self._bulk(spec.name, out)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._finish_bulk(spec.name)

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        hits = self._search(spec.name, {"query": {"multi_match": {"query": query, "fields": ["title", "body"]}}, "size": int(k)})
        return [(int(h["_id"]), float(h["_score"])) for h in hits]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        return [(int(h["_id"]), float(h["_score"])) for h in self._knn(spec.name, vector, k, num_candidates=k)]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        # The rrf and linear retrievers need an Enterprise licence (403 on
        # Basic), so both fusions run in the harness, labelled client-side.
        raise NotSupported("built-in fusion (rrf/linear retrievers need an Enterprise licence; this image runs Basic)")

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        import json

        resp = self.es.indices.get_mapping(index="*")
        body = resp.body if hasattr(resp, "body") else dict(resp)
        raw = json.dumps(body)
        labels: dict[str, dict[str, set[str]]] = {}
        for index, m in body.items():
            if index.startswith("."):
                continue
            fields: dict[str, set[str]] = {}
            for name, p in (m.get("mappings", {}).get("properties") or {}).items():
                t = p.get("type", "object" if "properties" in p else "unknown")
                fields[name] = {TYPE_MAP.get(t, t)}
            labels[index] = fields
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=1, raw_sample=raw)

    def add_field(self, table: str, field: str, type_name: str) -> None:
        self.es.indices.put_mapping(index=_index_name(table), properties={field: {"type": FIELD_TYPES.get(type_name, "keyword")}})

    # schema-first (series 2-6) ------------------------------------------------
    # Each entity is an index `<entity>_v<n>` behind the alias `<entity>`, so a
    # mapping change can reindex into a new index and swap the alias (the
    # documented route for changing a field's mapping). The mapping is strict
    # ("dynamic: strict" rejects documents with unknown fields) with
    # index.mapping.coerce false (a value of the wrong JSON type is refused,
    # not coerced); `_meta.entity` keeps the entity's name, since index names
    # are lower case. Fields outside the declared secondary indexes are mapped
    # `index: false` (still queryable from doc values), so the mapping says
    # which fields are indexed. Required fields are checked by a fail
    # processor in the index's default pipeline (mappings have no required
    # fields); uniqueness has no mechanism (only `_id` is unique) and is not
    # supported. The key is the document `_id`, and the mapping does not name
    # it, so describe reports no key.
    @staticmethod
    def _pipeline_id(alias: str) -> str:
        return f"rbench-{alias}"

    def _field_mapping(self, f: FieldDef, indexed: bool) -> dict[str, Any]:
        m: dict[str, Any] = {"type": FIELD_TYPES[f.type]}
        if not indexed:
            m["index"] = False
        return m

    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        if "unique" in enforce:
            raise NotSupported("unique: Elasticsearch has no unique constraint on a field; only the document _id is unique (index API, op_type create)")
        for e in schema.entities:
            alias = _index_name(e.name)
            props = {f.name: self._field_mapping(f, f.name in e.indexes) for f in e.fields}
            settings: dict[str, Any] = {"number_of_shards": 1, "number_of_replicas": 0, "mapping.coerce": False}
            required = [f.name for f in e.fields if f.required and f.name != e.key]
            if required:
                self.es.ingest.put_pipeline(id=self._pipeline_id(alias), description=f"required fields of {e.name}", processors=[_required_processor(f) for f in required])
                settings["default_pipeline"] = self._pipeline_id(alias)
            self.es.indices.create(index=f"{alias}_v1", settings=settings, mappings={"dynamic": "strict", "_meta": {"entity": e.name}, "properties": props}, aliases={alias: {}})

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        try:
            self.es.index(index=_index_name(entity), id=str(row["id"]), document=dict(row))
        except Exception as e:  # noqa: BLE001 - mapped by the server's error type below
            if _error_types(e) & REJECTED_TYPES:
                raise Rejected(str(e)[:300]) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        n = 0
        for chunk in batched(rows, batch_size):
            n += self._bulk(entity, [(str(r["id"]), dict(r)) for r in chunk])
        self.es.indices.refresh(index=_index_name(entity))
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        # GET by id is real time: no refresh needed.
        r = self.es.options(ignore_status=404).get(index=_index_name(entity), id=str(key))
        r = r.body if hasattr(r, "body") else dict(r)
        return dict(r["_source"]) if r.get("found") else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self.es.delete_by_query(index=_index_name(entity), query={"ids": {"values": [str(k) for k in chunk]}}, refresh=True, conflicts="proceed", request_timeout=settle_s())

    def describe_clean(self) -> SchemaFacts:
        # GET _mapping (types, which fields are indexed, the entity name in
        # _meta) and GET _ingest/pipeline (the required-field processors).
        resp = self.es.indices.get_mapping(index="*")
        body = resp.body if hasattr(resp, "body") else dict(resp)
        pl = self.es.options(ignore_status=404).ingest.get_pipeline(id="rbench-*")  # 404 when none exists
        pipes = pl.body if hasattr(pl, "body") else dict(pl)
        raw = json.dumps(body) + "\n" + json.dumps(pipes)
        facts: set[tuple] = set()
        for index, m in sorted(body.items()):
            if index.startswith("."):
                continue
            mp = m.get("mappings", {})
            entity = (mp.get("_meta") or {}).get("entity", index)
            facts.add(("entity", entity))
            for f, p in (mp.get("properties") or {}).items():
                facts.add(("field", entity, f))
                if p.get("type") in SUITE_TYPES:
                    facts.add(("type", entity, f, SUITE_TYPES[p["type"]]))
                if _indexed(p):
                    facts.add(("index", entity, f))
            alias = index.rsplit("_v", 1)[0]
            for proc in (pipes.get(self._pipeline_id(alias)) or {}).get("processors", []):
                tag = (proc.get("fail") or {}).get("tag", "")
                if tag.startswith("required:"):
                    facts.add(("required", entity, tag.split(":", 1)[1]))
        return SchemaFacts(facts=facts, raw_bytes=len(raw.encode()), round_trips=2, raw_sample=raw)

    def _wait_task(self, task: str, timeout: float | None = None) -> dict[str, Any]:
        """Poll GET _tasks/<id> until the task reports completed; a failed
        task, or one with document failures, raises."""
        timeout = timeout or settle_s()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            r = self.es.tasks.get(task_id=task)
            r = r.body if hasattr(r, "body") else dict(r)
            if r.get("completed"):
                if r.get("error") or (r.get("response") or {}).get("failures"):
                    raise RuntimeError(f"task {task} failed: {str(r.get('error') or r['response']['failures'])[:500]}")
                return r
            time.sleep(0.2)
        raise TimeoutError(f"task {task} not complete after {timeout}s")

    def _current(self, entity: str) -> tuple[str, str, dict[str, Any], dict[str, Any]]:
        alias = _index_name(entity)
        index = next(iter(self.es.indices.get_alias(name=alias).keys()))
        mapping = self.es.indices.get_mapping(index=index)[index]["mappings"]
        settings = self.es.indices.get_settings(index=index)[index]["settings"]["index"]
        return alias, index, dict(mapping), settings

    def _reindex_to(self, entity: str, change_mapping, script: str, params: dict[str, Any]) -> None:
        """A new index with the changed mapping, _reindex with a painless
        script that rewrites each _source, then one atomic _aliases request
        that points the alias at the new index and removes the old one."""
        alias, old, mapping, settings = self._current(entity)
        gen = int(old.rsplit("_v", 1)[1]) + 1
        new = f"{alias}_v{gen}"
        change_mapping(mapping["properties"])
        keep = {"number_of_shards": settings.get("number_of_shards", 1), "number_of_replicas": settings.get("number_of_replicas", 0), "mapping.coerce": False}
        if settings.get("default_pipeline"):
            keep["default_pipeline"] = settings["default_pipeline"]
        self.es.indices.create(index=new, settings={**keep, "refresh_interval": "-1"}, mappings=mapping)
        r = self.es.reindex(source={"index": old}, dest={"index": new}, script={"source": script, "lang": "painless", "params": params}, wait_for_completion=False, refresh=False)
        self._wait_task(r["task"])
        self.es.indices.put_settings(index=new, settings={"index": {"refresh_interval": None}})
        self.es.indices.refresh(index=new)
        self.es.indices.update_aliases(actions=[{"add": {"index": new, "alias": alias}}, {"remove_index": {"index": old}}])

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # A field's type cannot change in place; the documented route is a
        # new index and _reindex. The script converts the stored value so
        # _source holds the new type.
        conv = {"str": "String.valueOf(v)", "int": "Long.parseLong(String.valueOf(v))", "float": "Double.parseDouble(String.valueOf(v))", "bool": "Boolean.parseBoolean(String.valueOf(v))"}[new_type]

        def mapping(props: dict[str, Any]) -> None:
            props[field] = {**{k: v for k, v in props[field].items() if k != "type"}, "type": FIELD_TYPES[new_type]}

        self._reindex_to(entity, mapping, f"def v = ctx._source[params.f]; if (v != null) {{ ctx._source[params.f] = {conv}; }}", {"f": field})
        return Support.BUILTIN

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # New index with the field under its new name, _reindex moving the
        # value, alias swap. (A field alias would only add a second name for
        # queries; _source would keep the old name.)
        def mapping(props: dict[str, Any]) -> None:
            props[new] = props.pop(old)

        self._reindex_to(entity, mapping, "if (ctx._source.containsKey(params.o)) { ctx._source[params.n] = ctx._source.remove(params.o); }", {"o": old, "n": new})
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # The mapping gains the field (put mapping); a set processor with
        # override false in the default pipeline gives every later write the
        # default (mappings have no defaults); _update_by_query through that
        # pipeline fills the stored documents.
        alias, index, mapping, settings = self._current(entity)
        pid = self._pipeline_id(alias)
        existing = self.es.options(ignore_status=404).ingest.get_pipeline(id=pid) if settings.get("default_pipeline") else {}
        existing = existing.body if hasattr(existing, "body") else dict(existing)
        procs = list((existing.get(pid) or {}).get("processors", []))
        procs = [{"set": {"field": field.name, "value": field.default, "override": False, "tag": f"default:{field.name}"}}] + procs
        # The mapping first: a strict mapping would refuse the field the
        # pipeline starts setting.
        self.es.indices.put_mapping(index=alias, properties={field.name: self._field_mapping(field, False)})
        self.es.ingest.put_pipeline(id=pid, description=f"required fields of {entity}", processors=procs)
        if not settings.get("default_pipeline"):
            self.es.indices.put_settings(index=index, settings={"index": {"default_pipeline": pid}})
        r = self.es.update_by_query(index=alias, pipeline=pid, query={"bool": {"must_not": {"exists": {"field": field.name}}}}, conflicts="proceed", wait_for_completion=False)
        self._wait_task(r["task"])
        self.es.indices.refresh(index=alias)
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # The field gains an indexed keyword sub-field (put mapping may add
        # multi-fields to an existing field, the other parameters restated),
        # and _update_by_query re-indexes the stored documents into it ("pick
        # up a new property"). Returns once the task has started.
        alias, _, mapping, _ = self._current(entity)
        p = dict(mapping["properties"][field])
        p["fields"] = {**(p.get("fields") or {}), INDEXED: {"type": "keyword"}}
        self.es.indices.put_mapping(index=alias, properties={field: p})
        r = self.es.update_by_query(index=alias, conflicts="proceed", wait_for_completion=False)
        self._index_tasks[(entity, field)] = r["task"]

    def index_usable(self, entity: str, field: str) -> bool:
        task = self._index_tasks.get((entity, field))
        if task is None:
            return False
        r = self.es.tasks.get(task_id=task)
        r = r.body if hasattr(r, "body") else dict(r)
        if not r.get("completed"):
            return False
        if r.get("error") or (r.get("response") or {}).get("failures"):
            raise RuntimeError(f"_update_by_query for {entity}.{field} failed: {str(r.get('error') or r['response']['failures'])[:500]}")
        self.es.indices.refresh(index=_index_name(entity))
        return True

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(docs, batch_size):
            n += self._bulk(label, [(None, dict(d)) for d in chunk])
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        self._create(table, {"dynamic": "strict", "properties": {c: {"type": FIELD_TYPES[t]} for c, t in columns.items()}})
        self._columns[table] = dict(columns)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        if len(rows) == 1:
            self.es.index(index=_index_name(table), document=dict(rows[0]))
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            n += self._bulk(table, [(None, dict(r)) for r in chunk])
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda s: s.lower() == "true"}
        n = 0
        with open(path, newline="", encoding="utf-8") as fh:
            for chunk in batched(csv.DictReader(fh), self.BULK):
                n += self._bulk(table, [(None, {k: conv.get(columns.get(k, "str"), str)(v) for k, v in row.items()}) for row in chunk])
        return n

    def count(self, table: str) -> int:
        name = _index_name(table)
        if not self.es.indices.exists(index=name):
            return 0
        self.es.indices.refresh(index=name)
        return int(self.es.count(index=name)["count"])

    # aggregations -------------------------------------------------------------
    METRICS = {"sum": "sum", "avg": "avg", "min": "min", "max": "max"}

    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        index = _index_name(q.table)
        query = {"bool": {"filter": [es_filter(q.filter)]}}
        distinct = [(n, fld) for n, (fn, fld) in q.aggs.items() if fn == "count_distinct"]
        if distinct:
            if len(q.aggs) != 1 or q.group_by:
                raise NotSupported("count distinct mixed with other aggregates")
            name, fld = distinct[0]
            return [{name: len(self._composite(index, query, (fld,), {}))}]
        metrics: dict[str, Any] = {}
        for name, (fn, fld) in q.aggs.items():
            if fn == "count":
                if fld is not None:
                    metrics[name] = {"value_count": {"field": fld}}
            elif fn in self.METRICS:
                metrics[name] = {self.METRICS[fn]: {"field": fld}}
            else:
                raise NotSupported(fn)
        if not q.group_by:
            resp = self.es.search(index=index, query=query, size=0, aggs=metrics or None, track_total_hits=True)
            row: dict[str, Any] = {}
            for name, (fn, fld) in q.aggs.items():
                row[name] = int(resp["hits"]["total"]["value"]) if (fn == "count" and fld is None) else self._metric(resp["aggregations"][name], fn)
            return [row]
        out = []
        for b in self._composite(index, query, q.group_by, metrics):
            row = dict(b["key"])
            for name, (fn, fld) in q.aggs.items():
                row[name] = int(b["doc_count"]) if (fn == "count" and fld is None) else self._metric(b[name], fn)
            out.append(row)
        return out

    @staticmethod
    def _metric(agg: dict, fn: str) -> Any:
        v = agg.get("value")
        return int(v) if fn == "count" and v is not None else v

    def _composite(self, index: str, query: dict, group_by: Sequence[str], metrics: dict) -> list[dict]:
        """Every bucket of a composite aggregation (exact, paged with after_key)."""
        buckets: list[dict] = []
        after = None
        while True:
            comp: dict[str, Any] = {"size": 10_000, "sources": [{g: {"terms": {"field": g}}} for g in group_by]}
            if after:
                comp["after"] = after
            agg: dict[str, Any] = {"composite": comp}
            if metrics:
                agg["aggs"] = metrics
            resp = self.es.search(index=index, query=query, size=0, aggs={"g": agg})
            g = resp["aggregations"]["g"]
            buckets += g["buckets"]
            after = g.get("after_key")
            if not after or not g["buckets"]:
                return buckets
