"""RushDB 3.x over its native Protocol v1 (POST /protocol/v1/execute).

Everything goes through the native JSON protocol, RushDB's primary
interface, sent with the official Python SDK (`rushdb`, direct mode): its
protocol transport `client.engine` keeps one HTTP/1.1 keep-alive connection
per thread (the client guidance in docs/manual/connectivity/http-api.md).
Statement languages are not used, so no language flag changes the server's
defaults. Vectors are sent as JSON number arrays, what RushDB's own
SDKs send. The protocol's binary form, `{"f32": "<base64>"}`
(docs/manual/indexes-and-search/vector-search.md, "Sending vectors"), is
used only when RBENCH_VECTOR_WIRE=binary, recorded in env.json and never a
headline series: other HTTP/JSON and SQL-text adapters send numbers as text
too, so a client-side encoding advantage given to one system only would not
be a comparison of the databases.
"""

from __future__ import annotations

import base64
import csv
import io
import json
import os
import random
import time
from typing import Any, Callable, Optional, Sequence

import numpy as np

from ._cypher import lucene_escape
from .base import (
    Adapter,
    AggQuery,
    Doc,
    Filter,
    GraphSpec,
    FieldDef,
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

TYPE_MAP = {"number": "number", "string": "string", "boolean": "boolean", "datetime": "string", "null": "null", "vector": "array"}


# The HTTP endpoint rejects request bodies above 16 MiB (`413 length limit
# exceeded`, plain text). Ingest batches are split to stay under this.
MAX_BODY_BYTES = 12 * 1024 * 1024
# Records per key-range DML statement in a schema-area change: its write plan
# stays far under the 16 MiB response budget, and a short statement rarely
# meets a concurrent write in its snapshot window.
CHANGE_BATCH = 20_000
MIN_CHANGE_BATCH = 250  # the smallest range; a conflict there is resent until the change deadline
def _conflict(e: Exception) -> bool:
    """The documented retryable snapshot conflict of a statement write."""
    return getattr(e, "code", None) in ("conflict", "write_conflict") or "serializable_conflict" in str(e)


CHANGE_RETRIES = 5  # attempts per statement on a snapshot conflict before its range is halved


def f32_vector(v: Sequence[float]) -> dict[str, str]:
    """A vector in the protocol's binary form: the standard base64 of its
    components as little-endian float32s. The suite's vectors are float32, so
    the engine receives the same bits a JSON number array would give it."""
    return {"f32": base64.b64encode(np.asarray(v, dtype="<f4").tobytes()).decode("ascii")}


def wire_vector(v: Sequence[float]) -> Any:
    """A vector as the adapter sends it: a JSON number array (the SDKs'
    default), or the binary form with RBENCH_VECTOR_WIRE=binary."""
    if os.environ.get("RBENCH_VECTOR_WIRE") == "binary":
        return f32_vector(v)
    return [float(x) for x in np.asarray(v, dtype="<f4")]


class RushDBAdapter(Adapter):
    name = "rushdb"
    durability = "A"  # resources.durability: local (default): fsync before acknowledging
    filter_strategy = "pre-filter (planner resolves the predicate to a candidate set before ranking)"
    text_scoring = "BM25"
    text_analyzers = ("default",)  # one built-in analyzer; no stemming or stop words
    schema_method = "describe.schema (catalog kept on every write)"
    json_modelling = "nested objects become linked child records (ingest.documents)"
    csv_route = "ingest.csv"
    add_field_note = "schemaless: a new field is written directly"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,  # unique indexes (3.0.14+)
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.EMULATED,  # groupBy + count of groups
        "graph": Support.BUILTIN,
        "traversal": Support.BUILTIN,
        "traversal.shortest_path": Support.BUILTIN,  # query.path (bidirectional BFS)
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.db: Any = None  # rushdb.RushDB in direct mode
        self._ids: dict[str, dict[str, int]] = {}  # label -> record id -> suite id
        self._rid: dict[str, dict[int, str]] = {}  # label -> suite id -> record id
        self._schema: Optional[SchemaDef] = None

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        from rushdb import RushDB

        self.db = RushDB(self.endpoint.get("token", "rbench-token"), direct=True, engine_url=self.endpoint.get("url", "http://127.0.0.1:3000"))
        self.db.engine.timeout = settle_s()  # SDK default 120 s; large ingest batches and graph loads may need more

    def close(self) -> None:
        if self.db:
            self.db.engine.close()

    def _op(self, operation: dict[str, Any]) -> dict[str, Any]:
        assert self.db is not None
        return self.db.engine.execute(operation)

    noop_route = "describe buildInfo (rushdb SDK, direct mode)"

    def noop(self) -> None:
        self._op({"kind": "describe", "describe": {"kind": "buildInfo"}})

    def server_version(self) -> str:
        return self._op({"kind": "describe", "describe": {"kind": "buildInfo"}})["build"]["version"]

    def reset(self) -> None:
        for idx in self._op({"kind": "describe", "describe": {"kind": "vectorIndexes"}}).get("indexes", []):
            self._op({"kind": "index", "index": {"kind": "dropVector", "name": idx["name"]}})
        for idx in self._op({"kind": "describe", "describe": {"kind": "indexes"}}).get("indexes", []):
            self._op({"kind": "index", "index": {"kind": "drop", "name": idx["name"]}})
        self._op({"kind": "purgeTenant"})
        self._ids.clear()
        self._rid.clear()

    # predicates ---------------------------------------------------------------
    @staticmethod
    def predicate(f: Optional[Filter]) -> dict[str, Any]:
        if f is None:
            return {}
        op = f[0]
        if op == "and":
            out: dict[str, Any] = {}
            parts = [RushDBAdapter.predicate(sub) for sub in f[1:]]
            if len({k for p in parts for k in p}) == sum(len(p) for p in parts):
                for p in parts:
                    out.update(p)
                return out
            return {"$and": parts}
        if op == "eq":
            return {f[1]: f[2]}
        if op == "in":
            return {f[1]: {"$in": list(f[2])}}
        if op == "range":
            cond: dict[str, Any] = {}
            if f[2] is not None:
                cond["$gte"] = f[2]
            if f[3] is not None:
                cond["$lt"] = f[3]
            return {f[1]: cond}
        raise ValueError(op)

    # ids ----------------------------------------------------------------------
    def _remember(self, label: str, records: Sequence[dict], key: str) -> None:
        ids = self._ids.setdefault(label, {})
        rid = self._rid.setdefault(label, {})
        for r in records:
            props = r.get("properties", r)
            if r.get("label", label) != label or key not in props:
                continue
            sid = int(props[key])
            ids[r["id"]] = sid
            rid[sid] = r["id"]

    def _ingest(self, label: str, docs: list[dict], key: Optional[str] = None) -> dict[str, Any]:
        size = len(json.dumps(docs[0])) * len(docs) if docs else 0  # estimate; no full serialisation in the timed load
        if size > MAX_BODY_BYTES and len(docs) > 1:
            half = len(docs) // 2
            a, b = self._ingest(label, docs[:half], key), self._ingest(label, docs[half:], key)
            return {**b, "count": a.get("count", 0) + b.get("count", 0)}
        resp = self._op({"kind": "ingest", "ingest": {"kind": "documents", "label": label, "documents": docs, "options": {"returnResult": key is not None}}})
        if key:
            self._remember(label, resp.get("records", []), key)
        return resp

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # HNSW build parameters are fixed at the engine's defaults (not settable
        # in 3.0.x); the search breadth is `ef`. See TUNING.md.
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            # Graph precision is the server setting `resources.vector-graph-scalar`
            # (RUSHDB_VECTOR_GRAPH_SCALAR): i8 by default since 3.0.16, or f16;
            # candidates are re-scored against the stored 32-bit vectors either
            # way, so RushDB has no full-precision ANN series
            # (docs/manual/indexes-and-search/vector-search.md, "Graph precision").
            # `graph_scalar` is not sent: it is the precision the built graph
            # must report, checked in finish_vector_load.
            VectorSeries("hnsw (engine defaults, I8 graph, exact rerank)", "hnsw", {"graph_scalar": "i8"}, [{"ef": ef} for ef in ef_sweep], quantization="int8"),
            VectorSeries("hnsw (F16 graph, exact rerank)", "hnsw", {"graph_scalar": "f16"}, [{"ef": ef} for ef in ef_sweep], quantization="f16",
                         server_env={"RUSHDB_VECTOR_GRAPH_SCALAR": "f16"}),
        ]

    def _vindex(self, spec) -> str:
        return f"{spec.name}-embedding"

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.metric not in ("cosine", "dot", "l2"):
            raise NotSupported(spec.metric)
        self._op({"kind": "index", "index": {"kind": "createVector", "definition": {"name": self._vindex(spec), "label": spec.name, "property": "embedding", "dimensions": spec.dims, "similarity": {"l2": "euclidean"}.get(spec.metric, spec.metric)}}})
        for field in spec.indexed_payload_fields:
            self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{spec.name}_{field}", "label": spec.name, "property": field}}})

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        docs = [{"doc_id": it.doc_id, **it.payload, "$vectors": [{"propertyName": "embedding", "vector": wire_vector(it.vector), "index": self._vindex(spec)}]} for it in items]
        self._ingest(spec.name, docs)

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # Wait for declared payload indexes to be ready, then for the ANN graph:
        # the first `mode: ann` query starts building a graph that is not
        # resident and is answered exactly (`fallback: annWarming`) until the
        # build is done, so the index is queryable as ANN only once a query
        # reports `vectorSearch.mode == "ann"`.
        self._wait_indexes()
        if spec.index == "hnsw" and spec.metric == "cosine":
            probe = {"labels": [spec.name], "property": "embedding", "index": self._vindex(spec), "vector": wire_vector([1.0] + [0.0] * (spec.dims - 1)), "limit": 1, "mode": "ann"}
            deadline = time.monotonic() + settle_s()
            while time.monotonic() < deadline:
                if (self._op({"kind": "query", "query": {"kind": "vector", "query": probe}}).get("vectorSearch") or {}).get("mode") == "ann":
                    self._check_graph_scalar(spec)
                    return
                time.sleep(0.05)
            raise TimeoutError("ANN graph not built")

    def _graph_scalars(self, spec) -> dict[str, int] | None:
        """The resident graph's segments counted by precision, e.g. {"f16": 2}
        (`annLifecycle.graphScalars` of the index stats; null while the graph is
        not resident). docs/manual/indexes-and-search/vector-search.md, "Index status"."""
        stats = self._op({"kind": "describe", "describe": {"kind": "vectorIndex", "name": self._vindex(spec)}}).get("stats") or {}
        return (stats.get("annLifecycle") or {}).get("graphScalars")

    def _check_graph_scalar(self, spec) -> None:
        # The precision is a server setting, so the series is verified from what
        # the built graph reports: only segments of the expected precision.
        want = spec.index_params.get("graph_scalar")
        if not want:
            return
        got = self._graph_scalars(spec)
        self._built_scalars = got
        ok = bool(got) and set(got) == {want}
        self.method_check(ok, f"graph precision {'verified' if ok else 'not verified'}: annLifecycle.graphScalars {got} (expected only {want} segments)")

    def vector_build_info(self, spec) -> dict[str, Any]:
        if "_built_scalars" not in self.__dict__:
            return {}
        return {"graph_scalars": self.__dict__.pop("_built_scalars")}

    def _wait_indexes(self) -> None:
        deadline = time.monotonic() + settle_s()
        while time.monotonic() < deadline:
            idx = self._op({"kind": "describe", "describe": {"kind": "indexes"}}).get("indexes", [])
            if all(i.get("state", i.get("status")) == "ready" for i in idx):
                return
            time.sleep(0.05)
        raise TimeoutError("indexes not ready")

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        q: dict[str, Any] = {"labels": [spec.name], "property": "embedding", "index": self._vindex(spec), "vector": wire_vector(query), "limit": k, "predicate": self.predicate(filter)}
        if exact:
            q["mode"] = "exact"
        elif params and "ef" in params:
            q["mode"] = "ann"
            q["ef"] = params["ef"]
        resp = self._op({"kind": "query", "query": {"kind": "vector", "query": q}})
        return [int(r["properties"]["doc_id"]) for r in resp["records"]]

    def filter_query(self, spec, filter, limit) -> list[int]:
        resp = self._op({"kind": "query", "query": {"kind": "records", "query": {"labels": [spec.name], "predicate": self.predicate(filter), "select": {"doc_id": "$record.doc_id"}, "limit": limit}}})
        return [int(r["doc_id"]) for r in resp["rows"]]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer != "default":
            raise NotSupported(f"{spec.analyzer} analyzer")
        if spec.dims:
            self._op({"kind": "index", "index": {"kind": "createVector", "definition": {"name": f"{spec.name}-embedding", "label": spec.name, "property": "embedding", "dimensions": spec.dims, "similarity": spec.metric}}})

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        out = []
        for d in docs:
            doc: dict[str, Any] = {"doc_id": d.doc_id, "title": d.title, "body": d.body, **d.payload}
            if spec.dims and d.vector is not None:
                doc["$vectors"] = [{"propertyName": "embedding", "vector": wire_vector(d.vector), "index": f"{spec.name}-embedding"}]
            out.append(doc)
        self._ingest(spec.name, out, key="doc_id")

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        # Text indexes are created after the load (vendor guidance: build online
        # over existing records), default eventual consistency.
        self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{spec.name}_text", "label": spec.name, "property": "*", "kind": "text"}}})
        self._wait_indexes()
        deadline = time.monotonic() + settle_s()
        while time.monotonic() < deadline:
            r = self._op({"kind": "query", "query": {"kind": "text", "index": f"{spec.name}_text", "query": "warmup", "limit": 1}})
            if r.get("pending", 0) == 0:
                return
            time.sleep(0.05)
        raise TimeoutError(f"text index {spec.name}_text still pending after {settle_s():.0f} s")

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        resp = self._op({"kind": "query", "query": {"kind": "text", "index": f"{spec.name}_text", "query": query, "limit": k}})
        ids = self._ids.get(spec.name, {})
        return [(ids[r["id"]], float(r["score"])) for r in resp["rows"] if r["id"] in ids]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        resp = self._op({"kind": "query", "query": {"kind": "vector", "query": {"labels": [spec.name], "property": "embedding", "index": f"{spec.name}-embedding", "vector": wire_vector(vector), "limit": k}}})
        return [int(r["properties"]["doc_id"]) for r in resp["records"]]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        q = {
            "labels": [spec.name],
            "vector": {"property": "embedding", "vector": wire_vector(vector), "index": f"{spec.name}-embedding"},
            "text": {"index": f"{spec.name}_text", "query": query},
            "limit": k,
            "fusion": fusion,
        }
        if fusion == "rrf":
            q["rrfK"] = rrf_k
        resp = self._op({"kind": "query", "query": {"kind": "hybrid", "query": q}})
        return [int(r["properties"]["doc_id"]) for r in resp["records"]]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        # The SDK returns parsed responses; their size is measured as compact
        # JSON (the engine's own encoding), without the HTTP envelope.
        resp = self._op({"kind": "describe", "describe": {"kind": "schema", "query": {}, "detail": "catalog"}})
        raw = _compact(resp)
        schema = resp["schema"]
        labels: dict[str, dict[str, set[str]]] = {l["name"]: {} for l in schema["labels"]}
        # Per-label properties: one more round trip per label, as an agent would do.
        trips = 1
        for name in list(labels):
            pr = self._op({"kind": "describe", "describe": {"kind": "properties", "query": {"labels": [name]}}})
            trips += 1
            raw += _compact(pr)
            for p in pr.get("properties", []):
                t = "array" if p.get("isArray") else TYPE_MAP.get(p.get("type", ""), p.get("type", ""))
                labels[name].setdefault(p["name"], set()).add(t)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first series (schema area, series 2-6) ------------------------------
    # Documented routes at 3.0.15 (systems/rushdb/TUNING.md, re-checked at
    # 3.0.16): unique indexes refuse a write that repeats a value (409
    # conflict; capability `uniqueIndexes`). There is no declared type or
    # required property: "no write is rejected for a type mismatch" (LMPG
    # layout), and Cypher's IS NOT NULL and type constraints fail, so those
    # two rules are not supported. Changes to populated data go through the
    # documented DML: SQL `UPDATE` and the Mongo-syntax `updateMany`, one
    # statement per key range of CHANGE_BATCH records (one atomic commit each;
    # see _ranged_dml), `deleteProperty` (one commit).
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        for rule in enforce:
            if rule == "type":
                raise NotSupported("enforcing a declared type: records are schemaless, no write is rejected for a type mismatch (LMPG layout)")
            if rule == "required":
                raise NotSupported("enforcing a required property: no NOT NULL / existence declaration (Cypher IS NOT NULL constraints fail)")
        self._schema = schema
        for e in schema.entities:
            # The key gets an ordered index, as a primary key or a node_range
            # index elsewhere: point reads and key-range DML read it instead of
            # walking the label (writing-data.md, upserts on a large label;
            # sql.md, DML is planned on the indexes).
            if e.key not in e.indexes:
                self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{e.name}_{e.key}_key", "label": e.name, "property": e.key}}})
            for f in e.indexes:
                self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{e.name}_{f}", "label": e.name, "property": f}}})
            if "unique" in enforce:
                # Declared before the load, so every write is checked against it.
                for f in e.fields:
                    if f.unique and f.name != e.key:
                        self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{e.name}_{f.name}_unique", "label": e.name, "property": f.name, "kind": "unique"}}})
        self._wait_indexes()

    def insert_records(self, entity: str, rows: Sequence[dict], batch_size: int) -> int:
        e = self._schema.entity(entity)
        n = 0
        for chunk in batched(rows, batch_size):
            self._ingest(entity, [dict(r) for r in chunk], key=e.key)
            n += len(chunk)
        # Relations from this entity to targets already loaded: one typed link
        # per record (linkRecordsPairs, as the graph area loads edges).
        for r in self._schema.relations:
            if r.source != entity:
                continue
            src, dst = self._rid[entity], self._rid.get(r.target, {})
            pairs = [{"sourceId": src[row[e.key]], "targetId": dst[row[r.field]]} for row in rows if row.get(r.field) in dst]
            for chunk in batched(pairs, 500):
                self._op({"kind": "mutate", "mutation": {"kind": "linkRecordsPairs", "command": {"relationType": r.name, "pairs": list(chunk)}}})
        return n

    def insert_record(self, entity: str, row: dict) -> None:
        from rushdb.common import RushDBError

        try:
            self._op({"kind": "mutate", "mutation": {"kind": "putRecord", "mode": "create", "label": entity, "properties": dict(row), "options": {}}})
        except RushDBError as e:
            # A unique index refuses the write with `conflict` and names the
            # label and property in error.details (Indexes, "Unique indexes").
            if e.code == "conflict" and "unique constraint" in str(e):
                raise Rejected(str(e)) from e
            raise

    def _dml(self, language: str, statement: str, retries: int = 20) -> dict:
        """One documented DML statement; retried on the documented snapshot
        conflict (another write changed the tenant meanwhile), with jittered
        backoff (writing-data.md, commit order and retries)."""
        from rushdb.common import RushDBError

        for attempt in range(retries):
            try:
                return self._op({"kind": "mutate", "mutation": {"kind": "statement", "language": language, "statement": statement}})
            except RushDBError as e:
                if not _conflict(e) or attempt == retries - 1:
                    raise
                self.conflict_retries = getattr(self, "conflict_retries", 0) + 1
                self.check_deadline("a DML statement retried on snapshot conflicts")
                time.sleep(random.uniform(0, min(0.5, 0.01 * 2 ** min(attempt, 10))))
        raise AssertionError("unreachable")

    def _key_at(self, entity: str, key: str, position: int) -> Any:
        """The key of the record at this position in key order, from the key's
        ordered index (`order` and `offset`, search queries); None past the end."""
        q = {"labels": [entity], "order": {key: "asc"}, "offset": position, "limit": 1}
        recs = self._op({"kind": "query", "query": {"kind": "records", "query": q}}).get("records", [])
        return recs[0].get("properties", recs[0])[key] if recs else None

    def _ranged_dml(self, entity: str, statement: Callable[[Any, Any], tuple[str, str]]) -> None:
        """A change over every record as key-range statements, each one atomic
        commit. One statement over the whole label holds its write plan (ids
        and new values) in the response budget, the 16 MiB body limit (sql.md,
        Limits), and at 1M records exceeds it. A statement also fails the
        snapshot check when any write lands while it runs (writing-data.md),
        and the schema area's probe writes every 50 ms, so a range that keeps
        conflicting is halved (down to MIN_CHANGE_BATCH records, resent there
        until the change deadline): a shorter statement fits between writes."""
        from rushdb.common import RushDBError

        key = self._key(entity)
        pos, batch = 0, CHANGE_BATCH
        lo = self._key_at(entity, key, 0)
        if lo is None:
            raise RuntimeError(f"no records of {entity} to page a change over")
        while lo is not None:
            self.check_deadline(f"change of {entity}")
            hi = self._key_at(entity, key, pos + batch)
            smallest = batch <= MIN_CHANGE_BATCH
            try:
                self._dml(*statement(lo, hi), retries=10**9 if smallest else CHANGE_RETRIES)
            except RushDBError as e:
                if smallest or not _conflict(e):
                    raise
                batch //= 2
                continue
            pos, lo = pos + batch, hi

    @staticmethod
    def _sql_range(key: str, lo: Any, hi: Any) -> str:
        return f'"{key}" >= {int(lo)}' + (f' AND "{key}" < {int(hi)}' if hi is not None else "")

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        cast = {"str": "VARCHAR", "int": "BIGINT", "float": "DOUBLE"}[new_type]
        key = self._schema.entity(entity).key
        self._ranged_dml(entity, lambda lo, hi: ("sql", f'UPDATE "{entity}" SET "{field}" = CAST("{field}" AS {cast}) WHERE {self._sql_range(key, lo, hi)}'))
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # SQL can set only existing columns, so the new property is given to one
        # record through the native API first; then key-range UPDATEs copy the
        # values and deleteProperty removes the old name (documented
        # operations executed by the server, driven in batches by the harness:
        # emulated, as every batched change).
        # deleteProperty removes the name from every label of the tenant; this
        # series loads one label only.
        first = self._op({"kind": "query", "query": {"kind": "records", "query": {"labels": [entity], "limit": 1}}})["records"][0]
        props = first.get("properties", first)
        self._op({"kind": "mutate", "mutation": {"kind": "putRecord", "mode": "merge", "id": first["id"], "properties": {new: props.get(old)}, "options": {}}})
        key = self._schema.entity(entity).key
        self._ranged_dml(entity, lambda lo, hi: ("sql", f'UPDATE "{entity}" SET "{new}" = "{old}" WHERE {self._sql_range(key, lo, hi)}'))
        self._op({"kind": "mutate", "mutation": {"kind": "deleteProperty", "name": old}})
        return Support.EMULATED

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # Mongo-syntax updateMany with $set per key range. RushDB has no
        # required declaration or property default, so later writes are not
        # forced to carry it: filled, not required (labelled emulated, as for
        # every system in that position; disciplines/schema/spec.md).
        key = self._schema.entity(entity).key

        def stmt(lo: Any, hi: Any) -> tuple[str, str]:
            rng = {"$gte": lo, **({"$lt": hi} if hi is not None else {})}
            return "mongo", json.dumps({"updateMany": {"collection": entity, "filter": {key: rng}, "update": {"$set": {field.name: field.default}}}})

        self._ranged_dml(entity, stmt)
        return Support.EMULATED

    def _key(self, entity: str) -> str:
        # A probe adapter on a second connection never declared the schema;
        # the suite's entities are keyed by "id".
        schema = getattr(self, "_schema", None)
        return schema.entity(entity).key if schema is not None else "id"

    def read_record(self, entity: str, key: Any) -> Optional[dict]:
        resp = self._op({"kind": "query", "query": {"kind": "records", "query": {"labels": [entity], "predicate": {self._key(entity): key}, "limit": 1}}})
        recs = resp.get("records", [])
        return dict(recs[0].get("properties", recs[0])) if recs else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        key = self._key(entity)
        for chunk in batched(list(keys), 5_000):
            self._op({"kind": "mutate", "mutation": {"kind": "deleteRecords", "query": {"labels": [entity], "predicate": {key: {"$in": list(chunk)}}}}})

    def describe_clean(self) -> SchemaFacts:
        # One catalog call (labels, properties, relationship types with their
        # endpoint labels) plus describe.properties per label, as describe_schema.
        # The catalog's `number` does not say integer or float, so no type fact
        # is reported for it; ordered indexes come from describe.indexes.
        resp = self._op({"kind": "describe", "describe": {"kind": "schema", "query": {}, "detail": "catalog"}})
        raw, trips = _compact(resp), 1
        schema = resp["schema"]
        facts: set[tuple] = set()
        names = {"string": "str", "boolean": "bool"}
        for l in schema.get("labels", []):
            facts.add(("entity", l["name"]))
        for p in schema.get("properties", []):
            facts.add(("field", p["label"], p["name"]))
            if p.get("type") in names and not p.get("isArray"):
                facts.add(("type", p["label"], p["name"], names[p["type"]]))
        for r in schema.get("relationships", []):
            facts.add(("relation", r["sourceLabel"], r["targetLabel"]))
        idx = self._op({"kind": "describe", "describe": {"kind": "indexes"}})
        raw, trips = raw + _compact(idx), trips + 1
        for i in idx.get("indexes", []):
            if i.get("label") and i.get("property"):
                facts.add(("index", i["label"], i["property"]))
        return SchemaFacts(facts=facts, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    def create_index(self, entity: str, field: str) -> None:
        self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{entity}_{field}", "label": entity, "property": field}}})

    def index_usable(self, entity: str, field: str) -> bool:
        for i in self._op({"kind": "describe", "describe": {"kind": "indexes"}}).get("indexes", []):
            if i.get("name") == f"{entity}_{field}":
                return i.get("state", i.get("status")) == "ready"
        return False

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(docs, batch_size):
            self._ingest(label, list(chunk))
            n += len(chunk)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        # ingest.csv takes CSV text in the request; send it in ~8 MiB chunks
        # (the body limit is 16 MiB), each chunk with the header row.
        n = 0
        with open(path, encoding="utf-8") as fh:
            header = fh.readline()
            buf: list[str] = []
            size = 0
            for line in fh:
                buf.append(line)
                size += len(line)
                if size > 8 * 2**20:
                    n += self._csv_chunk(table, header, buf)
                    buf, size = [], 0
            if buf:
                n += self._csv_chunk(table, header, buf)
        return n

    def _csv_chunk(self, table: str, header: str, lines: list[str]) -> int:
        self._op({"kind": "ingest", "ingest": {"kind": "csv", "label": table, "data": header + "".join(lines), "parseConfig": {"dynamicTyping": True}, "options": {}}})
        return len(lines)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        if len(rows) == 1:
            self._op({"kind": "mutate", "mutation": {"kind": "putRecord", "mode": "create", "label": table, "properties": dict(rows[0]), "options": {}}})
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            self._ingest(table, [dict(r) for r in chunk])
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        resp = self._op({"kind": "query", "query": {"kind": "records", "query": {"labels": [table], "select": {"n": {"$count": "*"}}}}})
        return int(resp["rows"][0]["n"]) if resp.get("rows") else 0

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        select: dict[str, Any] = {}
        distinct = [(n, fld) for n, (fn, fld) in q.aggs.items() if fn == "count_distinct"]
        if distinct:
            if len(q.aggs) != 1 or q.group_by:
                raise NotSupported("count distinct mixed with other aggregates")
            name, fld = distinct[0]
            resp = self._op({"kind": "query", "query": {"kind": "records", "query": {"labels": [q.table], "predicate": self.predicate(q.filter), "select": {"n": {"$count": "*"}}, "groupBy": [f"$record.{fld}"]}}})
            return [{name: len(resp["rows"])}]
        for name, (fn, fld) in q.aggs.items():
            if fn == "count":
                select[name] = {"$count": "*" if fld is None else f"$record.{fld}"}
            else:
                select[name] = {f"${fn}": f"$record.{fld}"}
        query: dict[str, Any] = {"labels": [q.table], "predicate": self.predicate(q.filter), "select": select}
        if q.group_by:
            query["groupBy"] = [f"$record.{g}" for g in q.group_by]
        resp = self._op({"kind": "query", "query": {"kind": "records", "query": query}})
        return resp["rows"]

    # graph --------------------------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        # Index the anchor property first, as the Cypher and MongoDB adapters
        # do: traversals and shortest paths resolve their endpoints by node_id.
        self._op({"kind": "index", "index": {"kind": "create", "definition": {"name": f"{spec.node_label}_node_id", "label": spec.node_label, "property": "node_id"}}})
        self._wait_indexes()
        for chunk in batched(nodes, 500):
            self._ingest(spec.node_label, [dict(n) for n in chunk], key="node_id")
        rid = self._rid[spec.node_label]
        for chunk in batched(edges, 500):
            pairs = [{"sourceId": rid[a], "targetId": rid[b]} for a, b in chunk]
            self._op({"kind": "mutate", "mutation": {"kind": "linkRecordsPairs", "command": {"relationType": spec.edge_type, "pairs": pairs}}})

    def _reach(self, spec: GraphSpec, start: int, hops: dict | int, predicate: dict | None = None) -> set[int]:
        q = {
            "labels": [spec.node_label],
            "predicate": {**(predicate or {}), spec.node_label: {"$relation": {"type": spec.edge_type, "direction": "both", "hops": hops}, "node_id": start}},
            "select": {"node_id": "$record.node_id"},
        }
        rows = self._cursor_rows(q)
        return {int(r["node_id"]) for r in rows} - {start}

    def _cursor_rows(self, q: dict) -> list[dict]:
        resp = self._op({"kind": "query", "query": {"kind": "records", "query": {**q, "limit": 100_000}}})
        return resp.get("rows", [])

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        return self._reach(spec, node_id, {"min": 1, "max": hops})

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        return self._reach(spec, node_id, {"min": 1, "max": hops}, self.predicate(filter))

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        rid = self._rid[spec.node_label]
        path = {"from": rid[a], "to": rid[b], "type": spec.edge_type, "direction": "both", "maxHops": max_hops}
        records = self._op({"kind": "query", "query": {"kind": "path", "query": path}})["records"]
        return len(records) - 1 if records else None


def _compact(response: dict) -> str:
    return json.dumps(response, separators=(",", ":"), ensure_ascii=False)


def _csv_text(rows: Sequence[dict]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue()
