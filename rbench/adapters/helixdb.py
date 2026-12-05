"""HelixDB (standalone server image) over HTTP.

HelixDB 3.x has no compile or deploy step: queries are operation trees sent
as JSON to ``POST /v2/query`` (the wire format every HelixDB SDK produces),
and the same server also takes Cypher at ``POST /v2/cypher``. The adapter
uses the native operation tree for index lifecycle, vector and BM25 search,
traversals and shortest paths, and Cypher (a supported profile of it) for
bulk row writes, filters, counts and group-by aggregations. Routes are
described in systems/helixdb/TUNING.md.
"""

from __future__ import annotations

import csv
import json
import time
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

MAX_BODY = 8 * 2**20  # local server accepts 16 MiB request bodies
INDEX_REGISTRY = "RbenchIndex"  # node label recording the indexes this suite created
SCHEMA_SAMPLE = 1000
CHANGE_BATCH = 20_000  # nodes per Cypher SET statement in a schema-area change (halved on the 30 s deadline or repeated conflicts)
MIN_CHANGE_BATCH = 100  # the smallest batch; a conflict there is resent until the change deadline
CONFLICT_RESENDS = 3  # resends of a conflicting change statement before its batch is halved


class HelixError(RuntimeError):
    pass


def _ident(name: str) -> str:
    if not name.replace("_", "").isalnum():
        raise ValueError(f"unsafe identifier {name!r}")
    return name


# --- native operation-tree values and predicates ------------------------------

def value(v: Any) -> Any:
    """Python value -> HelixDB PropertyValue (externally tagged, snake_case)."""
    if v is None:
        return "null"
    if isinstance(v, bool):
        return {"bool": v}
    if isinstance(v, int):
        return {"i64": v}
    if isinstance(v, float):
        return {"f64": v}
    if isinstance(v, str):
        return {"string": v}
    if isinstance(v, dict):
        return {"object": {k: value(x) for k, x in v.items()}}
    if isinstance(v, (list, tuple)):
        if v and all(isinstance(x, str) for x in v):
            return {"string_array": list(v)}
        if v and all(isinstance(x, int) and not isinstance(x, bool) for x in v):
            return {"i64_array": list(v)}
        return {"array": [value(x) for x in v]}
    raise TypeError(type(v))


def _cmp(op: str, field: str, v: Any) -> dict:
    return {op: {"left": {"property": field}, "right": {"constant": value(v)}}}


def label_predicate(label: str) -> dict:
    return _cmp("eq", "$label", label)


def native_predicate(f: Optional[Filter]) -> Optional[dict]:
    """Portable filter -> HelixDB Predicate."""
    if f is None:
        return None
    op = f[0]
    if op == "and":
        return {"and": {"predicates": [native_predicate(sub) for sub in f[1:]]}}
    if op == "eq":
        return _cmp("eq", f[1], f[2])
    if op == "in":
        return {"is_in": {"value": {"property": f[1]}, "values": {"constant": value(list(f[2]))}}}
    if op == "range":
        parts = []
        if f[2] is not None:
            parts.append(_cmp("gte", f[1], f[2]))
        if f[3] is not None:
            parts.append(_cmp("lt", f[1], f[3]))
        return parts[0] if len(parts) == 1 else {"and": {"predicates": parts}}
    raise ValueError(op)


def nodes_where(label: str, f: Optional[Filter] = None) -> dict:
    preds = [label_predicate(label)]
    p = native_predicate(f)
    if p is not None:
        preds.append(p)
    return {"nodes_where": {"predicate": preds[0] if len(preds) == 1 else {"and": {"predicates": preds}}}}


def _conditions(f: Optional[Filter]) -> list[tuple[str, str]]:
    """(operator, field) of every leaf condition."""
    if f is None:
        return []
    if f[0] == "and":
        return [c for sub in f[1:] for c in _conditions(sub)]
    return [(f[0], f[1])]


def _count(v: Any) -> int:
    """The count terminal's result: a number, or a one-element list or row."""
    while isinstance(v, (list, dict)):
        v = v[0] if isinstance(v, list) else next(iter(v.values()))
    return int(v)


def cypher_filter(f: Optional[Filter], var: str = "n", params: Optional[dict[str, Any]] = None) -> tuple[str, dict[str, Any]]:
    """Portable filter -> a Cypher WHERE condition with $f<n> parameters."""
    params = {} if params is None else params
    if f is None:
        return "true", params

    def bind(v: Any) -> str:
        name = f"f{len(params)}"
        params[name] = v
        return f"${name}"

    op = f[0]
    if op == "and":
        return "(" + " AND ".join(cypher_filter(sub, var, params)[0] for sub in f[1:]) + ")", params
    field = f"{var}.{_ident(f[1])}"
    if op == "eq":
        return f"{field} = {bind(f[2])}", params
    if op == "in":
        return f"{field} IN {bind(list(f[2]))}", params
    if op == "range":
        conds = []
        if f[2] is not None:
            conds.append(f"{field} >= {bind(f[2])}")
        if f[3] is not None:
            conds.append(f"{field} < {bind(f[3])}")
        return "(" + " AND ".join(conds or ["true"]) + ")", params
    raise ValueError(op)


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
    """A JSON value -> the suite's int|float|str|bool (None otherwise)."""
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "str"
    return None


class HelixDBAdapter(Adapter):
    name = "helixdb"
    durability = "A"  # v0.0.15: a write without X-Helix-Await-Durable waits for the fsynced WAL flush (TUNING.md)
    filter_strategy = "pre-filter (traversal builds the exact candidate set; exact scan for small sets, ACORN-style restricted HNSW walk for large ones)"
    text_scoring = "BM25 (Tantivy)"
    text_analyzers = ("default",)  # the query API creates text indexes with the `standard` analyzer only
    schema_method = f"Cypher: labels(n) and properties(n) over a {SCHEMA_SAMPLE}-node sample per label; value types inferred in the harness (no introspection endpoint)"
    json_modelling = "one node per customer; orders and items stored as a nested array-of-objects property"
    csv_route = "client-side: CSV parsed in the harness and written with Cypher UNWIND $rows CREATE batches (no bulk CSV route)"
    add_field_note = "schemaless: a new property is written directly"
    schema_sample = SCHEMA_SAMPLE  # nodes (and relationships) read per label by describe_schema / describe_clean
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.CLIENT_SIDE,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # Schema-first series: unique equality indexes refuse duplicates; no
        # type or existence declaration. Description sampled with Cypher.
        "schema.enforce.type": Support.NOT_SUPPORTED,
        "schema.enforce.required": Support.NOT_SUPPORTED,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.CLIENT_SIDE,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,  # Cypher aggregation
        "agg.count_distinct": Support.BUILTIN,  # count(DISTINCT x)
        "graph": Support.BUILTIN,
        "traversal": Support.BUILTIN,  # repeat(both).times(h).emit
        "traversal.shortest_path": Support.BUILTIN,  # shortest_path
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.http: Optional[httpx.Client] = None
        # Aggregations that hit Cypher's 30 s deadline, served natively from then on.
        self._native_aggs: set[str] = set()
        self._keys: dict[str, str] = {}  # label -> key property (schema-first series)
        self._relations: list = []  # RelationDef of the declared schema
        self._pending_index: dict[tuple[str, str], Optional[str]] = {}  # (label, property) -> operation_id

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        self.http = httpx.Client(
            base_url=self.endpoint.get("url", "http://127.0.0.1:16969"),
            timeout=httpx.Timeout(settle_s()),
            limits=httpx.Limits(max_keepalive_connections=4),
            headers={"Content-Type": "application/json"},
        )

    def close(self) -> None:
        if self.http:
            self.http.close()

    def _post(self, path: str, body: dict, max_conflict_resends: Optional[int] = None) -> Any:
        """max_conflict_resends: resend a retryable 409 at most this often
        (None: until the settle limit), then raise it to the caller."""
        assert self.http is not None
        deadline = time.monotonic() + settle_s()
        attempt = resends = 0
        while True:
            r = self.http.post(path, content=json.dumps(body))
            if r.status_code == 200:
                return r.json()
            retryable = '"retryable":true' in r.text.replace(" ", "")
            # index_backpressure (429) is retryable and nothing from the request
            # took effect.
            if r.status_code == 429 and retryable and attempt < 59:
                attempt += 1
                time.sleep(min(1.0, 0.01 * 2**attempt))
                continue
            # A retryable conflict (409 with retryable: true, for example
            # transaction_conflict against a concurrent writer) "committed
            # nothing" and "can succeed when resent unchanged" (Query error
            # reference, failure classes). Resent within the settle limit;
            # the resends are counted.
            if r.status_code == 409 and retryable and time.monotonic() < deadline and (max_conflict_resends is None or resends < max_conflict_resends):
                resends += 1
                self.conflict_retries = getattr(self, "conflict_retries", 0) + 1
                attempt += 1
                time.sleep(min(0.5, 0.005 * 2 ** min(attempt, 7)))
                continue
            raise HelixError(f"HTTP {r.status_code} on {path}: {r.text[:800]}")

    def query(self, kind: str, entries: list[tuple[str, dict]], returns: Sequence[str]) -> dict:
        body = {"request_type": kind, "query": {kind: {"entries": [{"query": {"name": n, "root": root}} for n, root in entries], "returns": list(returns)}}}
        return self._post("/v2/query", body)

    def cypher(self, q: str, params: Optional[dict] = None, max_conflict_resends: Optional[int] = None) -> list[list[Any]]:
        return self._post("/v2/cypher", {"query": q, "parameters": params or {}}, max_conflict_resends)["rows"]

    noop_route = "GET /readyz (httpx keep-alive, the query connection)"

    def noop(self) -> None:
        assert self.http is not None
        self.http.get("/readyz").raise_for_status()

    def server_version(self) -> str:
        return self.endpoint.get("version", "v0.0.15")

    def reset(self) -> None:
        for (spec,) in self.cypher(f"MATCH (r:{INDEX_REGISTRY}) RETURN r.spec"):
            try:
                self.query("write", [("drop", {"drop_index": {"spec": json.loads(spec)}})], ["drop"])
            except HelixError:
                pass
        # Every statement must finish within the server's 30 s query deadline
        # (not configurable), and a node can carry a 1536-d vector, so delete
        # in small batches and halve the batch whenever the deadline is hit.
        batch = 2000
        while True:
            try:
                rows = self.cypher(f"MATCH (n) WITH n LIMIT {batch} DETACH DELETE n RETURN count(*)")
            except HelixError as e:
                if "deadline" not in str(e) or batch <= 50:
                    raise
                batch //= 2
                continue
            if not rows or not rows[0][0]:
                break
        self._keys.clear()
        self._relations = []
        self._pending_index.clear()

    # indexes ------------------------------------------------------------------
    def _create_index(self, spec: dict) -> None:
        resp = self.query("write", [("idx", {"create_index": {"spec": spec, "if_not_exists": True}})], ["idx"])
        self.cypher(f"CREATE (r:{INDEX_REGISTRY} {{spec: $spec}})", {"spec": json.dumps(spec)})
        op = resp["idx"].get("operation_id")
        if not op:
            return
        deadline = time.monotonic() + settle_s()
        while True:
            st = self.query("read", [("op", {"get_index_operation": {"operation_id": op}})], ["op"])["op"]
            if st.get("status") == "succeeded":
                return
            if st.get("status") in ("failed", "blocked", "aborted"):
                raise HelixError(f"index operation {op}: {st}")
            if time.monotonic() > deadline:
                raise TimeoutError(f"index operation {op} not done after {settle_s():.0f} s")
            time.sleep(0.1)

    # writes -------------------------------------------------------------------
    def _create_rows(self, label: str, rows: list[dict]) -> None:
        """Flat rows through Cypher (stored properties are scalars and scalar lists)."""
        if not rows:
            return
        if len(rows) > 1 and len(json.dumps(rows)) > MAX_BODY:
            mid = len(rows) // 2
            self._create_rows(label, rows[:mid])
            self._create_rows(label, rows[mid:])
            return
        self.cypher(f"UNWIND $rows AS r CREATE (n:{_ident(label)}) SET n = r", {"rows": rows})

    def _add_nodes(self, label: str, docs: list[dict]) -> None:
        """Documents with nested objects through the native add_n (Cypher cannot store maps)."""
        if not docs:
            return
        entries = [(f"n{i}", {"count": {"input": {"add_n": {"label": label, "properties": [[k, {"value": value(v)}] for k, v in d.items()]}}}}) for i, d in enumerate(docs)]
        body = json.dumps(entries)
        if len(docs) > 1 and len(body) > MAX_BODY:
            mid = len(docs) // 2
            self._add_nodes(label, docs[:mid])
            self._add_nodes(label, docs[mid:])
            return
        self.query("write", entries, [])

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # No exact mode and no search-breadth parameter in the query API: one
        # HNSW series at the engine defaults (search beam max(k, 100)).
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True, support=Support.NOT_SUPPORTED),
            VectorSeries("hnsw (engine defaults, not settable)", "hnsw", {}, [{}]),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.index != "hnsw":
            raise NotSupported(f"{spec.index} index (HNSW is the only vector index; no exact mode)")
        if spec.metric not in ("cosine", "l2"):
            raise NotSupported(spec.metric)

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        self._create_rows(spec.name, [{"doc_id": it.doc_id, **it.payload, "embedding": [float(x) for x in it.vector]} for it in items])

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # Indexes are created after the load; creation backfills existing
        # nodes and the suite waits for the operation to succeed (activate).
        if spec.index != "hnsw":
            raise NotSupported(f"{spec.index} index")
        metric = {"cosine": "cosine", "l2": "euclidean"}[spec.metric]
        self._create_index({"node_vector": {"label": spec.name, "property": "embedding", "dimension": spec.dims, "metric": metric}})
        for field in spec.indexed_payload_fields:
            kind = "node_range" if spec.payload_fields.get(field) == "float" else "node_equality"
            self._create_index({kind: {"label": spec.name, "property": field}})

    def _vector_hits(self, label: str, query: Sequence[float], k: int, f: Optional[Filter] = None) -> list[dict]:
        qv = {"value": {"f32_array": [float(x) for x in query]}}
        if f is None:
            src = {"vector_search_nodes": {"label": label, "property": "embedding", "query_vector": qv, "k": {"literal": k}}}
        else:
            src = {"vector_search_nodes_within": {"input": nodes_where(label, f), "label": label, "property": "embedding", "query_vector": qv, "k": {"literal": k}}}
        return self.query("read", [("h", {"value_map": {"input": src, "properties": ["doc_id", "$distance"]}})], ["h"])["h"]

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact:
            raise NotSupported("exact vector search (no exact mode in the query API)")
        return [int(h["doc_id"]) for h in self._vector_hits(spec.name, query, k, filter)]

    def filter_query(self, spec, filter, limit) -> list[int]:
        # With an equality index on a filtered field, a native source predicate
        # (nodes_where, "eligible for index push-down", Filtering guide) is
        # faster; on ranges or without indexes Cypher is (probes/helixdb-filter-only.py).
        if any(op == "eq" and fld in spec.indexed_payload_fields and spec.payload_fields.get(fld) != "float" for op, fld in _conditions(filter)):
            rows = self.query("read", [("r", {"values": {"input": nodes_where(spec.name, filter), "properties": ["doc_id"]}})], ["r"])["r"]
            return [int(r["doc_id"]) for r in rows][:limit]
        cond, params = cypher_filter(filter)
        rows = self.cypher(f"MATCH (n:{_ident(spec.name)}) WHERE {cond} RETURN n.doc_id LIMIT {int(limit)}", params)
        return [int(r[0]) for r in rows]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer != "default":
            raise NotSupported(f"{spec.analyzer} analyzer (the query API creates text indexes with the standard analyzer)")

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        rows = []
        for d in docs:
            # A text index covers one property: title and body go into one field.
            row: dict[str, Any] = {"doc_id": d.doc_id, "title": d.title, "body": d.body, "text": f"{d.title}\n{d.body}", **d.payload}
            if spec.dims and d.vector is not None:
                row["embedding"] = [float(x) for x in d.vector]
            rows.append(row)
        self._create_rows(spec.name, rows)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._create_index({"node_text": {"label": spec.name, "property": "text"}})
        if spec.dims:
            self._create_index({"node_vector": {"label": spec.name, "property": "embedding", "dimension": spec.dims, "metric": "cosine"}})

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        src = {"text_search_nodes": {"label": spec.name, "property": "text", "query_text": {"value": {"string": query}}, "k": {"literal": k}}}
        hits = self.query("read", [("h", {"value_map": {"input": src, "properties": ["doc_id", "$score"]}})], ["h"])["h"]
        return [(int(h["doc_id"]), float(h["$score"])) for h in hits]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        return [(int(h["doc_id"]), -float(h["$distance"])) for h in self._vector_hits(spec.name, vector, k)]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    # hybrid_search: no built-in fusion; the harness fuses client-side.

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        assert self.http is not None
        r = self.http.post("/v2/cypher", content=json.dumps({"query": f"MATCH (n) WHERE NOT n:{INDEX_REGISTRY} RETURN DISTINCT labels(n)[0]"}))
        raw = r.text
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for (label,) in r.json()["rows"]:
            rr = self.http.post("/v2/cypher", content=json.dumps({"query": f"MATCH (n:{_ident(label)}) WITH n LIMIT {SCHEMA_SAMPLE} RETURN properties(n)"}))
            trips += 1
            raw += rr.text
            fields: dict[str, set[str]] = {}
            for (props,) in rr.json()["rows"]:
                for k, v in props.items():
                    fields.setdefault(k, set()).add(_json_type(v))
            labels[label] = fields
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first series (schema area, series 2-6) ------------------------------
    # HelixDB 3.x (image v0.0.19) has no HelixQL schema, compile or deploy
    # step: nodes carry any scalar properties ("Stored properties support
    # scalars and homogeneous scalar lists", Cypher guide) and there is no
    # type or existence declaration (Cypher schema commands are rejected as
    # `schema_ddl`; indexes are created through the native index API only).
    # The one documented constraint is the unique equality index: "a write
    # that would duplicate a value the index already holds fails with
    # unique_constraint_violation" (409, Secondary indexes guide). The key gets
    # a range index (it serves equality reads and the ordered batches below).
    # Changes are Cypher SET in key-ordered batches, since every Cypher
    # statement must finish within the fixed 30 s deadline (emulated: the
    # harness drives the batches). create_index backfills existing nodes in a
    # durable background build, polled with get_index_operation.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        for rule in enforce:
            if rule in ("type", "required"):
                raise NotSupported(
                    f"enforcing {rule}: properties are schemaless and there is no type or existence declaration "
                    "(docs.helix-db.com/database/helix-db/query-guides/cypher#what-is-not-supported: schema commands)"
                )
        self._relations = list(schema.relations)
        for e in schema.entities:
            self._keys[e.name] = e.key
            self._create_index({"node_range": {"label": _ident(e.name), "property": _ident(e.key)}})
            if "unique" in enforce:
                for f in e.fields:
                    if f.unique and f.name != e.key:
                        self._create_index({"node_equality": {"label": e.name, "property": _ident(f.name), "unique": True}})
            for f in e.indexes:
                kind = "node_range" if next(x.type for x in e.fields if x.name == f) == "float" else "node_equality"
                self._create_index({kind: {"label": e.name, "property": _ident(f)}})

    def _cypher_chunks(self, query: str, items: Sequence[Any], batch: int = 5000, smallest: int = 50) -> None:
        """Run `query` with $rows bound to successive chunks of items; a chunk
        that hits the fixed 30 s Cypher deadline is halved and sent again."""
        items, i = list(items), 0
        while i < len(items):
            chunk = items[i:i + batch]
            try:
                self.cypher(query, {"rows": chunk})
            except HelixError as e:
                if "deadline" not in str(e) or batch <= smallest:
                    raise
                batch //= 2
                continue
            i += len(chunk)

    def _link(self, entity: str, rows: Sequence[dict]) -> None:
        """One relationship per row and relation of this entity, from the new
        node to its target (both looked up by key through the key index)."""
        key = self._keys.get(entity, "id")
        for r in self._relations:
            if r.source != entity:
                continue
            tkey = self._keys.get(r.target, "id")
            pairs = [{"s": row[key], "t": row[r.field]} for row in rows if row.get(r.field) is not None]
            # Chunks halve on the 30 s deadline (10,000 commerce records in
            # 5,000-pair statements hit it at dev scale).
            self._cypher_chunks(
                f"UNWIND $rows AS r MATCH (a:{_ident(entity)} {{{_ident(key)}: r.s}}) MATCH (b:{_ident(r.target)} {{{_ident(tkey)}: r.t}}) "
                f"CREATE (a)-[:{_ident(r.name)}]->(b)",
                pairs,
            )

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        try:
            self._create_rows(entity, [dict(row)])
        except HelixError as e:
            # 409 {"error": "unique_constraint_violation", ...}; nothing committed.
            if "unique_constraint_violation" in str(e):
                raise Rejected(str(e)) from e
            raise
        self._link(entity, [row])

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        n = self.insert_rows(entity, rows, batch_size)
        self._link(entity, rows)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        rows = self.cypher(f"MATCH (n:{_ident(entity)} {{{_ident(self._keys.get(entity, 'id'))}: $k}}) RETURN properties(n) LIMIT 1", {"k": key})
        return dict(rows[0][0]) if rows else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        # One lookup per key through the key index (an IN list scans the
        # label); chunks halve on the 30 s Cypher deadline.
        k = _ident(self._keys.get(entity, "id"))
        self._cypher_chunks(f"UNWIND $rows AS k MATCH (n:{_ident(entity)} {{{k}: k}}) DETACH DELETE n", list(keys), batch=1_000)

    def describe_clean(self) -> SchemaFacts:
        """No introspection endpoint or declared schema on a local server
        (listing indexes is a Helix Cloud tool only), so the description is
        read with Cypher: the labels, then per label the properties of up to
        SCHEMA_SAMPLE nodes (types read from the JSON values in the harness)
        and the relationship types and target labels of up to SCHEMA_SAMPLE
        outgoing relationships. No key, required, unique or index fact can be
        read back."""
        rows = self.cypher(f"MATCH (n) WHERE NOT n:{INDEX_REGISTRY} RETURN DISTINCT labels(n)[0]")
        raw, trips = [json.dumps(rows)], 1
        facts: set[tuple] = set()
        for (label,) in rows:
            facts.add(("entity", label))
            props = self.cypher(f"MATCH (n:{_ident(label)}) WITH n LIMIT {SCHEMA_SAMPLE} RETURN properties(n)")
            rels = self.cypher(f"MATCH (a:{_ident(label)})-[r]->(b) WITH r, b LIMIT {SCHEMA_SAMPLE} RETURN DISTINCT type(r), labels(b)[0]")
            trips += 2
            raw += [json.dumps(props), json.dumps(rels)]
            for (p,) in props:
                for k, v in p.items():
                    facts.add(("field", label, k))
                    t = _suite_type(v)
                    if t:
                        facts.add(("type", label, k, t))
            facts |= {("relation", label, target) for _, target in rels}
        text = "\n".join(raw)
        return SchemaFacts(facts=facts, raw_bytes=len(text.encode()), round_trips=trips, raw_sample=text)

    def _batched_set(self, entity: str, set_clause: str, params: Optional[dict] = None) -> None:
        """Apply `SET <set_clause>` to every node of the label, CHANGE_BATCH
        nodes per statement in key order (the key's range index reads them in
        order). The batch is halved whenever a statement hits the 30 s
        deadline or keeps losing a retryable transaction conflict to a
        concurrent writer (the schema area's probe inserts on the same label):
        a smaller statement holds its write set for less time. At the smallest
        batch a conflict is resent until the change deadline."""
        label, key = _ident(entity), _ident(self._keys.get(entity, "id"))
        # The suite's keys are integers; a numeric lower bound keeps the ordered
        # read on the range index ("The range bound is required", Cypher guide).
        lo, batch = -(2**62), CHANGE_BATCH
        while True:
            self.check_deadline(f"change of {entity}")
            q = f"MATCH (n:{label}) WHERE n.{key} > $lo WITH n ORDER BY n.{key} LIMIT {batch} SET {set_clause} RETURN count(n), max(n.{key})"
            smallest = batch <= MIN_CHANGE_BATCH
            try:
                rows = self.cypher(q, {**(params or {}), "lo": lo}, max_conflict_resends=None if smallest else CONFLICT_RESENDS)
            except HelixError as e:
                if smallest or not ("deadline" in str(e) or "HTTP 409" in str(e)):
                    raise
                batch //= 2
                continue
            if not rows or not rows[0][0]:
                return
            lo = rows[0][1]

    def _move_indexes(self, entity: str, old: str, new: str) -> None:
        """Indexes this suite created on (entity, old) are created again on new and dropped."""
        for (spec,) in self.cypher(f"MATCH (r:{INDEX_REGISTRY}) RETURN r.spec"):
            s = json.loads(spec)
            kind, body = next(iter(s.items()))
            if body.get("label") == entity and body.get("property") == old:
                self._create_index({kind: {**body, "property": new}})
                self.query("write", [("drop", {"drop_index": {"spec": s}})], ["drop"])
                self.cypher(f"MATCH (r:{INDEX_REGISTRY} {{spec: $spec}}) DELETE r", {"spec": spec})

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        fn = {"str": "toString", "int": "toInteger", "float": "toFloat", "bool": "toBoolean"}[new_type]
        f = _ident(field)
        self._batched_set(entity, f"n.{f} = {fn}(n.{f})")
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # "A null property assignment removes that property"; SET items run in order.
        self._batched_set(entity, f"n.{_ident(new)} = n.{_ident(old)}, n.{_ident(old)} = null")
        self._move_indexes(entity, old, new)
        return Support.EMULATED

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        f = _ident(field.name)
        self._batched_set(entity, f"n.{f} = coalesce(n.{f}, $d)", {"d": field.default})
        return Support.EMULATED

    def create_index(self, entity: str, field: str) -> None:
        # Submitted without waiting: the receipt's operation_id is polled by index_usable.
        spec = {"node_equality": {"label": _ident(entity), "property": _ident(field)}}
        resp = self.query("write", [("idx", {"create_index": {"spec": spec, "if_not_exists": True}})], ["idx"])
        self.cypher(f"CREATE (r:{INDEX_REGISTRY} {{spec: $spec}})", {"spec": json.dumps(spec)})
        self._pending_index[(entity, field)] = resp["idx"].get("operation_id")

    def index_usable(self, entity: str, field: str) -> bool:
        # "A build is not listed as an active index until it succeeds": status
        # succeeded (queued, running, blocked, succeeded, aborted).
        op = self._pending_index.get((entity, field))
        if not op:
            return True  # already_active: the receipt carries no operation_id
        st = self.query("read", [("op", {"get_index_operation": {"operation_id": op}})], ["op"])["op"]
        if st.get("status") in ("failed", "blocked", "aborted"):
            raise HelixError(f"index operation {op}: {st}")
        return st.get("status") == "succeeded"

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(docs, batch_size):
            self._add_nodes(label, [dict(d) for d in chunk])
            n += len(chunk)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda v: v.lower() == "true"}
        n = 0
        with open(path, newline="", encoding="utf-8") as fh:
            for chunk in batched(csv.DictReader(fh), 5000):
                self._create_rows(table, [{k: conv.get(columns.get(k, "str"), str)(v) for k, v in row.items()} for row in chunk])
                n += len(chunk)
        return n

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(rows, batch_size):
            self._create_rows(table, [dict(r) for r in chunk])
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        rows = self.cypher(f"MATCH (n:{_ident(table)}) RETURN count(n)")
        return int(rows[0][0]) if rows else 0

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        # Counting shapes go to the native terminals (Projections guide:
        # count, groupCount), which count inside the transaction; other
        # aggregates were slower there than Cypher (probes/helixdb-aggregations.py).
        fns = [fn for fn, _ in q.aggs.values()]
        src = nodes_where(q.table, q.filter)
        if not q.group_by and all(fn == "count_distinct" or (fn == "count" and fld is None) for fn, fld in q.aggs.values()):
            entries = [(f"a{i}", {"group_count": {"input": src, "property": fld}} if fn == "count_distinct" else {"count": {"input": src}})
                       for i, (fn, fld) in enumerate(q.aggs.values())]
            res = self.query("read", entries, [e for e, _ in entries])
            return [{name: len(res[f"a{i}"]) if fn == "count_distinct" else _count(res[f"a{i}"]) for i, (name, (fn, _)) in enumerate(q.aggs.items())}]
        if len(q.group_by) == 1 and fns and all(fn == "count" and fld is None for fn, fld in q.aggs.values()):
            key = q.group_by[0]
            rows = self.query("read", [("g", {"group_count": {"input": src, "property": key}})], ["g"])["g"]
            return [{key: r[key], **{name: int(r["count"]) for name in q.aggs}} for r in rows]
        if repr(q) in self._native_aggs:
            return self._native_aggregate(q)
        try:
            return self._cypher_aggregate(q)
        except HelixError as e:
            # Cypher and SQL have a fixed 30 s execution deadline locally;
            # /v2/query has none (HTTP API guide). A shape that hits the
            # deadline is answered with the native aggregate terminals from
            # then on, so warm-up absorbs the one failed attempt.
            if "query_deadline_exceeded" not in str(e):
                raise
            self._native_aggs.add(repr(q))
            return self._native_aggregate(q)

    def _cypher_aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        cond, params = cypher_filter(q.filter)
        ret = [f"n.{_ident(g)} AS {_ident(g)}" for g in q.group_by]
        fns = {"sum": "sum", "avg": "avg", "min": "min", "max": "max"}
        for name, (fn, fld) in q.aggs.items():
            if fn == "count":
                ret.append(f"count(*) AS {_ident(name)}" if fld is None else f"count(n.{_ident(fld)}) AS {_ident(name)}")
            elif fn == "count_distinct":
                ret.append(f"count(DISTINCT n.{_ident(fld)}) AS {_ident(name)}")
            elif fn in fns:
                ret.append(f"{fns[fn]}(n.{_ident(fld)}) AS {_ident(name)}")
            else:
                raise NotSupported(fn)
        resp = self._post("/v2/cypher", {"query": f"MATCH (n:{_ident(q.table)}) WHERE {cond} RETURN {', '.join(ret)}", "parameters": params})
        return [dict(zip(resp["columns"], row)) for row in resp["rows"]]

    def _native_aggregate(self, q: AggQuery, chunk: int = 8) -> list[dict[str, Any]]:
        """One aggregate terminal per output cell (Projections guide: count,
        sum, min, max, mean, groupCount; `aggregate_by` aggregates one stream,
        there is no multi-key or multi-function group-by terminal). Groups and
        their counts come from group_count; every other cell is an
        aggregate_by over the group's stream. probes/helixdb-aggregations.py
        found this route slower than Cypher where Cypher finishes."""

        def both(*fs: Optional[Filter]) -> Optional[Filter]:
            parts = [f for f in fs if f is not None]
            return None if not parts else parts[0] if len(parts) == 1 else ("and", *parts)

        def cell(f: Optional[Filter], fn: str, fld: Optional[str]) -> dict:
            src = nodes_where(q.table, f)
            if fn == "count" and fld is None:
                return {"count": {"input": src}}
            if fn == "count_distinct":
                return {"group_count": {"input": src, "property": fld}}
            return {"aggregate_by": {"input": src, "function": {"avg": "mean"}.get(fn, fn), "property": fld}}

        def scalar(v: Any) -> Any:
            # aggregate_by returns [{"<prop>_<Fn>": x}]
            while isinstance(v, list):
                if not v:
                    return None
                v = v[0]
            return next(iter(v.values()), None) if isinstance(v, dict) else v

        def read(entries: list[tuple[str, dict]]) -> dict[str, Any]:
            out: dict[str, Any] = {}
            for part in batched(entries, chunk):
                out.update(self.query("read", part, [n for n, _ in part]))
            return out

        def group_counts(f: Optional[Filter], key: str) -> list[tuple[Any, int]]:
            rows = self.query("read", [("g", {"group_count": {"input": nodes_where(q.table, f), "property": key}})], ["g"])["g"]
            return [(r[key], int(r["count"])) for r in rows]

        def value(fn: str, res: Any) -> Any:
            return len(res) if fn == "count_distinct" else _count(res) if fn == "count" else scalar(res)

        if not q.group_by:
            res = read([(name, cell(q.filter, fn, fld)) for name, (fn, fld) in q.aggs.items()])
            return [{name: value(fn, res[name]) for name, (fn, _) in q.aggs.items()}]
        if len(q.group_by) > 2:
            raise NotSupported("more than two group keys")
        groups: list[tuple[dict[str, Any], int]] = []
        k0 = q.group_by[0]
        for v0, n0 in group_counts(q.filter, k0):
            if len(q.group_by) == 1:
                groups.append(({k0: v0}, n0))
                continue
            k1 = q.group_by[1]
            for v1, n1 in group_counts(both(q.filter, ("eq", k0, v0)), k1):
                groups.append(({k0: v0, k1: v1}, n1))
        entries = []
        for gi, (keys, _) in enumerate(groups):
            gf = both(q.filter, *[("eq", k, v) for k, v in keys.items()])
            entries += [(f"g{gi}_{name}", cell(gf, fn, fld)) for name, (fn, fld) in q.aggs.items() if not (fn == "count" and fld is None)]
        res = read(entries) if entries else {}
        out = []
        for gi, (keys, n) in enumerate(groups):
            row = dict(keys)
            for name, (fn, fld) in q.aggs.items():
                row[name] = n if fn == "count" and fld is None else value(fn, res[f"g{gi}_{name}"])
            out.append(row)
        return out

    # graph --------------------------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        label, et = _ident(spec.node_label), _ident(spec.edge_type)
        # Nodes through Cypher, returning HelixDB's own ids; edges through the
        # native add_e on those ids (one directed edge per undirected pair,
        # walked with both()).
        internal: dict[int, int] = {}
        for chunk in batched(nodes, 2000):
            rows = self.cypher(f"UNWIND $rows AS r CREATE (n:{label}) SET n = r RETURN r.node_id, id(n)", {"rows": [dict(n) for n in chunk]})
            internal.update({int(s): int(i) for s, i in rows})
        # Equality index on the suite id, so traversal starts are index lookups.
        self._create_index({"node_equality": {"label": label, "property": "node_id"}})
        for chunk in batched(edges, 2000):
            entries = [
                (f"e{i}", {"count": {"input": {"add_e": {"input": {"nodes": {"reference": {"ids": [internal[x]]}}}, "label": et, "to": {"ids": [internal[y]]}, "properties": []}}}})
                for i, (x, y) in enumerate(chunk)
            ]
            self.query("write", entries, [])

    def _start(self, spec: GraphSpec, node_id: int) -> dict:
        return nodes_where(spec.node_label, ("eq", "node_id", node_id))

    def _reach(self, spec: GraphSpec, node_id: int, hops: int, f: Optional[Filter] = None) -> set[int]:
        step = {"both" if not spec.directed else "out": {"input": "context", "label": spec.edge_type}}
        rep = {"repeat": {"input": self._start(spec, node_id), "config": {"traversal": {"root": step}, "times": int(hops), "emit": "after", "max_depth": int(hops)}}}
        stream: dict = {"dedup": {"input": rep}}
        p = native_predicate(f)
        if p is not None:
            stream = {"where": {"input": stream, "predicate": p}}
        rows = self.query("read", [("r", {"values": {"input": stream, "properties": ["node_id"]}})], ["r"])["r"]
        return {int(r["node_id"]) for r in rows} - {node_id}

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        return self._reach(spec, node_id, hops)

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        # The filter applies to the end nodes, as the oracle defines it.
        return self._reach(spec, node_id, hops, filter)

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        sp = {"shortest_path": {"source": {"var": "a"}, "target": {"var": "b"}, "label": spec.edge_type, "direction": "both" if not spec.directed else "out", "max_depth": int(max_hops)}}
        path = self.query("read", [("a", self._start(spec, a)), ("b", self._start(spec, b)), ("p", sp)], ["p"])["p"]
        return len(path) - 1 if path else None
