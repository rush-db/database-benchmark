"""SurrealDB 4.x over HTTP: queries on the RPC endpoint (POST /rpc, method
"query"), bulk loads on POST /import.

The client signs in once (POST /signin) and sends the returned token as a
Bearer header, as the SDKs keep one authenticated session: HTTP Basic
credentials on every request cost a password verification each. Queries are SurrealQL with their variables in
CBOR, the encoding the SDKs exchange with the server, so values are never
spliced into query text. Multi-row INSERT batches go to POST /import, the endpoint the
HTTP protocol page names for bulk data loading (streamed, 4 GiB per request,
against 4 MiB for /rpc); it takes SurrealQL text only, so each batch is
written as a JSON literal, which SurrealQL parses as the same values. Storage
is SurrealKV with the default sync mode ("every"). Routes and settings are
described in systems/surrealdb/TUNING.md.
"""

from __future__ import annotations

import csv
import json
import re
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

# type::of() names -> the suite's canonical type names
TYPE_MAP = {"int": "number", "float": "number", "decimal": "number", "number": "number", "string": "string", "bool": "boolean", "object": "object", "array": "array", "null": "null", "none": "null", "datetime": "string", "record": "string", "uuid": "string"}

# Analyzers: SurrealDB has no built-in analyzer, a FULLTEXT index names one.
ANALYZERS = {
    "default": "DEFINE ANALYZER IF NOT EXISTS rb_default TOKENIZERS class FILTERS lowercase",
    "english": "DEFINE ANALYZER IF NOT EXISTS rb_english TOKENIZERS class FILTERS lowercase, snowball(english)",
}
DIST = {"cosine": "COSINE", "l2": "EUCLIDEAN"}
SCHEMA_SAMPLE = 1000


# The suite's field types as SurrealQL types, and back.
SURQL_TYPES = {"int": "int", "float": "float", "str": "string", "bool": "bool"}
SUITE_TYPES = {v: k for k, v in SURQL_TYPES.items()}
# Errors a SCHEMAFULL table or a UNIQUE index raises for a violating write
# (DEFINE FIELD docs: "Couldn't coerce value for field `x` of `t:1`: Expected
# `number` but found ..."; DEFINE INDEX docs: "Database index `i` already
# contains ...").
REJECTED = re.compile(r"Couldn't coerce value for field|already contains|Expected `[^`]+` but found")
# Clauses that may follow TYPE in a DEFINE FIELD statement as INFO renders it.
_FIELD_CLAUSES = r"(?:\s+(?:DEFAULT|READONLY|VALUE|ASSERT|PERMISSIONS|COMMENT|REFERENCE|COMPUTED|FLEXIBLE|SQL)\b|;|$)"


class SurrealError(RuntimeError):
    pass


def _q(name: str) -> str:
    """A table or field name as an escaped identifier (`Order` is a keyword)."""
    return f"`{_ident(name)}`"


def _unq(name: str) -> str:
    return name.strip().strip("`").strip("⟨⟩")


def parse_field(defn: str) -> tuple[Optional[str], bool]:
    """DEFINE FIELD text (INFO FOR TABLE) -> (suite type or None, required).
    A type that does not accept NONE makes the field mandatory: option<T> or a
    union with none is optional."""
    m = re.search(r"\bTYPE\s+(.+?)" + _FIELD_CLAUSES, defn)
    if not m:
        return None, False
    t = m.group(1).strip()
    optional = False
    om = re.fullmatch(r"option\s*<\s*(.+)\s*>", t)
    if om:
        t, optional = om.group(1).strip(), True
    parts = [x.strip() for x in t.split("|")]
    if "none" in parts:
        optional = True
        parts = [x for x in parts if x != "none"]
    return (SUITE_TYPES.get(parts[0]) if len(parts) == 1 else None), not optional


def parse_index(defn: str) -> tuple[list[str], bool]:
    """DEFINE INDEX text -> (indexed fields, unique)."""
    m = re.search(r"\b(?:FIELDS|COLUMNS)\s+(.+?)(?:\s+(?:UNIQUE|COUNT|FULLTEXT|SEARCH|HNSW|MTREE|DISKANN|COMMENT|CONCURRENTLY)\b|;|$)", defn)
    fields = [_unq(f) for f in m.group(1).split(",")] if m else []
    return fields, bool(re.search(r"\bUNIQUE\b", defn))


def parse_relation(defn: str) -> Optional[tuple[list[str], list[str]]]:
    """DEFINE TABLE text of a relation table -> (in tables, out tables)."""
    if not re.search(r"\bTYPE\s+RELATION\b", defn):
        return None
    src = re.search(r"\b(?:IN|FROM)\s+(.+?)(?=\s+(?:OUT|TO|ENFORCED|LIGHTWEIGHT|SCHEMAFULL|SCHEMALESS|PERMISSIONS|COMMENT|CHANGEFEED|AS|DROP)\b|;|$)", defn)
    dst = re.search(r"\b(?:OUT|TO)\s+(.+?)(?=\s+(?:ENFORCED|LIGHTWEIGHT|SCHEMAFULL|SCHEMALESS|PERMISSIONS|COMMENT|CHANGEFEED|AS|DROP)\b|;|$)", defn)
    split = lambda m: [_unq(x) for x in m.group(1).split("|")] if m else []  # noqa: E731
    return split(src), split(dst)


def _ident(name: str) -> str:
    if not name.replace("_", "").isalnum():
        raise ValueError(f"unsafe identifier {name!r}")
    return name


def surql_filter(f: Optional[Filter], params: Optional[dict[str, Any]] = None) -> tuple[str, dict[str, Any]]:
    """Portable filter -> a SurrealQL condition with numbered $f<n> variables."""
    params = {} if params is None else params
    if f is None:
        return "true", params

    def bind(v: Any) -> str:
        name = f"f{len(params)}"
        params[name] = v
        return f"${name}"

    op = f[0]
    if op == "and":
        parts = [surql_filter(sub, params)[0] for sub in f[1:]]
        return "(" + " AND ".join(parts) + ")", params
    field = _ident(f[1])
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


def _cbor_tag(tag: Any, immutable: bool = False) -> Any:
    """SurrealDB's CBOR tags (CBOR protocol docs) as the JSON protocol renders
    them: NONE as null, a record id as "table:id", other typed values as text."""
    if tag.tag == 6:  # NONE
        return None
    if tag.tag == 8:  # record id: [table, id]
        table, key = tag.value
        return f"{table}:{key}"
    if tag.tag in (7, 9, 10, 37):  # table name, decimal and UUID as strings
        return str(tag.value)
    return tag.value


class SurrealDBAdapter(Adapter):
    name = "surrealdb"
    durability = "A"  # SurrealKV, sync mode `every` (default): synced before each commit is acknowledged
    filter_strategy = "in-index filter (WHERE pushed into the HNSW KnnScan, checked during graph traversal); exact: filtered table scan, then top-k"
    text_scoring = "BM25"
    text_analyzers = ("default", "english")  # class + lowercase; + snowball(english)
    schema_method = f"INFO FOR DB + per table a {SCHEMA_SAMPLE}-record sample scanned with object::entries and type::of (schemaless tables declare no fields)"
    json_modelling = "one document per customer, orders and items embedded as arrays of objects"
    csv_route = "client-side: CSV parsed in the harness and sent as INSERT batches to POST /import (it reads SurrealQL, not CSV)"
    add_field_note = "schemaless: a new field is written directly"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.EMULATED,  # INFO FOR has no fields for schemaless tables; sampled scan
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.BUILTIN,  # array::distinct over the field
        "graph": Support.BUILTIN,  # record links via RELATE (INSERT RELATION)
        "traversal": Support.BUILTIN,  # recursive paths .{1..n+collect}
        "traversal.shortest_path": Support.BUILTIN,  # .{..n+shortest=record}
        # schema-first series (2-6): SCHEMAFULL tables, typed fields, UNIQUE indexes
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,  # a type that does not accept NONE
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,  # INFO FOR DB + INFO FOR TABLE
        "schema.index": Support.BUILTIN,  # DEFINE INDEX ... CONCURRENTLY
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.http: Optional[httpx.Client] = None
        self.ns = endpoint.get("namespace", "rbench")
        self.dbname = endpoint.get("database", "rbench")
        self._rpc_id = 0
        self._signed_in = 0.0
        self.retries = 0  # retried write conflicts (reported in TUNING.md)
        self._sweep: list[int] = []
        self._hints: dict[tuple[str, str], str] = {}
        self._relations: list = []  # RelationDefs of the declared schema, written as edges by insert_records

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        self.http = httpx.Client(
            base_url=self.endpoint.get("url", "http://127.0.0.1:18001"),
            headers={"Surreal-NS": self.ns, "Surreal-DB": self.dbname, "Accept": "application/json"},
            timeout=httpx.Timeout(settle_s()),
            limits=httpx.Limits(max_keepalive_connections=4),
        )
        self._signin()
        self._raw(f"DEFINE NAMESPACE IF NOT EXISTS {self.ns}; USE NS {self.ns}; DEFINE DATABASE IF NOT EXISTS {self.dbname};")

    def close(self) -> None:
        if self.http:
            self.http.close()

    def _signin(self) -> None:
        # Root sign-in; the token is valid for an hour, renewed after 50
        # minutes (outside any timed request's own work) or on a 401.
        assert self.http is not None
        self._signed_in = time.monotonic()
        r = self.http.post("/signin", json={"user": self.endpoint.get("user", "root"), "pass": self.endpoint.get("password", "rbench-root-password")})
        if r.status_code != 200:
            raise SurrealError(f"signin HTTP {r.status_code}: {r.text[:500]}")
        self.http.headers["Authorization"] = f"Bearer {r.json()['token']}"

    def _post(self, path: str, body: bytes | str, content_type: str) -> httpx.Response:
        assert self.http is not None
        if time.monotonic() - self._signed_in > 3000:
            self._signin()
        # Answers come back in the encoding the request used.
        headers = {"Content-Type": content_type, "Accept": content_type if content_type == "application/cbor" else "application/json"}
        r = self.http.post(path, content=body, headers=headers)
        if r.status_code == 401:  # token expired: sign in again, once
            self._signin()
            r = self.http.post(path, content=body, headers=headers)
        return r

    def _raw(self, sql: str, vars: Optional[dict] = None) -> tuple[list[dict], int]:
        """One RPC `query` in CBOR, the encoding SurrealDB's SDKs exchange with
        the server (HTTP protocol and RPC protocol docs; CHARTER §12). Returns
        the results and the response size in bytes."""
        import cbor2

        self._rpc_id += 1
        body = cbor2.dumps({"id": self._rpc_id, "method": "query", "params": [sql, vars or {}]})
        r = self._post("/rpc", body, "application/cbor")
        if r.status_code != 200:
            raise SurrealError(f"HTTP {r.status_code}: {r.content[:500]!r}")
        data = cbor2.loads(r.content, tag_hook=_cbor_tag)
        if "error" in data:
            raise SurrealError(str(data["error"])[:1000])
        results = data["result"]
        for res in results:
            if res.get("status") != "OK":
                raise SurrealError(f"{res.get('result')} in: {sql[:300]}")
        return results, len(r.content)

    def q(self, sql: str, vars: Optional[dict] = None) -> list[Any]:
        """Run statements; return the result of the last one. A transaction
        the server reports as retryable (a write conflict between concurrent
        writers, rolled back as a whole) is retried, as the error asks."""
        for attempt in range(50):
            try:
                results, _ = self._raw(sql, vars)
                return results[-1]["result"] if results else None
            except SurrealError as e:
                if "can be retried" not in str(e) or attempt == 49:
                    raise
                self.retries += 1
                time.sleep(min(0.2, 0.002 * 2**attempt))
        raise AssertionError("unreachable")

    noop_route = "RETURN 1 (HTTP /rpc query in CBOR, bearer session)"

    def noop(self) -> None:
        self.q("RETURN 1;")

    def server_version(self) -> str:
        assert self.http is not None
        return self.http.get("/version").text.strip()

    def reset(self) -> None:
        self._raw(f"REMOVE DATABASE IF EXISTS {self.dbname}; DEFINE DATABASE {self.dbname};")
        self._hints.clear()
        self._relations = []

    # batched inserts ------------------------------------------------------------
    def _import(self, statement: str) -> None:
        """One statement through POST /import. `OPTION IMPORT` is required by
        the endpoint (it skips events, live queries, field processing and
        result output; indexes are maintained). One statement is one
        transaction, so a retryable write conflict is retried as in `q`."""
        body = ("OPTION IMPORT;\n" + statement).encode()
        for attempt in range(50):
            r = self._post("/import", body, "text/plain")
            if r.status_code == 200:
                return
            if "can be retried" not in r.text or attempt == 49:
                raise SurrealError(f"import HTTP {r.status_code}: {r.text[:500]}")
            self.retries += 1
            time.sleep(min(0.2, 0.002 * 2**attempt))

    def _insert(self, table: str, rows: list[dict]) -> None:
        # json.dumps output is a valid SurrealQL literal with the same values
        # (strings stay strings; escapes, unicode and exponents round-trip).
        if rows:
            self._import(f"INSERT INTO {_ident(table)} {json.dumps(rows, ensure_ascii=False)} RETURN NONE;")

    def _wait_index(self, table: str, index: str, timeout: float | None = None) -> None:
        timeout = timeout or settle_s()
        # Ready = built (`status` ready, no `pending` writes from a CONCURRENTLY
        # build) and compacted: from 4.0, HNSW, full-text and count indexes
        # report `compacting`/`queued` until queued writes are merged, and
        # searches read unmerged writes one by one until then (INFO docs).
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            info = self.q(f"INFO FOR INDEX {_ident(index)} ON {_ident(table)};") or {}
            b = info.get("building", {})
            status = b.get("status")
            if status == "ready" and not b.get("pending") and not b.get("compacting") and not b.get("queued"):
                return
            if status == "error":
                raise SurrealError(f"index {index} failed: {info}")
            time.sleep(0.1)
        raise TimeoutError(f"index {index} on {table} not ready after {timeout}s")

    def _define_index(self, table: str, index: str, body: str) -> None:
        # CONCURRENTLY returns at once; the build state is polled with INFO FOR INDEX.
        self.q(f"DEFINE INDEX {_ident(index)} ON {_ident(table)} {body} CONCURRENTLY;")
        self._wait_index(table, index)

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Exact: brute-force KNN `<|k,COSINE|>` (no index). HNSW at the engine
        # defaults (M 12, EFC 150); the search breadth is the KNN operator's ef.
        self._sweep = list(ef_sweep)
        return [
            VectorSeries("exact (brute force)", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw (defaults M=12 EFC=150)", "hnsw", {"M": 12, "EFC": 150}, [{"ef": ef} for ef in ef_sweep]),
            # Documented reduced-precision and compressed indexes (DEFINE INDEX):
            # HNSW `TYPE F16` stores half-precision vectors; DISKANN `TYPE F32`
            # keeps an 8-bit code of each vector from 4.0 and re-ranks on the full
            # vectors. Both are placed with the quantized series. The DISKANN
            # search breadth is the KNN operator's second argument, as for HNSW
            # (checked at the first smoke run).
            VectorSeries("hnsw TYPE F16 (defaults M=12 EFC=150)", "hnsw", {"M": 12, "EFC": 150, "TYPE": "F16"}, [{"ef": ef} for ef in ef_sweep], quantization="f16"),
            VectorSeries("diskann TYPE F32 (8-bit codes, re-ranked; defaults)", "diskann", {"TYPE": "F32"}, [{"ef": ef} for ef in ef_sweep], quantization="sq8"),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.metric not in DIST:
            raise NotSupported(spec.metric)
        self.q(f"DEFINE TABLE {_ident(spec.name)} SCHEMALESS;")
        for field in spec.indexed_payload_fields:
            self.q(f"DEFINE INDEX {_ident(spec.name + '_' + field)} ON {_ident(spec.name)} FIELDS {_ident(field)};")

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        self._insert(spec.name, [{"id": it.doc_id, **it.payload, "embedding": list(it.vector)} for it in items])

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # The HNSW index is built over the loaded table; payload indexes were
        # declared up front and are awaited too.
        if spec.index == "hnsw":
            p = spec.index_params
            opts = "".join(f" {k} {int(p[k])}" for k in ("EFC", "M") if k in p)
            self._define_index(spec.name, f"{spec.name}_embedding", f"FIELDS embedding HNSW DIMENSION {spec.dims} DIST {DIST[spec.metric]} TYPE {p.get('TYPE', 'F32')}{opts}")
        elif spec.index == "diskann":
            self._define_index(spec.name, f"{spec.name}_embedding", f"FIELDS embedding DISKANN DIMENSION {spec.dims} DIST {DIST[spec.metric]} TYPE {spec.index_params.get('TYPE', 'F32')}")
        elif spec.index not in ("flat", "none"):
            raise NotSupported(f"{spec.index} index")
        for field in spec.indexed_payload_fields:
            self._wait_index(spec.name, f"{spec.name}_{field}")

    def filter_routes(self) -> list[tuple[str, dict[str, Any], str]]:
        # SurrealDB's recommended routing for selective filters ("Why does my
        # vector search return nothing when I add a filter?", surrealdb.com
        # blog, 2026-09): KNN for 2k without the filter, filter the result, and
        # fall back to exact scoring of the index-filtered rows when fewer
        # than k remain. One request (a SurrealQL block). See TUNING.md.
        # The `WITH INDEX` hint (an extra, labelled series; the built-in series
        # leaves the index choice to the planner): the hint names the payload
        # index that builds the KNN pre-filter, the HNSW index still runs the
        # search (4.0.0 release notes). See TUNING.md.
        return [("vendor routing: knn 2k + post-filter, exact fallback ef=512", {"route": "vendor", "ef": 512}, Support.EMULATED.value)] + [
            (f"WITH INDEX hint (most selective field) ef={ef}", {"route": "hint", "ef": ef}, Support.BUILTIN.value) for ef in self._sweep
        ]

    def filter_only_routes(self) -> list[tuple[str, dict[str, Any]]]:
        return [("WITH INDEX hint (most selective field)", {"route": "hint"})]

    def _hint(self, spec, filter) -> str:
        """`WITH INDEX <payload index>` for the filter's most selective field.
        The choice uses a count per field, made once per filter (during
        warm-up) and cached: a client that knows its data, as a hint implies."""
        key = (spec.name, repr(filter))
        if key not in self._hints:
            parts = list(filter[1:]) if filter[0] == "and" else [filter]
            counts = {}
            for part in parts:
                cond, vars = surql_filter(part)
                counts[part[1]] = self.q(f"RETURN count((SELECT VALUE id FROM {_ident(spec.name)} WHERE {cond}));", vars)
            field = min(counts, key=lambda f: counts[f])
            self._hints[key] = f"WITH INDEX {_ident(spec.name + '_' + field)}"
        return self._hints[key]

    def _vendor_routed(self, spec, query, k, filter, ef: int) -> list[int]:
        cond, vars = surql_filter(filter)
        vars["q"] = list(query)
        t = _ident(spec.name)
        fields = ", ".join(_ident(f) for f in spec.payload_fields)
        sql = (
            f"LET $fast = (SELECT record::id(id) AS i, vector::distance::knn() AS d, {fields} FROM {t} "
            f"WHERE embedding <|{2 * int(k)},{max(int(ef), 2 * int(k))}|> $q ORDER BY d)[WHERE {cond}]; "
            f"RETURN IF array::len($fast) >= {int(k)} {{ array::slice($fast, 0, {int(k)}).i }} ELSE {{ "
            f"(SELECT VALUE i FROM (SELECT record::id(id) AS i, 1 - vector::similarity::cosine(embedding, $q) AS d "
            f"FROM {t} WHERE {cond} ORDER BY d LIMIT {int(k)})) }};"
        )
        return [int(i) for i in self.q(sql, vars)]

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if params and params.get("route") == "vendor":
            return self._vendor_routed(spec, query, k, filter, int(params.get("ef", 512)))
        cond, vars = surql_filter(filter)
        vars["q"] = list(query)
        if exact or spec.index != "hnsw":
            knn = f"<|{int(k)},{DIST[spec.metric]}|>"
        else:
            ef = int((params or {}).get("ef", 40))
            knn = f"<|{int(k)},{max(ef, int(k))}|>"
        where = f"embedding {knn} $q" if filter is None else f"{cond} AND embedding {knn} $q"
        hint = f" {self._hint(spec, filter)}" if params and params.get("route") == "hint" and filter is not None else ""
        rows = self.q(f"SELECT record::id(id) AS i, vector::distance::knn() AS d FROM {_ident(spec.name)}{hint} WHERE {where} ORDER BY d LIMIT {int(k)};", vars)
        return [int(r["i"]) for r in rows]

    def filter_query(self, spec, filter, limit, params=None) -> list[int]:
        cond, vars = surql_filter(filter)
        hint = f" {self._hint(spec, filter)}" if params and params.get("route") == "hint" else ""
        return [int(i) for i in self.q(f"SELECT VALUE record::id(id) FROM {_ident(spec.name)}{hint} WHERE {cond} LIMIT {int(limit)};", vars)]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in ANALYZERS:
            raise NotSupported(f"{spec.analyzer} analyzer")
        self.q(ANALYZERS[spec.analyzer] + f"; DEFINE TABLE {_ident(spec.name)} SCHEMALESS;")

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        rows = []
        for d in docs:
            row: dict[str, Any] = {"id": d.doc_id, "title": d.title, "body": d.body, **d.payload}
            if spec.dims and d.vector is not None:
                row["embedding"] = list(d.vector)
            rows.append(row)
        self._insert(spec.name, rows)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        analyzer = f"rb_{spec.analyzer}"
        for field in ("title", "body"):
            self._define_index(spec.name, f"{spec.name}_{field}", f"FIELDS {field} FULLTEXT ANALYZER {analyzer} BM25")
        if spec.dims:
            self._define_index(spec.name, f"{spec.name}_embedding", f"FIELDS embedding HNSW DIMENSION {spec.dims} DIST {DIST[spec.metric]} TYPE F32")

    def _text_select(self, table: str, k: int) -> str:
        # @1,OR@ matches documents holding any query term (the BM25 retrieval
        # every other system here does); the plain @@ operator requires all terms.
        return (
            f"SELECT id, record::id(id) AS i, (search::score(1) + search::score(2)) AS ft_score FROM {_ident(table)} "
            f"WHERE title @1,OR@ $text OR body @2,OR@ $text ORDER BY ft_score DESC LIMIT {int(k)}"
        )

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        rows = self.q(self._text_select(spec.name, k) + ";", {"text": query})
        return [(int(r["i"]), float(r["ft_score"])) for r in rows]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def _vector_select(self, table: str, k: int, ef: Optional[int] = None) -> str:
        ef = max(ef or 40, k)
        return f"SELECT id, record::id(id) AS i, vector::distance::knn() AS distance FROM {_ident(table)} WHERE embedding <|{int(k)},{ef}|> $q ORDER BY distance LIMIT {int(k)}"

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        rows = self.q(self._vector_select(spec.name, k) + ";", {"q": list(vector)})
        # cosine distance -> similarity, so that higher is better for DBSF
        return [(int(r["i"]), 1.0 - float(r["distance"])) for r in rows]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        # search::rrf is RRF with a settable constant. search::linear offers
        # min-max or z-score normalisation, not DBSF's clamped mean +/- 3 sd,
        # so DBSF is fused in the harness instead (TUNING.md).
        if fusion != "rrf":
            raise NotSupported(f"built-in {fusion}")
        prefetch = 4 * k
        sql = (
            f"LET $vs = ({self._vector_select(spec.name, prefetch)}); "
            f"LET $ft = ({self._text_select(spec.name, prefetch)}); "
            f"RETURN search::rrf([$vs, $ft], {int(k)}, {int(rrf_k)});"
        )
        return [int(r["i"]) for r in self.q(sql, {"q": list(vector), "text": query})]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        results, nbytes = self._raw("INFO FOR DB;")
        raw = json.dumps(results[-1]["result"], default=str)
        info = results[-1]["result"]
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for table in sorted(info.get("tables", {})):
            res, n = self._raw(
                f"INFO FOR TABLE {_ident(table)}; "
                f"SELECT k, t, count() AS n FROM (SELECT VALUE object::entries($this) FROM (SELECT * FROM {_ident(table)} LIMIT {SCHEMA_SAMPLE}))"
                ".flatten().map(|$e| { k: $e[0], t: type::of($e[1]) }) GROUP BY k, t;"
            )
            trips += 1
            nbytes += n
            raw += json.dumps(res[-1]["result"], default=str)
            fields: dict[str, set[str]] = {}
            for r in res[-1]["result"]:
                if r["k"] == "id":  # the record id every SurrealDB record has
                    continue
                fields.setdefault(r["k"], set()).add(TYPE_MAP.get(r["t"], r["t"]))
            labels[table] = fields
        return SchemaDescription(labels=labels, raw_bytes=nbytes, round_trips=trips, raw_sample=raw)

    # schema-first (series 2-6) ------------------------------------------------
    # A database created by 4.0 is at compatibility level 4 (DEFINE DATABASE
    # docs): a SCHEMAFULL table that holds records refuses a field change the
    # stored values may not fit unless it says MIGRATE EXISTING ROWS.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        # DEFINE TABLE ... SCHEMAFULL; DEFINE FIELD ... TYPE per field, the
        # record id typed too (`DEFINE FIELD id ON t TYPE int`); a field that
        # is not required is option<T>, so a type without NONE is mandatory;
        # DEFINE INDEX ... UNIQUE. A foreign key becomes a relation table
        # (DEFINE TABLE ... TYPE RELATION IN source OUT target) whose edges
        # insert_records writes, next to the plain reference field. Every rule
        # is enforced by the server, so `enforce` needs nothing extra.
        stmts: list[str] = []
        for e in schema.entities:
            t = _q(e.name)
            stmts.append(f"DEFINE TABLE {t} SCHEMAFULL;")
            for f in e.fields:
                kind = SURQL_TYPES[f.type]
                if not f.required and f.name != e.key:
                    kind = f"option<{kind}>"
                stmts.append(f"DEFINE FIELD {_q(f.name)} ON {t} TYPE {kind};")
                if f.unique and f.name != e.key:
                    stmts.append(f"DEFINE INDEX {_ident(e.name + '_' + f.name)} ON {t} FIELDS {_q(f.name)} UNIQUE;")
            for f in e.indexes:
                stmts.append(f"DEFINE INDEX {_ident(e.name + '_' + f)} ON {t} FIELDS {_q(f)};")
        for r in schema.relations:
            stmts.append(f"DEFINE TABLE {_q(r.name)} TYPE RELATION IN {_q(r.source)} OUT {_q(r.target)};")
        self.q(" ".join(stmts))
        self._relations = list(schema.relations)

    @staticmethod
    def _rid(table: str, key: Any) -> Any:
        import cbor2

        return cbor2.CBORTag(8, [table, key])  # a record id in the CBOR protocol

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        try:
            self.q(f"CREATE {_q(entity)} CONTENT $row RETURN NONE;", {"row": dict(row)})
        except SurrealError as e:
            if REJECTED.search(str(e)):
                raise Rejected(str(e)[:300]) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        # Over /rpc rather than /import: OPTION IMPORT skips field processing,
        # and the load is measured under the declared schema.
        n = 0
        rels = [r for r in self._relations if r.source == entity]
        for chunk in batched(rows, batch_size):
            self.q(f"INSERT INTO {_q(entity)} $rows RETURN NONE;", {"rows": [dict(r) for r in chunk]})
            for r in rels:
                edges = [{"in": self._rid(entity, row["id"]), "out": self._rid(r.target, row[r.field])} for row in chunk if row.get(r.field) is not None]
                if edges:
                    self.q(f"INSERT RELATION INTO {_q(r.name)} $edges RETURN NONE;", {"edges": edges})
            n += len(chunk)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        row = self.q("SELECT * FROM ONLY $rid;", {"rid": self._rid(entity, key)})
        if not row:
            return None
        row = dict(row)
        row["id"] = key
        return row

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self.q("DELETE $rids RETURN NONE;", {"rids": [self._rid(entity, k) for k in chunk]})

    def describe_clean(self) -> SchemaFacts:
        # INFO FOR DB lists every table as its DEFINE TABLE statement (a
        # relation table names its IN and OUT tables); one more request runs
        # INFO FOR TABLE on each, which lists its DEFINE FIELD and DEFINE
        # INDEX statements. Facts are parsed from that text only (the
        # STRUCTURE form is "for internal use and subject to change").
        results, nbytes = self._raw("INFO FOR DB;")
        db = results[-1]["result"] or {}
        raw = [json.dumps(db, default=str)]
        facts: set[tuple] = set()
        tables = []
        for name, defn in sorted((db.get("tables") or {}).items()):
            rel = parse_relation(str(defn))
            if rel is None:
                tables.append(_unq(name))
                continue
            for a in rel[0]:
                for b in rel[1]:
                    facts.add(("relation", a, b))
        trips = 1
        if tables:
            res, n = self._raw(" ".join(f"INFO FOR TABLE {_q(t)};" for t in tables))
            trips += 1
            nbytes += n
            for t, r in zip(tables, res):
                info = r["result"] or {}
                raw.append(json.dumps({t: info}, default=str))
                facts.add(("entity", t))
                for f, defn in (info.get("fields") or {}).items():
                    f = _unq(f)
                    kind, required = parse_field(str(defn))
                    facts.add(("field", t, f))
                    if kind:
                        facts.add(("type", t, f, kind))
                    if f == "id":
                        facts.add(("key", t, "id"))
                    elif required:
                        facts.add(("required", t, f))
                for _, defn in (info.get("indexes") or {}).items():
                    cols, unique = parse_index(str(defn))
                    if len(cols) == 1 and cols[0] != "id":
                        facts.add(("unique" if unique else "index", t, cols[0]))
        text = "\n".join(raw)
        return SchemaFacts(facts=facts, raw_bytes=nbytes, round_trips=trips, raw_sample=text)

    @staticmethod
    def _guaranteed(info: dict[str, Any], field: str) -> bool:
        """INFO FOR TABLE names under `guaranteed` the fields whose stored
        values all fit their definition (DEFINE FIELD docs, "Migrating
        existing records"); the entry shape is not documented, so a string or
        an object naming the field both count."""
        m = info.get("migrations")
        g = (m.get("guaranteed") if isinstance(m, dict) else None) or info.get("guaranteed") or []
        for x in g:
            name = x if isinstance(x, str) else (x.get("name") or x.get("field") if isinstance(x, dict) else None)
            if name is not None and _unq(str(name)) == field:
                return True
        return False

    def _migrate(self, table: str, field: str, stmt: str, timeout: float | None = None) -> None:
        # MIGRATE EXISTING ROWS: the change takes effect at commit (reads
        # convert records not yet rewritten) and a background job rewrites
        # every record in small batches; the change is complete once INFO FOR
        # TABLE lists the field as guaranteed.
        timeout = timeout or settle_s()
        self.q(stmt)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._guaranteed(self.q(f"INFO FOR TABLE {_q(table)};") or {}, field):
                return
            time.sleep(0.1)
        raise TimeoutError(f"migration of {table}.{field} not complete after {timeout}s")

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # ALTER FIELD ... TYPE ... MIGRATE EXISTING ROWS ... USING <cast>
        # (since 4.0; the ALTER FIELD docs show exactly int -> string). A
        # record without the field holds NONE, which the cast refuses, so the
        # FALLBACK keeps NONE.
        kind = SURQL_TYPES[new_type]
        self._migrate(entity, field, f"ALTER FIELD {_q(field)} ON {_q(entity)} TYPE option<{kind}> "
                                     f"MIGRATE EXISTING ROWS AS {_ident(field + '_to_' + kind)} USING <{kind}> $value FALLBACK NONE;")
        return Support.BUILTIN

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # SurrealQL has no field rename (ALTER FIELD has no RENAME clause, and
        # a migration sees only the field's own $value): the new field is
        # declared, one server-side UPDATE moves the values, and the old
        # field is removed.
        # A field an index reads cannot be removed ("remove the index first",
        # the server's error since 4.0), so each index on the old field is
        # removed first (REMOVE INDEX) and defined again on the new one once the
        # values have moved; the change is complete when that index is built.
        t = _q(entity)
        moved = []
        for name, defn in ((self.q(f"INFO FOR TABLE {t};") or {}).get("indexes") or {}).items():
            cols, unique = parse_index(str(defn))
            if cols == [old]:
                self.q(f"REMOVE INDEX {_ident(_unq(name))} ON {t};")
                moved.append(unique)
        self.q(f"DEFINE FIELD {_q(new)} ON {t} TYPE option<string>;")
        self.q(f"UPDATE {t} SET {_q(new)} = {_q(old)}, {_q(old)} = NONE WHERE {_q(old)} != NONE RETURN NONE;")
        self.q(f"REMOVE FIELD {_q(old)} ON {t};")
        for unique in moved:
            self._define_index(entity, f"{entity}_{new}", f"FIELDS {_q(new)}" + (" UNIQUE" if unique else ""))
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # A mandatory field on a populated table needs MIGRATE EXISTING ROWS
        # ("A DEFAULT does not change this, since it only applies to records
        # created later"); DEFAULT serves the records created afterwards.
        self._migrate(entity, field.name, f"DEFINE FIELD {_q(field.name)} ON {_q(entity)} TYPE {SURQL_TYPES[field.type]} DEFAULT $d "
                                          f"MIGRATE EXISTING ROWS AS {_ident(field.name + '_default')} USING $d FALLBACK $d;".replace("$d", json.dumps(field.default)))
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # CONCURRENTLY builds in the background; reads and writes continue.
        index = _ident(f"{entity}_{field}")
        self.q(f"DEFINE INDEX {index} ON {_q(entity)} FIELDS {_q(field)} CONCURRENTLY;")
        self._wait_index(entity, index)

    def index_usable(self, entity: str, field: str) -> bool:
        b = (self.q(f"INFO FOR INDEX {_ident(f'{entity}_{field}')} ON {_q(entity)};") or {}).get("building", {})
        return b.get("status") == "ready" and not b.get("pending")

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(docs, batch_size):
            self._insert(label, [dict(d) for d in chunk])
            n += len(chunk)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda v: v.lower() == "true"}
        n = 0
        with open(path, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for chunk in batched(reader, 5000):
                self._insert(table, [{k: conv.get(columns.get(k, "str"), str)(v) for k, v in row.items()} for row in chunk])
                n += len(chunk)
        return n

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        if len(rows) == 1:
            self.q(f"CREATE {_ident(table)} CONTENT $row RETURN NONE;", {"row": dict(rows[0])})
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            self._insert(table, [dict(r) for r in chunk])
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        rows = self.q(f"SELECT count() AS n FROM {_ident(table)} GROUP ALL;")
        return int(rows[0]["n"]) if rows else 0

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        cond, vars = surql_filter(q.filter)
        table = _ident(q.table)
        distinct = [(n, fld) for n, (fn, fld) in q.aggs.items() if fn == "count_distinct"]
        if distinct:
            if len(q.aggs) != 1 or q.group_by:
                raise NotSupported("count distinct mixed with other aggregates")
            name, fld = distinct[0]
            f = _ident(fld)
            n = self.q(f"RETURN array::len(array::distinct((SELECT VALUE {f} FROM {table} WHERE {cond} AND {f} != NONE AND {f} != NULL)));", vars)
            return [{name: int(n)}]
        fns = {"sum": "math::sum", "avg": "math::mean", "min": "math::min", "max": "math::max"}
        sel = [_ident(g) for g in q.group_by]
        for name, (fn, fld) in q.aggs.items():
            if fn == "count":
                sel.append(f"count() AS {_ident(name)}" if fld is None else f"count({_ident(fld)} != NONE AND {_ident(fld)} != NULL) AS {_ident(name)}")
            elif fn in fns:
                sel.append(f"{fns[fn]}({_ident(fld)}) AS {_ident(name)}")
            else:
                raise NotSupported(fn)
        group = "GROUP BY " + ", ".join(_ident(g) for g in q.group_by) if q.group_by else "GROUP ALL"
        return self.q(f"SELECT {', '.join(sel)} FROM {table} WHERE {cond} {group};", vars) or []

    # graph --------------------------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        # Nodes are records <label>:<node_id>; each undirected edge is one
        # relation record (RELATE semantics), walked in both directions (<->).
        label, et = _ident(spec.node_label.lower()), _ident(spec.edge_type.lower())
        for chunk in batched(nodes, 2000):
            self._insert(label, [{"id": n["node_id"], **n} for n in chunk])
        for chunk in batched(edges, 2000):
            rels = ", ".join(f"{{ in: {label}:{int(a)}, out: {label}:{int(b)} }}" for a, b in chunk)
            self._import(f"INSERT RELATION INTO {et} [{rels}] RETURN NONE;")

    def _step(self, spec: GraphSpec) -> str:
        label, et = _ident(spec.node_label.lower()), _ident(spec.edge_type.lower())
        return f"<->{et}<->{label}" if not spec.directed else f"->{et}->{label}"

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        label = _ident(spec.node_label.lower())
        ids = self.q(f"RETURN type::record('{label}', $s).{{1..{int(hops)}+collect}}({self._step(spec)}).map(|$p| record::id($p));", {"s": node_id})
        return {int(i) for i in ids or []} - {node_id}

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        # The filter applies to the end nodes, as the oracle defines it.
        label = _ident(spec.node_label.lower())
        cond, vars = surql_filter(filter)
        vars["s"] = node_id
        sql = (
            f"LET $reach = type::record('{label}', $s).{{1..{int(hops)}+collect}}({self._step(spec)}); "
            f"SELECT VALUE record::id(id) FROM $reach WHERE {cond};"
        )
        return {int(i) for i in self.q(sql, vars) or []} - {node_id}

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        label = _ident(spec.node_label.lower())
        sql = f"LET $t = type::record('{label}', $b); RETURN type::record('{label}', $a).{{..{int(max_hops)}+shortest=$t}}({self._step(spec)});"
        path = self.q(sql, {"a": a, "b": b})
        # When the target is not reached within the bound, 3.3 returned the
        # frontier paths (a list of lists) and 4.0 returns NONE.
        if not path or isinstance(path[0], list) or path[-1] != f"{label}:{b}":
            return None
        return len(path)
