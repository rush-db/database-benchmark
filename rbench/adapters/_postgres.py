"""Shared base for the PostgreSQL family (pgvector, ParadeDB, Apache AGE) and
the SQL pieces SereneDB (PostgreSQL wire protocol) reuses.

One psycopg 3 connection per adapter, autocommit, so every statement is its
own transaction and commits with the server's `synchronous_commit` (on by
default: durability class A). Everything the suite creates lives in one
schema, `rbench`, which `reset()` drops.
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any, Optional, Sequence

import numpy as np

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
)

SCHEMA = "rbench"
SQL_TYPES = {"str": "text", "int": "bigint", "float": "double precision", "bool": "boolean"}
# information_schema data_type -> the suite's canonical type names
CANON = {
    "text": "string", "character varying": "string", "character": "string",
    "bigint": "number", "integer": "number", "smallint": "number", "double precision": "number", "real": "number", "numeric": "number",
    "boolean": "boolean", "jsonb": "object", "json": "object", "ARRAY": "array", "USER-DEFINED": "array",
}  # fmt: skip
DIST_OPS = {"cosine": ("<=>", "vector_cosine_ops"), "l2": ("<->", "vector_l2_ops"), "dot": ("<#>", "vector_ip_ops")}
# information_schema data_type -> the schema-first series' type names (int | float | str | bool)
FIELD_TYPE = {
    "bigint": "int", "integer": "int", "smallint": "int", "double precision": "float", "real": "float", "numeric": "float",
    "text": "str", "character varying": "str", "character": "str", "boolean": "bool",
}  # fmt: skip
# SQLSTATEs of a write refused for violating the declared schema (PostgreSQL
# docs, Appendix A "PostgreSQL Error Codes"): class 23, integrity constraint
# violation (not-null 23502, foreign key 23503, unique 23505, check 23514),
# and a value that does not fit the column's type (22P02
# invalid_text_representation, 42804 datatype_mismatch).
REJECT_SQLSTATES = ("22P02", "42804")


def is_schema_violation(e: BaseException) -> bool:
    """True when the server refused the write because the row breaks the declared schema."""
    state = getattr(e, "sqlstate", None) or ""
    return state.startswith("23") or state in REJECT_SQLSTATES


def schema_order(schema: SchemaDef) -> list:
    """Entities with every referenced entity before the ones that reference it,
    so each inline FOREIGN KEY names a table that already exists."""
    left, out = list(schema.entities), []
    while left:
        done = {e.name for e in out}
        ready = [e for e in left if all(r.target in done or r.target == e.name for r in schema.relations if r.source == e.name)]
        if not ready:
            raise ValueError("cyclic foreign keys")
        out += ready
        left = [e for e in left if e not in ready]
    return out


def q(name: str) -> str:
    """Quote an SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def vec_literal(v: Sequence[float]) -> str:
    # 9 significant digits round-trip a float32 exactly.
    return "[" + ",".join(f"{float(x):.9g}" for x in v) + "]"


def where_sql(f: Optional[Filter]) -> tuple[str, list[Any]]:
    """Translate a portable filter tuple to an SQL predicate with %s placeholders."""
    if f is None:
        return "TRUE", []
    op = f[0]
    if op == "and":
        parts = [where_sql(sub) for sub in f[1:]]
        return "(" + " AND ".join(p for p, _ in parts) + ")", [v for _, ps in parts for v in ps]
    col = q(f[1])
    if op == "eq":
        return f"{col} = %s", [f[2]]
    if op == "in":
        vals = list(f[2])
        if not vals:
            return "FALSE", []
        return f"{col} IN ({', '.join(['%s'] * len(vals))})", vals
    if op == "range":
        conds, params = [], []
        if f[2] is not None:
            conds.append(f"{col} >= %s")
            params.append(f[2])
        if f[3] is not None:
            conds.append(f"{col} < %s")
            params.append(f[3])
        if not conds:
            return f"{col} IS NOT NULL", []
        return "(" + " AND ".join(conds) + ")", params
    raise ValueError(f"unknown filter op {op!r}")


def agg_sql(q_: AggQuery, table: str) -> tuple[str, list[Any], list[str]]:
    """GROUP BY statement for an AggQuery. Returns (sql, params, output names)."""
    sel = [q(g) for g in q_.group_by]
    names = list(q_.group_by)
    for name, (fn, fld) in q_.aggs.items():
        if fn == "count":
            expr = "count(*)" if fld is None else f"count({q(fld)})"
        elif fn == "count_distinct":
            expr = f"count(DISTINCT {q(fld)})"
        elif fn in ("sum", "avg", "min", "max"):
            expr = f"{fn}({q(fld)})"
        else:
            raise NotSupported(fn)
        sel.append(f"{expr} AS {q(name)}")
        names.append(name)
    where, params = where_sql(q_.filter)
    sql = f"SELECT {', '.join(sel)} FROM {table} WHERE {where}"
    if q_.group_by:
        sql += " GROUP BY " + ", ".join(q(g) for g in q_.group_by)
    return sql, params, names


PREFETCH = 40  # per-leg window: 4 x the page, as the harness uses for client-side fusion


def hybrid_sql(text_leg: str, text_params: list, vec_leg: str, vec_params: list, k: int, fusion: str, rrf_k: int, prefetch: int = PREFETCH) -> tuple[str, list[Any]]:
    """One statement fusing two ranked legs with the suite's definitions
    (rbench/fusion.py): RRF = sum 1/(k + rank), rank from 1; DBSF = each leg
    mapped to [0, 1] by mean +- 3 population standard deviations, clamped,
    then summed. Each leg returns (id, s), s higher-is-better, and ends in
    `LIMIT %s` (the window)."""
    params = [*text_params, prefetch, *vec_params, prefetch]
    legs = f"SELECT 1 AS leg, id, s FROM ({text_leg}) t UNION ALL SELECT 2 AS leg, id, s FROM ({vec_leg}) v"
    if fusion == "rrf":
        scored = (
            "SELECT id, sum(1.0 / (%s + rnk)) AS score FROM "
            f"(SELECT id, row_number() OVER (PARTITION BY leg ORDER BY s DESC, id) AS rnk FROM ({legs}) l) r GROUP BY id"
        )
        params = [rrf_k, *params]
    elif fusion == "dbsf":
        norm = "CASE WHEN n < 2 OR sd = 0 THEN 0.5 ELSE least(1.0, greatest(0.0, (s - (mu - 3 * sd)) / (6 * sd))) END"
        scored = (
            f"SELECT id, sum({norm}) AS score FROM "
            f"(SELECT id, s, count(*) OVER w AS n, avg(s) OVER w AS mu, stddev_pop(s) OVER w AS sd FROM ({legs}) l WINDOW w AS (PARTITION BY leg)) r GROUP BY id"
        )
    else:
        raise NotSupported(f"{fusion} fusion")
    return f"SELECT id FROM ({scored}) f ORDER BY score DESC, id LIMIT %s", [*params, k]


def plain(v: Any) -> Any:
    return float(v) if isinstance(v, Decimal) else v


def sql_literal(v: Any) -> str:
    """A constant for DDL (a DEFAULT), where no bind parameter is allowed."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    return "'" + str(v).replace("'", "''") + "'"


def sql_facts(cols: Sequence[tuple], cons: Sequence[tuple], idx: Sequence[tuple], types: dict[str, str]) -> set[tuple]:
    """SchemaFacts from catalog rows, as read from the server:
    cols (table, column, data_type, nullable 'YES'/'NO' or bool),
    cons (kind 'p' | 'u' | 'f' or PRIMARY KEY | UNIQUE | FOREIGN KEY, table, [columns], referenced table),
    idx (table, index name, [columns]) for indexes that back no constraint."""
    facts: set[tuple] = set()
    keys = {(t, c[0]) for kind, t, c, _ in cons if str(kind).lower() in ("p", "primary key") and len(c) == 1}
    for t, c, dtype, nullable in cols:
        facts |= {("entity", t), ("field", t, c)}
        if str(dtype).lower() in types:
            facts.add(("type", t, c, types[str(dtype).lower()]))
        if nullable in ("NO", False) and (t, c) not in keys:
            facts.add(("required", t, c))
    for kind, t, c, ref in cons:
        k = str(kind).lower()
        if k in ("p", "primary key") and len(c) == 1:
            facts.add(("key", t, c[0]))
        elif k in ("u", "unique") and len(c) == 1 and (t, c[0]) not in keys:
            facts.add(("unique", t, c[0]))
        elif k in ("f", "foreign key") and ref:
            facts.add(("relation", t, ref))
    for t, _, c in idx:
        if len(c) == 1:
            facts.add(("index", t, c[0]))
    return facts


class PostgresAdapter(Adapter):
    """PostgreSQL 18 with the extensions a subclass lists in `extensions`."""

    name = "postgres"
    durability = "A"  # synchronous_commit = on (the default): WAL flushed before COMMIT returns
    extensions: tuple[str, ...] = ()
    schema_method = "information_schema.columns + one jsonb_each/jsonb_typeof scan per JSONB column"
    json_modelling = "JSONB documents (one row per top-level document; orders and items stay nested)"
    csv_route = "COPY ... FROM STDIN (FORMAT csv, HEADER), file streamed by psycopg"
    add_field_note = "JSONB: a new key is written directly (ALTER TABLE ... ADD COLUMN for typed tables)"

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.conn = None
        self._gucs: dict[str, str] = {}
        self._tables: set[str] = set()

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        import psycopg

        e = self.endpoint
        self.conn = psycopg.connect(
            host=e.get("host", "127.0.0.1"),
            port=int(e.get("port", 5432)),
            user=e.get("user", "postgres"),
            password=e.get("password", "rbench"),
            dbname=e.get("dbname", "postgres"),
            autocommit=True,
        )
        # Server notices of an index build, read back by vector_build_info
        # (pgvector: "hnsw graph no longer fits into maintenance_work_mem").
        self._notices: list[str] = []
        self.conn.add_notice_handler(lambda d: self._notices.append(d.message_primary or ""))
        self._gucs.clear()
        for ext in self.extensions:
            self._idempotent(f"CREATE EXTENSION IF NOT EXISTS {ext}")
        if self.pgvector:
            # pgvector-python, the client pgvector documents: numpy float32
            # arrays are sent in pgvector's binary format (CHARTER §12).
            from pgvector.psycopg import register_vector

            register_vector(self.conn)
        self._idempotent(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        self._session_setup()

    @property
    def pgvector(self) -> bool:
        return "vector" in self.extensions

    def _vec(self, v: Sequence[float]) -> Any:
        """A vector query parameter or COPY value: a float32 array sent in
        binary by pgvector-python where pgvector is installed, else a literal."""
        return np.asarray(v, dtype=np.float32) if self.pgvector else vec_literal(v)

    def _session_setup(self) -> None:
        self.exec(f"SET search_path = {SCHEMA}, public")

    def _idempotent(self, sql: str) -> None:
        # Concurrent writers connect at once; IF NOT EXISTS can still race in the catalog.
        import psycopg

        try:
            self.exec(sql)
        except (psycopg.errors.UniqueViolation, psycopg.errors.DuplicateObject, psycopg.errors.DuplicateSchema):
            pass

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def exec(self, sql: str, params: Sequence[Any] | None = None) -> None:
        assert self.conn is not None
        self.conn.execute(sql, params)

    def rows(self, sql: str, params: Sequence[Any] | None = None) -> list[tuple]:
        assert self.conn is not None
        return self.conn.execute(sql, params).fetchall()

    def set_guc(self, name: str, value: Any) -> None:
        """Session setting, sent only when it changes (one SET per sweep point, not per query)."""
        v = str(value)
        if self._gucs.get(name) != v:
            self.exec(f"SET {name} = {v}")
            self._gucs[name] = v

    noop_route = "SELECT 1 (psycopg 3, extended protocol)"

    def noop(self) -> None:
        self.rows("SELECT 1")

    def server_version(self) -> str:
        v = self.rows("SHOW server_version")[0][0]
        exts = self.rows("SELECT extname || ' ' || extversion FROM pg_extension WHERE extname <> 'plpgsql' ORDER BY 1")
        return "; ".join([f"PostgreSQL {v}"] + [r[0] for r in exts])

    def reset(self) -> None:
        self.exec(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        self.exec(f"CREATE SCHEMA {SCHEMA}")
        self._tables.clear()

    # vectors (pgvector) -------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Build parameters and search-breadth names from the pgvector README
        # (TUNING.md). The last HNSW point adds iterative_scan = relaxed_order,
        # pgvector 0.8's setting for filtered queries; the filtering area runs
        # with that point.
        top = max(ef_sweep)
        hnsw = [{"ef_search": ef} for ef in ef_sweep] + [{"ef_search": top, "iterative_scan": "relaxed_order"}]
        probes = [1, 2, 4, 8, 16, 32, 64, 128]
        return [
            VectorSeries("exact (sequential scan)", "flat", {}, [{}], exact=True, support=Support.EXTENSION),
            VectorSeries("hnsw", "hnsw", {"m": 16, "ef_construction": 64}, hnsw, support=Support.EXTENSION),
            # README, Half-Precision Indexing: index the vector cast to halfvec
            # ("a smaller working set"); queries cast the same way.
            VectorSeries("hnsw (halfvec index)", "hnsw", {"m": 16, "ef_construction": 64, "halfvec": True}, [{"ef_search": ef} for ef in ef_sweep], support=Support.EXTENSION, quantization="f16"),
            # README, Binary Quantization: an HNSW index on binary_quantize(embedding)
            # with bit_hamming_ops, queried by Hamming distance and re-ranked by
            # the original distance. The re-ranked candidates are the ef_search
            # nearest by Hamming distance (the README's example takes 20 for 5).
            VectorSeries("hnsw (binary_quantize index, re-ranked)", "hnsw", {"m": 16, "ef_construction": 64, "binary": True},
                         [{"ef_search": ef} for ef in ef_sweep if ef >= 10], support=Support.EXTENSION, quantization="binary"),
            VectorSeries("ivfflat", "ivf", {}, [{"probes": p} for p in probes], support=Support.EXTENSION),
        ]

    def filter_sweep(self, series: VectorSeries) -> list[dict[str, Any]]:
        # Filtered HNSW points keep iterative_scan = relaxed_order, which the
        # README recommends for filtered queries (without it a selective
        # filter returns fewer than k rows).
        if series.index != "hnsw":
            return series.sweep
        return [{**p, "iterative_scan": "relaxed_order"} for p in series.sweep if "iterative_scan" not in p]

    def _payload_cols(self, spec: VectorCollectionSpec) -> list[str]:
        return list(spec.payload_fields)

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.metric not in DIST_OPS:
            raise NotSupported(spec.metric)
        cols = ", ".join(f"{q(c)} {SQL_TYPES[t]}" for c, t in spec.payload_fields.items())
        self.exec(f"CREATE TABLE {q(spec.name)} (doc_id integer PRIMARY KEY, embedding vector({spec.dims}) NOT NULL{', ' + cols if cols else ''})")

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        assert self.conn is not None
        cols = self._payload_cols(spec)
        names = ", ".join(["doc_id", "embedding"] + [q(c) for c in cols])
        # Binary COPY with the column types set, as pgvector-python's bulk
        # loading example does (examples/loading/example.py).
        with self.conn.cursor() as cur, cur.copy(f"COPY {q(spec.name)} ({names}) FROM STDIN{' WITH (FORMAT BINARY)' if self.pgvector else ''}") as cp:
            if self.pgvector:
                cp.set_types(["integer", "vector"] + [SQL_TYPES[spec.payload_fields[c]] for c in cols])
            for it in items:
                cp.write_row([it.doc_id, self._vec(it.vector)] + [it.payload.get(c) for c in cols])

    def vector_build_info(self, spec: VectorCollectionSpec) -> dict[str, Any]:
        """A build whose HNSW graph outgrew maintenance_work_mem continues
        much more slowly (pgvector README: index build time); recorded on the
        load row so a full-scale run shows it."""
        spill = [n for n in getattr(self, "_notices", []) if "maintenance_work_mem" in n]
        return {"build_notice": spill[0]} if spill else {}

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        self._notices = []
        # Indexes after the load (pgvector README: faster builds; PostgreSQL
        # docs, "Populating a Database"), then ANALYZE for planner statistics.
        t = q(spec.name)
        _, ops = DIST_OPS[spec.metric]
        if spec.index == "hnsw":
            p = {"m": 16, "ef_construction": 64, **spec.index_params}
            col, ops = (f"(embedding::halfvec({int(spec.dims)}))", ops.replace("vector_", "halfvec_")) if p.get("halfvec") else ("embedding", ops)
            if p.get("binary"):
                col, ops = f"(binary_quantize(embedding)::bit({int(spec.dims)}))", "bit_hamming_ops"
            self.exec(f"CREATE INDEX ON {t} USING hnsw ({col} {ops}) WITH (m = {int(p['m'])}, ef_construction = {int(p['ef_construction'])})")
        elif spec.index == "ivf":
            n = self.rows(f"SELECT count(*) FROM {t}")[0][0]
            # pgvector README: lists = rows / 1000 up to 1M rows, sqrt(rows) above.
            lists = spec.index_params.get("lists") or (max(1, n // 1000) if n <= 1_000_000 else int(n**0.5))
            self.exec(f"CREATE INDEX ON {t} USING ivfflat (embedding {ops}) WITH (lists = {int(lists)})")
        elif spec.index not in ("flat", "none"):
            raise NotSupported(f"{spec.index} index")
        for fld in spec.indexed_payload_fields:
            self.exec(f"CREATE INDEX ON {t} ({q(fld)})")
        self.exec(f"ANALYZE {t}")

    def _ann_settings(self, spec: VectorCollectionSpec, exact: bool, params: Optional[dict[str, Any]]) -> bool:
        """Apply session settings for one query; True when relaxed ordering needs a re-sort."""
        p = params or {}
        # Exact mode: no index scan, so the planner answers from a sequential
        # (or bitmap pre-filter) scan and an exact sort.
        self.set_guc("enable_indexscan", "off" if exact else "on")
        if exact:
            return False
        it = p.get("iterative_scan", "off")
        if spec.index == "hnsw":
            self.set_guc("hnsw.ef_search", int(p.get("ef_search", 40)))
            self.set_guc("hnsw.iterative_scan", it)
        elif spec.index == "ivf":
            self.set_guc("ivfflat.probes", int(p.get("probes", 1)))
            self.set_guc("ivfflat.iterative_scan", it)
        return it == "relaxed_order"

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        op, _ = DIST_OPS[spec.metric]
        relaxed = self._ann_settings(spec, exact, params)
        where, wp = where_sql(filter)
        if spec.index_params.get("binary") and not exact:
            return self._binary_search(spec, query, k, where, wp, int((params or {}).get("ef_search", 40)))
        half = spec.index_params.get("halfvec") and not exact
        expr = f"embedding::halfvec({int(spec.dims)}) {op} %s::halfvec({int(spec.dims)})" if half else f"embedding {op} %s::vector"
        inner = f"SELECT doc_id, {expr} AS d FROM {q(spec.name)} WHERE {where} ORDER BY d LIMIT %s"
        args = [self._vec(query), *wp, k]
        if relaxed:
            # pgvector README: a materialized CTE restores strict order after relaxed_order.
            sql = f"WITH r AS MATERIALIZED ({inner}) SELECT doc_id FROM r ORDER BY d"
        else:
            sql = f"SELECT doc_id FROM ({inner}) r"
        return [r[0] for r in self.rows(sql, args)]

    def _binary_search(self, spec, query, k, where, wp, candidates: int) -> list[int]:
        """README re-ranking: nearest `candidates` by Hamming distance on the
        binary index, then ordered by the original distance."""
        op, _ = DIST_OPS[spec.metric]
        d = int(spec.dims)
        inner = (f"SELECT doc_id, embedding FROM {q(spec.name)} WHERE {where} "
                 f"ORDER BY binary_quantize(embedding)::bit({d}) <~> binary_quantize(%s::vector) LIMIT %s")
        sql = f"SELECT doc_id FROM ({inner}) c ORDER BY embedding {op} %s::vector LIMIT %s"
        v = self._vec(query)
        return [r[0] for r in self.rows(sql, [*wp, v, max(candidates, k), v, k])]

    def filter_query(self, spec, filter, limit) -> list[int]:
        self.set_guc("enable_indexscan", "on")
        where, wp = where_sql(filter)
        return [r[0] for r in self.rows(f"SELECT doc_id FROM {q(spec.name)} WHERE {where} LIMIT %s", [*wp, limit])]

    # text (tsvector) ----------------------------------------------------------
    TS_CONFIG = {"default": "simple", "english": "english"}

    def _text_table_sql(self, spec: TextCollectionSpec) -> str:
        cfg = self.TS_CONFIG.get(spec.analyzer)
        if cfg is None:
            raise NotSupported(f"{spec.analyzer} analyzer")
        emb = f", embedding vector({spec.dims})" if spec.dims else ""
        return (
            f"CREATE TABLE {q(spec.name)} (doc_id integer PRIMARY KEY, title text, body text, payload jsonb{emb}, "
            f"tsv tsvector GENERATED ALWAYS AS (to_tsvector('{cfg}'::regconfig, coalesce(title, '') || ' ' || coalesce(body, ''))) STORED)"
        )

    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        self.exec(self._text_table_sql(spec))

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        assert self.conn is not None
        cols = ["doc_id", "title", "body", "payload"] + (["embedding"] if spec.dims else [])
        binary = self.pgvector and spec.dims
        with self.conn.cursor() as cur, cur.copy(f"COPY {q(spec.name)} ({', '.join(cols)}) FROM STDIN{' WITH (FORMAT BINARY)' if binary else ''}") as cp:
            if binary:
                cp.set_types(["integer", "text", "text", "jsonb", "vector"])
            for d in docs:
                # A binary jsonb column takes the object; text COPY takes JSON text.
                row = [d.doc_id, d.title, d.body, d.payload if binary else json.dumps(d.payload)]
                if spec.dims:
                    row.append(self._vec(d.vector) if d.vector is not None else None)
                cp.write_row(row)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        t = q(spec.name)
        self.exec(f"CREATE INDEX ON {t} USING gin (tsv)")
        if spec.dims:
            _, ops = DIST_OPS[spec.metric]
            self.exec(f"CREATE INDEX ON {t} USING hnsw (embedding {ops}) WITH (m = 16, ef_construction = 64)")
        self.exec(f"ANALYZE {t}")

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        # Query terms are OR-ed (any term matches, like a BM25 match query) and
        # ranked by ts_rank; plainto_tsquery alone would AND them.
        cfg = self.TS_CONFIG[spec.analyzer]
        sql = (
            f"SELECT doc_id, ts_rank(tsv, qq) AS s FROM {q(spec.name)}, "
            f"(SELECT replace(plainto_tsquery('{cfg}'::regconfig, %s)::text, ' & ', ' | ')::tsquery AS qq) x "
            f"WHERE tsv @@ qq ORDER BY s DESC, doc_id LIMIT %s"
        )
        return [(r[0], float(r[1])) for r in self.rows(sql, [query, k])]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        op, _ = DIST_OPS[spec.metric]
        self.set_guc("enable_indexscan", "on")
        rows = self.rows(f"SELECT doc_id, embedding {op} %s::vector AS d FROM {q(spec.name)} ORDER BY d LIMIT %s", [self._vec(vector), k])
        return [(r[0], -float(r[1])) for r in rows]  # negated distance: higher is better

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        cols = self.rows(
            "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = %s ORDER BY table_name, ordinal_position",
            [SCHEMA],
        )
        raw = "\n".join("\t".join(map(str, r)) for r in cols)
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for table, col, dtype in cols:
            if dtype in ("jsonb", "json"):
                # No catalog of JSONB keys exists; one scan reports every key and type.
                keys = self.rows(f"SELECT k, jsonb_typeof(v), count(*) FROM {q(table)}, jsonb_each({q(col)}) AS e(k, v) GROUP BY 1, 2 ORDER BY 1, 2")
                trips += 1
                raw += "\n" + "\n".join("\t".join(map(str, r)) for r in keys)
                for k, t, _ in keys:
                    labels.setdefault(table, {}).setdefault(k, set()).add(t)
            else:
                labels.setdefault(table, {}).setdefault(col, set()).add(CANON.get(dtype, dtype))
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    def add_field(self, table: str, field: str, type_name: str) -> None:
        # JSONB documents take new keys directly; nothing to change.
        pass

    # schema-first (schema area, series 2-6) -----------------------------------
    # Every rule is a constraint the server checks on each write (PostgreSQL
    # docs, 5.5 Constraints): the column type, NOT NULL, UNIQUE, PRIMARY KEY
    # and FOREIGN KEY. Subclasses with another dialect override the type map,
    # the catalog reads and the statements their docs give.
    field_sql = SQL_TYPES
    index_concurrently = True  # CREATE INDEX CONCURRENTLY (docs: "Building Indexes Concurrently")

    def _keys(self) -> dict[str, str]:
        return self.__dict__.setdefault("_entity_keys", {})

    def _key(self, entity: str) -> str:
        # A probe adapter (a second connection) never declared the schema; the
        # suite's entities are all keyed by "id".
        return self._keys().get(entity, "id")

    def _column_sql(self, f: FieldDef, key: str, refs: dict[str, tuple[str, str]]) -> str:
        col = f"{q(f.name)} {self.field_sql[f.type]}"
        if f.name == key:
            return col + " PRIMARY KEY"
        if f.required:
            col += " NOT NULL"
        if f.unique:
            col += " UNIQUE"
        if f.name in refs:
            target, target_key = refs[f.name]
            col += f" REFERENCES {q(target)} ({q(target_key)})"
        return col

    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        # All three rules are served, so `enforce` needs nothing extra: the
        # schema is declared in full every time.
        for e in schema_order(schema):
            refs = {r.field: (r.target, schema.entity(r.target).key) for r in schema.relations if r.source == e.name}
            cols = ", ".join(self._column_sql(f, e.key, refs) for f in e.fields)
            self.exec(f"CREATE TABLE {q(e.name)} ({cols})")
            self._keys()[e.name] = e.key
            for fld in e.indexes:
                self.exec(f"CREATE INDEX {q(f'{e.name}_{fld}_idx')} ON {q(e.name)} ({q(fld)})")

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        cols = list(row)
        sql = f"INSERT INTO {q(entity)} ({', '.join(q(c) for c in cols)}) VALUES ({', '.join(['%s'] * len(cols))})"
        try:
            self.exec(sql, [row[c] for c in cols])
        except Exception as e:  # noqa: BLE001 - only schema violations become Rejected
            if is_schema_violation(e):
                raise Rejected(f"{type(e).__name__} ({getattr(e, 'sqlstate', '')}): {e}") from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        # COPY, one per batch (one commit each): the bulk route of "Populating
        # a Database"; every constraint is checked on the copied rows.
        assert self.conn is not None
        if not rows:
            return 0
        cols = list(rows[0])
        n = 0
        for chunk in batched(rows, batch_size):
            with self.conn.cursor() as cur, cur.copy(f"COPY {q(entity)} ({', '.join(q(c) for c in cols)}) FROM STDIN") as cp:
                for r in chunk:
                    cp.write_row([r.get(c) for c in cols])
            n += len(chunk)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        assert self.conn is not None
        cur = self.conn.execute(f"SELECT * FROM {q(entity)} WHERE {q(self._key(entity))} = %s", [key])
        row = cur.fetchone()
        if row is None:
            return None
        return {d.name: plain(v) for d, v in zip(cur.description, row)}

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        self.exec(f"DELETE FROM {q(entity)} WHERE {q(self._key(entity))} = ANY(%s)", [list(keys)])

    def describe_clean(self) -> SchemaFacts:
        # Three catalog reads: information_schema.columns (types, nullability),
        # pg_constraint (primary keys, unique and foreign keys) and pg_index
        # (secondary indexes: those that back no constraint).
        cols = self.rows(
            "SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_schema = %s ORDER BY table_name, ordinal_position",
            [SCHEMA],
        )
        cons = self.rows(
            "SELECT c.contype::text, t.relname::text, "
            "array(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) ORDER BY a.attnum), "
            "r.relname::text FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
            "LEFT JOIN pg_class r ON r.oid = c.confrelid WHERE n.nspname = %s AND c.contype IN ('p', 'u', 'f') ORDER BY 2, 1",
            [SCHEMA],
        )
        idx = self.rows(
            "SELECT t.relname::text, i.relname::text, "
            "array(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = x.indrelid AND a.attnum = ANY (x.indkey) ORDER BY a.attnum) "
            "FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class t ON t.oid = x.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = %s AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = x.indexrelid) ORDER BY 1, 2",
            [SCHEMA],
        )
        raw = "\n".join("\t".join(map(str, r)) for part in (cols, cons, idx) for r in part)
        return SchemaFacts(facts=sql_facts(cols, cons, idx, FIELD_TYPE), raw_bytes=len(raw.encode()), round_trips=3, raw_sample=raw)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # ALTER COLUMN ... TYPE ... USING rewrites the table under an ACCESS
        # EXCLUSIVE lock (docs: ALTER TABLE, "SET DATA TYPE"); the probes show the block.
        t = self.field_sql[new_type]
        self.exec(f"ALTER TABLE {q(entity)} ALTER COLUMN {q(field)} TYPE {t} USING {q(field)}::{t}")
        return Support.BUILTIN

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        self.exec(f"ALTER TABLE {q(entity)} RENAME COLUMN {q(old)} TO {q(new)}")
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # A non-volatile DEFAULT is stored in the catalog, so no rows are
        # rewritten (PostgreSQL 11+; docs: ALTER TABLE, "ADD COLUMN", Notes).
        self.exec(f"ALTER TABLE {q(entity)} ADD COLUMN {q(field.name)} {self.field_sql[field.type]} NOT NULL DEFAULT {sql_literal(field.default)}")
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # CONCURRENTLY: writes continue during the build (it returns once the
        # index is valid). Needs autocommit, which this connection uses.
        how = "CONCURRENTLY " if self.index_concurrently else ""
        self.exec(f"CREATE INDEX {how}{q(f'{entity}_{field}_idx')} ON {q(entity)} ({q(field)})")

    def index_usable(self, entity: str, field: str) -> bool:
        rows = self.rows(
            "SELECT x.indisvalid AND x.indisready FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid "
            "JOIN pg_namespace n ON n.oid = i.relnamespace WHERE n.nspname = %s AND i.relname = %s",
            [SCHEMA, f"{entity}_{field}_idx"],
        )
        return bool(rows and rows[0][0])

    # write path ---------------------------------------------------------------
    def _json_table(self, label: str) -> None:
        if label not in self._tables:
            self.exec(f"CREATE TABLE IF NOT EXISTS {q(label)} (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, doc jsonb NOT NULL)")
            self._tables.add(label)

    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        assert self.conn is not None
        self._json_table(label)
        n = 0
        for chunk in batched(docs, batch_size):
            # One COPY (one commit) per batch.
            with self.conn.cursor() as cur, cur.copy(f"COPY {q(label)} (doc) FROM STDIN") as cp:
                for d in chunk:
                    cp.write_row([json.dumps(d)])
            n += len(chunk)
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        cols = ", ".join(f"{q(c)} {SQL_TYPES[t]}" for c, t in columns.items())
        self.exec(f"CREATE TABLE IF NOT EXISTS {q(table)} ({cols})")
        self._tables.add(table)

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        assert self.conn is not None
        self.create_table(table, columns)
        names = ", ".join(q(c) for c in columns)
        with self.conn.cursor() as cur:
            with cur.copy(f"COPY {q(table)} ({names}) FROM STDIN WITH (FORMAT csv, HEADER true)") as cp, open(path, "rb") as fh:
                while chunk := fh.read(1 << 20):
                    cp.write(chunk)
            return cur.rowcount

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        assert self.conn is not None
        if not rows:
            return 0
        cols = list(rows[0])
        sql = f"INSERT INTO {q(table)} ({', '.join(q(c) for c in cols)}) VALUES ({', '.join(['%s'] * len(cols))})"
        if len(rows) == 1:
            self.exec(sql, [rows[0][c] for c in cols])
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            # One transaction per batch; executemany pipelines the statements.
            with self.conn.transaction(), self.conn.cursor() as cur:
                cur.executemany(sql, [[r.get(c) for c in cols] for r in chunk])
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        return int(self.rows(f"SELECT count(*) FROM {q(table)}")[0][0])

    # aggregations -------------------------------------------------------------
    def aggregate(self, aq: AggQuery) -> list[dict[str, Any]]:
        sql, params, names = agg_sql(aq, q(aq.table))
        return [{n: plain(v) for n, v in zip(names, r)} for r in self.rows(sql, params)]

    # graph (recursive CTEs) ---------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes: Sequence[dict], edges: Sequence[tuple[int, int]]) -> None:
        assert self.conn is not None
        props = [k for k in nodes[0] if k != "node_id"]
        types = {k: ("bigint" if isinstance(nodes[0][k], int) else "double precision" if isinstance(nodes[0][k], float) else "text") for k in props}
        nt, et = q(f"{spec.name}_nodes"), q(f"{spec.name}_edges")
        self.exec(f"CREATE TABLE {nt} (node_id integer PRIMARY KEY{''.join(f', {q(k)} {types[k]}' for k in props)})")
        self.exec(f"CREATE TABLE {et} (src integer NOT NULL, dst integer NOT NULL)")
        with self.conn.cursor() as cur:
            with cur.copy(f"COPY {nt} (node_id{''.join(', ' + q(k) for k in props)}) FROM STDIN") as cp:
                for n in nodes:
                    cp.write_row([n["node_id"]] + [n.get(k) for k in props])
            # Undirected: each edge is stored in both directions.
            with cur.copy(f"COPY {et} (src, dst) FROM STDIN") as cp:
                for a, b in edges:
                    cp.write_row([a, b])
                    if not spec.directed:
                        cp.write_row([b, a])
        self.exec(f"ALTER TABLE {et} ADD PRIMARY KEY (src, dst)")
        self.exec(f"ANALYZE {nt}")
        self.exec(f"ANALYZE {et}")

    def _reach_sql(self, spec: GraphSpec) -> str:
        # UNION (not UNION ALL) drops repeated (node, depth) pairs at each level.
        et = q(f"{spec.name}_edges")
        return (
            "WITH RECURSIVE r(n, d) AS (SELECT %s::integer, 0 UNION "
            f"SELECT e.dst, r.d + 1 FROM r JOIN {et} e ON e.src = r.n WHERE r.d < %s) "
        )

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        rows = self.rows(self._reach_sql(spec) + "SELECT DISTINCT n FROM r WHERE n <> %s", [node_id, hops, node_id])
        return {r[0] for r in rows}

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        where, wp = where_sql(filter)
        nt = q(f"{spec.name}_nodes")
        sql = self._reach_sql(spec) + f"SELECT DISTINCT x.node_id FROM r JOIN {nt} x ON x.node_id = r.n WHERE r.n <> %s AND {where}"
        return {r[0] for r in self.rows(sql, [node_id, hops, node_id, *wp])}

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        # The recursive CTE is evaluated level by level and lazily, so LIMIT 1
        # stops at the first (shallowest) level that reaches b.
        rows = self.rows(self._reach_sql(spec) + "SELECT d FROM r WHERE n = %s LIMIT 1", [a, max_hops, b])
        return int(rows[0][0]) if rows else None
