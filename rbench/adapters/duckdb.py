"""DuckDB, embedded, with its vss (HNSW) and fts (BM25) extensions.

DuckDB runs inside an application process. Here it runs in a worker process
started from its own virtual environment (``.venv-duckdb``, the pinned
``duckdb`` package), so the harness's oracle keeps its own duckdb and a bump
of one never moves the other. The adapter talks to
the worker over a Unix socket (pickled tuples); that hop is what the no-op
floor measures. The worker is a child of the harness, so it runs in the same
capped scope as every embedded system (cli._embedded_scope). Every route is
described in systems/duckdb/TUNING.md.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import threading
import time
from typing import Any, Optional, Sequence

import numpy as np

from .base import (
    INFRA_LIMITS,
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
)
from ._postgres import schema_order, sql_facts
from .clickhouse import literal

COLUMN_TYPES = {"int": "BIGINT", "float": "DOUBLE", "str": "VARCHAR", "bool": "BOOLEAN"}
DISTANCE = {"cosine": "array_cosine_distance", "l2": "array_distance", "dot": "array_negative_inner_product"}
HNSW_METRIC = {"cosine": "cosine", "l2": "l2sq", "dot": "ip"}
AGG_FN = {"count": "count", "sum": "sum", "avg": "avg", "min": "min", "max": "max"}
# json_group_structure / column type names -> the suite's canonical type names
TYPE_MAP = {"BIGINT": "number", "UBIGINT": "number", "INTEGER": "number", "DOUBLE": "number", "HUGEINT": "number", "VARCHAR": "string", "BOOLEAN": "boolean", "NULL": "null", "JSON": "mixed"}
# duckdb_columns data_type -> the schema-first series' type names
FIELD_TYPE = {"bigint": "int", "integer": "int", "double": "float", "float": "float", "varchar": "str", "boolean": "bool"}
# Exception classes of a write DuckDB refuses for the declared schema (Python
# API, "Exceptions"): a NOT NULL, UNIQUE / PRIMARY KEY or FOREIGN KEY
# violation, or a value that cannot be cast to the column's type. The worker
# sends each error back as "<class>: <message>".
REJECT_ERRORS = ("ConstraintException:", "ConversionException:")

_WORKERS: dict[str, tuple[subprocess.Popen, str]] = {}
_LOCK = threading.Lock()


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def sql_filter(f: Optional[Filter]) -> str:
    if f is None:
        return "true"
    op = f[0]
    if op == "and":
        return "(" + " AND ".join(sql_filter(s) for s in f[1:]) + ")"
    col = ident(f[1])
    if op == "eq":
        return f"{col} = {_lit(f[2])}"
    if op == "in":
        return f"{col} IN (" + ", ".join(_lit(v) for v in f[2]) + ")"
    if op == "range":
        parts = ([f"{col} >= {_lit(f[2])}"] if f[2] is not None else []) + ([f"{col} < {_lit(f[3])}"] if f[3] is not None else [])
        return "(" + " AND ".join(parts) + ")" if parts else "true"
    raise ValueError(op)


def _lit(v: Any) -> str:
    return "'" + str(v).replace("'", "''") + "'" if isinstance(v, str) else literal(v)


def canonical(t: str) -> str:
    t = t.strip().strip('"')
    if t.startswith("{") or t.startswith("STRUCT"):
        return "object"
    if t.startswith("[") or t.endswith("[]"):
        return "array"
    return TYPE_MAP.get(t.upper(), t.lower())


def _top_level(structure: str) -> dict[str, str]:
    """json_group_structure's JSON text -> top-level field -> type text."""
    import json

    obj = json.loads(structure)
    out = {}
    for k, v in obj.items():
        out[k] = "{" if isinstance(v, dict) else ("[" if isinstance(v, list) else str(v))
    return out


def index_expressions(expr: Any) -> list[str]:
    """duckdb_indexes.expressions ("[city]", or a list) -> the key columns."""
    if isinstance(expr, (list, tuple)):
        return [str(c).strip('"') for c in expr]
    text = str(expr or "").strip()
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    return [c.strip().strip("'").strip('"') for c in text.split(",") if c.strip()]


class DuckDBAdapter(Adapter):
    name = "duckdb"
    durability = "A"  # a commit writes and syncs the WAL before it returns (to be confirmed at the first smoke run)
    filter_strategy = "WHERE + ORDER BY distance LIMIT k; the vss HNSW index serves unfiltered top-k scans, a WHERE clause is evaluated by the planner (index use recorded per query shape)"
    text_scoring = "BM25 (fts extension, match_bm25; k 1.2, b 0.75 defaults)"
    text_analyzers = ("default",)  # the fts default stemmer is 'porter' (English) with English stop words: there is no separate english analyzer
    schema_method = "information_schema.columns for typed tables; json_group_structure(doc) over a JSON column for documents"
    json_modelling = "one row per customer in a JSON column"
    csv_route = "COPY <table> FROM '<file>' (read_csv, header) in the database process"
    add_field_note = "JSON column: a new key is stored on first write (no ALTER)"
    noop_route = "SELECT 1 through the worker's Unix socket (pickled request/reply)"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.EXTENSION,  # fts extension
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # schema-first series: types, NOT NULL, UNIQUE / PRIMARY KEY and FOREIGN
        # KEY checked on write; duckdb_columns / duckdb_constraints /
        # duckdb_indexes; CREATE INDEX (ART)
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.BUILTIN,
        "graph": Support.EMULATED,  # node and edge tables
        "traversal": Support.EMULATED,  # recursive CTEs
        "traversal.shortest_path": Support.EMULATED,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.conn = None
        self._planned: set[str] = set()
        self._fts: dict[str, bool] = {}

    # the worker -----------------------------------------------------------------
    @staticmethod
    def db_path(endpoint: dict[str, Any]) -> str:
        return os.path.abspath(os.path.join(endpoint.get("path", ".embedded/duckdb"), "rbench.duckdb"))

    def _worker(self) -> str:
        path = self.db_path(self.endpoint)
        with _LOCK:
            w = _WORKERS.get(path)
            if w is not None and w[0].poll() is None:
                return w[1]
            os.makedirs(os.path.dirname(path), exist_ok=True)
            sock = os.path.join(os.path.dirname(path), "worker.sock")
            if os.path.exists(sock):
                os.unlink(sock)
            python = self.endpoint.get("python", ".venv-duckdb/bin/python")
            # The vendor default memory_limit is 80% of the memory available;
            # applied to the database's budget (DB_MEM), not the host's.
            mem = os.environ.get("DB_MEM", "32g").lower()
            limit = f"{int(float(mem[:-1]) * 0.8 * 1024)}MiB" if mem[-1] == "g" else mem
            worker = os.path.join(os.path.dirname(__file__), "_duckdb_worker.py")
            proc = subprocess.Popen([python, "-I", worker, sock, path, os.environ.get("DB_CPUS", "8"), limit])
            deadline = time.monotonic() + INFRA_LIMITS["duckdb_worker_start_s"]
            while not os.path.exists(sock):
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(f"duckdb worker did not start (exit {proc.poll()})")
                time.sleep(0.05)
            _WORKERS[path] = (proc, sock)
            return sock

    def connect(self) -> None:
        from multiprocessing.connection import Client

        self.conn = Client(self._worker(), family="AF_UNIX")

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    @classmethod
    def teardown(cls, endpoint: dict[str, Any], remove: bool = True) -> None:
        """Stop the worker and delete the database files (the embedded
        counterpart of `docker compose down -v`)."""
        from multiprocessing.connection import Client

        path = cls.db_path(endpoint)
        with _LOCK:
            w = _WORKERS.pop(path, None)
        if w is not None:
            proc, sock = w
            try:
                c = Client(sock, family="AF_UNIX")
                c.send(("shutdown", ()))
                c.recv()
                c.close()
            except Exception:  # noqa: BLE001 - already gone
                pass
            try:
                proc.wait(timeout=INFRA_LIMITS["duckdb_worker_close_s"])
            except subprocess.TimeoutExpired:
                proc.kill()
        if remove:
            shutil.rmtree(os.path.dirname(path), ignore_errors=True)

    def _call(self, op: str, *args: Any) -> Any:
        self.conn.send((op, args))
        status, value = self.conn.recv()
        if status != "ok":
            raise RuntimeError(value)
        return value

    def _q(self, sql: str, params: Optional[list] = None) -> list[tuple]:
        return self._call("sql", sql, params) or []

    def noop(self) -> None:
        self._q("SELECT 1")

    def server_version(self) -> str:
        return f"duckdb {self._call('version')} (worker, .venv-duckdb)"

    def reset(self) -> None:
        # A table that a FOREIGN KEY references cannot be dropped before the
        # referencing one (CASCADE does not drop it), so drop in rounds.
        left = [n for (n,) in self._q("SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' AND table_type = 'BASE TABLE'")]
        while left:
            failed = []
            for name in left:
                try:
                    self._q(f"DROP TABLE IF EXISTS {ident(name)} CASCADE")
                except RuntimeError:
                    failed.append(name)
            if len(failed) == len(left):
                raise RuntimeError(f"could not drop {failed}")
            left = failed
        for (schema,) in self._q("SELECT schema_name FROM information_schema.schemata WHERE schema_name LIKE 'fts_main_%'"):
            self._q(f"DROP SCHEMA IF EXISTS {ident(schema)} CASCADE")
        self._q("CHECKPOINT")
        self._planned.clear()
        self._fts.clear()

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Exact: a full scan ORDER BY array_cosine_distance. HNSW (vss) at its
        # defaults (M 16, ef_construction 128), ef_search swept (default 64).
        return [
            VectorSeries("exact (ORDER BY distance, no index)", "flat", {}, [{}], exact=True),
            VectorSeries("vss hnsw (experimental persistence; defaults M=16 ef_construction=128)", "hnsw", {}, [{"hnsw_ef_search": ef} for ef in ef_sweep], support=Support.PREVIEW),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        cols = ["doc_id INTEGER", f"embedding FLOAT[{int(spec.dims)}]"] + [f"{ident(f)} {COLUMN_TYPES[k]}" for f, k in spec.payload_fields.items()]
        self._q(f"CREATE TABLE {ident(spec.name)} ({', '.join(cols)})")
        for f in spec.indexed_payload_fields:
            self._q(f"CREATE INDEX {ident('i_' + spec.name + '_' + f)} ON {ident(spec.name)} ({ident(f)})")

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        cols: dict[str, Any] = {"doc_id": [it.doc_id for it in items], "embedding": np.asarray([it.vector for it in items], dtype=np.float32)}
        for f in spec.payload_fields:
            cols[f] = [it.payload.get(f) for it in items]
        self._call("insert", ident(spec.name), cols, spec.dims)

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # The index is created after the load, as the vss docs recommend for
        # bulk data (building over a populated table is faster).
        if spec.index == "hnsw":
            self._q(f"CREATE INDEX {ident(spec.name + '_hnsw')} ON {ident(spec.name)} USING HNSW (embedding) WITH (metric = '{HNSW_METRIC[spec.metric]}')")
        elif spec.index not in ("flat", "none"):
            raise NotSupported(f"{spec.index} index")
        self._q("CHECKPOINT")

    def _vector_sql(self, spec, filter: Optional[Filter], k: int, scan: bool = False) -> str:
        where = f" WHERE {sql_filter(filter)}" if filter is not None else ""
        dist = f"{DISTANCE[spec.metric]}(embedding, $1::FLOAT[{int(spec.dims)}])"
        # Exact on an indexed table: the HNSW rewrite matches only
        # `ORDER BY <distance>(col, const) LIMIT k`, so `+ 0` keeps the
        # planner on a full scan (the plan check records it).
        order = f"{dist} + 0" if scan else dist
        return f"SELECT doc_id FROM {ident(spec.name)}{where} ORDER BY {order} LIMIT {int(k)}"

    def _check_plan(self, spec, sql: str, exact: bool, filter: Optional[Filter]) -> None:
        key = f"{spec.name}|{exact}|{filter!r}"
        if key in self._planned or spec.index != "hnsw":
            return
        self._planned.add(key)
        plan = " ".join(str(r) for r in self._q("EXPLAIN " + sql, [[0.0] * spec.dims]))
        # DuckDB 2.0's plan renderer says "Hnsw Index Scan"; 1.x said HNSW_INDEX_SCAN.
        used = re.search(r"hnsw[ _]index[ _]scan", plan, re.I) is not None
        if exact:
            self.method_check(not used, f"plan ({spec.name}, exact): {'HNSW index scan' if used else 'full scan'} (expected a full scan)")
        else:
            # informational under a filter: whether the planner keeps the index
            self.method_check(used or filter is not None, f"plan ({spec.name}, filter {filter!r}): {'HNSW_INDEX_SCAN' if used else 'no HNSW index scan'}")

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        sql = self._vector_sql(spec, filter, k, scan=exact and spec.index == "hnsw")
        ef = (params or {}).get("hnsw_ef_search")
        if ef:
            self._q(f"SET hnsw_ef_search = {int(ef)}")
        self._check_plan(spec, sql, exact, filter)
        return [int(r[0]) for r in self._q(sql, [[float(x) for x in query]])]

    def filter_query(self, spec, filter, limit) -> list[int]:
        return [int(r[0]) for r in self._q(f"SELECT doc_id FROM {ident(spec.name)} WHERE {sql_filter(filter)} LIMIT {int(limit)}")]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in self.text_analyzers:
            raise NotSupported(f"{spec.analyzer} analyzer")
        cols = ["doc_id INTEGER", "title VARCHAR", "body VARCHAR"] + ([f"embedding FLOAT[{int(spec.dims)}]"] if spec.dims else [])
        self._q(f"CREATE TABLE {ident(spec.name)} ({', '.join(cols)})")

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        cols: dict[str, Any] = {"doc_id": [d.doc_id for d in docs], "title": [d.title for d in docs], "body": [d.body for d in docs]}
        if spec.dims:
            cols["embedding"] = np.asarray([d.vector for d in docs], dtype=np.float32)
        self._call("insert", ident(spec.name), cols, spec.dims or 0)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        # The fts index is built over the loaded table (it does not update on
        # later writes); defaults: porter stemmer, English stop words.
        self._q(f"PRAGMA create_fts_index({_lit(spec.name)}, 'doc_id', 'title', 'body')")
        self._q("CHECKPOINT")

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        schema = f"fts_main_{spec.name}"
        rows = self._q(
            f"SELECT doc_id, score FROM (SELECT doc_id, {ident(schema)}.match_bm25(doc_id, $1) AS score FROM {ident(spec.name)}) WHERE score IS NOT NULL ORDER BY score DESC LIMIT {int(k)}",
            [query],
        )
        return [(int(d), float(s)) for d, s in rows]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        # exact over a few thousand documents; distance -> similarity
        rows = self._q(
            f"SELECT doc_id, {DISTANCE[spec.metric]}(embedding, $1::FLOAT[{int(spec.dims)}]) AS d FROM {ident(spec.name)} ORDER BY d LIMIT {int(k)}",
            [[float(x) for x in vector]],
        )
        return [(int(i), -float(d)) for i, d in rows]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    # hybrid_search: no built-in fusion; the harness fuses (base class raises NotSupported)

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        import json

        cols = self._q("SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = 'main' ORDER BY table_name, ordinal_position")
        raw_parts = [json.dumps(cols)]
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for table, name, typ in cols:
            if typ == "JSON" and name == "doc":
                structure = self._q(f"SELECT json_group_structure(doc) FROM {ident(table)}")[0][0]
                trips += 1
                raw_parts.append(json.dumps({"table": table, "structure": json.loads(str(structure))}))
                labels[table] = {f: {canonical(t)} for f, t in _top_level(str(structure)).items()}
            else:
                labels.setdefault(table, {}).setdefault(name, set()).add(canonical(typ))
        raw = "\n".join(raw_parts)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first (schema area, series 2-6) -----------------------------------
    # Constraints declared in CREATE TABLE are checked on every write (docs:
    # SQL, Constraints): the column types (a value that does not cast fails),
    # NOT NULL, PRIMARY KEY / UNIQUE (ART indexes) and FOREIGN KEY.
    def _keys(self) -> dict[str, str]:
        return self.__dict__.setdefault("_entity_keys", {})

    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        for e in schema_order(schema):
            refs = {r.field: r.target for r in schema.relations if r.source == e.name}
            cols = []
            for f in e.fields:
                col = f"{ident(f.name)} {COLUMN_TYPES[f.type]}"
                if f.name == e.key:
                    col += " PRIMARY KEY"
                else:
                    col += " NOT NULL" if f.required else ""
                    col += " UNIQUE" if f.unique else ""
                    if f.name in refs:
                        col += f" REFERENCES {ident(refs[f.name])} ({ident(schema.entity(refs[f.name]).key)})"
                cols.append(col)
            self._q(f"CREATE TABLE {ident(e.name)} ({', '.join(cols)})")
            self._keys()[e.name] = e.key
            for fld in e.indexes:
                self._q(f"CREATE INDEX {ident(f'{e.name}_{fld}_idx')} ON {ident(e.name)} ({ident(fld)})")

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        cols = list(row)
        sql = f"INSERT INTO {ident(entity)} ({', '.join(ident(c) for c in cols)}) VALUES ({', '.join('$' + str(i + 1) for i in range(len(cols)))})"
        try:
            self._q(sql, [row[c] for c in cols])
        except RuntimeError as e:
            if str(e).startswith(REJECT_ERRORS):
                raise Rejected(str(e)) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        # Arrow batches (INSERT ... BY NAME SELECT), one statement each.
        if not rows:
            return 0
        names = list(rows[0])
        n = 0
        for chunk in batched(rows, batch_size):
            n += self._call("insert", ident(entity), {c: [r.get(c) for r in chunk] for c in names}, 0)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        # A probe adapter never declared the schema; the suite's entities are keyed by "id".
        k = self._keys().get(entity, "id")
        names, rows = self._call("sql_cols", f"SELECT * FROM {ident(entity)} WHERE {ident(k)} = $1", [key])
        return dict(zip(names, rows[0])) if rows else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        k = self._keys().get(entity, "id")
        for chunk in batched(list(keys), 5_000):
            self._q(f"DELETE FROM {ident(entity)} WHERE list_contains($1::BIGINT[], {ident(k)})", [[int(x) for x in chunk]])

    def describe_clean(self) -> SchemaFacts:
        import json

        # The documented metadata functions (docs: DuckDB_% Metadata Functions):
        # duckdb_columns, duckdb_constraints (PRIMARY KEY, UNIQUE, FOREIGN KEY
        # with referenced_table) and duckdb_indexes (CREATE INDEX indexes only).
        cols = self._q("SELECT table_name, column_name, data_type, is_nullable FROM duckdb_columns() WHERE schema_name = 'main' AND NOT internal ORDER BY table_name, column_index")
        cons = self._q(
            "SELECT constraint_type, table_name, constraint_column_names, referenced_table FROM duckdb_constraints() "
            "WHERE schema_name = 'main' AND constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY') ORDER BY table_name, constraint_index"
        )
        idx = self._q("SELECT table_name, index_name, expressions FROM duckdb_indexes() WHERE schema_name = 'main' ORDER BY table_name, index_name")
        raw = "\n".join(json.dumps(part, default=str) for part in (cols, cons, idx))
        idx_cols = [(t, n, index_expressions(x)) for t, n, x in idx]
        return SchemaFacts(facts=sql_facts(cols, cons, idx_cols, FIELD_TYPE), raw_bytes=len(raw.encode()), round_trips=3, raw_sample=raw)

    def _alter(self, table: str, statements: list[str], rename: Optional[tuple[str, str]] = None) -> Support:
        """ALTER TABLE as DuckDB 2.0 documents it for a table with an index:
        renaming or retyping a column and SET NOT NULL fail with a Dependency
        Error while a CREATE INDEX index exists, so "drop the index, alter the
        table, and then recreate the index" (docs: ALTER TABLE, warning under
        ADD / DROP CONSTRAINT), in one transaction. Indexes that back
        constraints do not block it."""
        idx = self._q("SELECT index_name, is_unique, expressions FROM duckdb_indexes() WHERE schema_name = 'main' AND table_name = $1", [table])
        if not idx:
            for st in statements:
                self._q(st)
            return Support.BUILTIN
        self._q("BEGIN TRANSACTION")
        try:
            for name, _, _ in idx:
                self._q(f"DROP INDEX {ident(name)}")
            for st in statements:
                self._q(st)
            for name, unique, expr in idx:
                cols = [rename[1] if rename and c == rename[0] else c for c in index_expressions(expr)]
                self._q(f"CREATE {'UNIQUE ' if unique else ''}INDEX {ident(name)} ON {ident(table)} ({', '.join(ident(c) for c in cols)})")
            self._q("COMMIT")
        except Exception:
            self._q("ROLLBACK")
            raise
        return Support.BUILTIN

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        t = COLUMN_TYPES[new_type]
        return self._alter(entity, [f"ALTER TABLE {ident(entity)} ALTER COLUMN {ident(field)} SET DATA TYPE {t} USING {ident(field)}::{t}"])

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        return self._alter(entity, [f"ALTER TABLE {ident(entity)} RENAME COLUMN {ident(old)} TO {ident(new)}"], rename=(old, new))

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # ADD COLUMN ... DEFAULT fills existing rows; NOT NULL is its own
        # ALTER COLUMN ... SET NOT NULL (docs: ALTER TABLE).
        return self._alter(entity, [
            f"ALTER TABLE {ident(entity)} ADD COLUMN {ident(field.name)} {COLUMN_TYPES[field.type]} DEFAULT {_lit(field.default)}",
            f"ALTER TABLE {ident(entity)} ALTER COLUMN {ident(field.name)} SET NOT NULL",
        ])

    def create_index(self, entity: str, field: str) -> None:
        # An ART index (docs: Indexes); the statement returns once it is built.
        self._q(f"CREATE INDEX {ident(f'{entity}_{field}_idx')} ON {ident(entity)} ({ident(field)})")

    def index_usable(self, entity: str, field: str) -> bool:
        rows = self._q("SELECT count(*) FROM duckdb_indexes() WHERE schema_name = 'main' AND index_name = $1", [f"{entity}_{field}_idx"])
        return bool(rows and rows[0][0])

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        import json

        self._q(f"CREATE TABLE IF NOT EXISTS {ident(label)} (doc JSON)")
        n = 0
        for chunk in batched(docs, batch_size):
            n += self._call("insert", ident(label), {"doc": [json.dumps(d) for d in chunk]}, 0)
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        self._q(f"CREATE TABLE IF NOT EXISTS {ident(table)} ({', '.join(f'{ident(c)} {COLUMN_TYPES[t]}' for c, t in columns.items())})")

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        names = list(rows[0])
        if len(rows) == 1:
            self._q(f"INSERT INTO {ident(table)} ({', '.join(ident(c) for c in names)}) VALUES ({', '.join('$' + str(i + 1) for i in range(len(names)))})", [rows[0][c] for c in names])
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            n += self._call("insert", ident(table), {c: [r[c] for r in chunk] for c in names}, 0)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        self.create_table(table, columns)
        self._q(f"COPY {ident(table)} FROM {_lit(os.path.abspath(path))} (HEADER)")
        return self.count(table)

    def count(self, table: str) -> int:
        exists = self._q("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name = $1", [table])[0][0]
        return int(self._q(f"SELECT count(*) FROM {ident(table)}")[0][0]) if exists else 0

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        sel = [ident(g) for g in q.group_by]
        for name, (fn, fld) in q.aggs.items():
            if fn == "count_distinct":
                sel.append(f"count(DISTINCT {ident(fld)}) AS {ident(name)}")
            elif fn in AGG_FN:
                sel.append(f"{AGG_FN[fn]}({'*' if fld is None else ident(fld)}) AS {ident(name)}")
            else:
                raise NotSupported(fn)
        sql = f"SELECT {', '.join(sel)} FROM {ident(q.table)} WHERE {sql_filter(q.filter)}"
        if q.group_by:
            sql += " GROUP BY " + ", ".join(ident(g) for g in q.group_by)
        names, rows = self._call("sql_cols", sql, None)
        return [dict(zip(names, r)) for r in rows]

    # traversals (recursive CTEs over node and edge tables) ---------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        cols = [c for c in nodes[0] if c != "node_id"]
        kinds = {c: ("BIGINT" if isinstance(nodes[0][c], int) and not isinstance(nodes[0][c], bool) else "DOUBLE" if isinstance(nodes[0][c], float) else "BOOLEAN" if isinstance(nodes[0][c], bool) else "VARCHAR") for c in cols}
        self._q(f"CREATE TABLE {ident(spec.node_label)} (node_id BIGINT PRIMARY KEY, {', '.join(f'{ident(c)} {t}' for c, t in kinds.items())})")
        self._q(f"CREATE TABLE {ident(spec.edge_type)} (src BIGINT, dst BIGINT)")
        for chunk in batched(nodes, 50_000):
            self._call("insert", ident(spec.node_label), {"node_id": [n["node_id"] for n in chunk], **{c: [n.get(c) for n in chunk] for c in cols}}, 0)
        pairs = [(a, b) for a, b in edges] + ([] if spec.directed else [(b, a) for a, b in edges])
        for chunk in batched(pairs, 200_000):
            self._call("insert", ident(spec.edge_type), {"src": [a for a, _ in chunk], "dst": [b for _, b in chunk]}, 0)
        self._q(f"CREATE INDEX {ident(spec.edge_type + '_src')} ON {ident(spec.edge_type)} (src)")
        self._q("CHECKPOINT")

    def _reach_sql(self, spec: GraphSpec, hops: int) -> str:
        e = ident(spec.edge_type)
        # Walks up to `hops` steps; UNION drops repeated (node, depth) rows, and
        # the smallest depth at which a node appears is its distance.
        return (
            f"WITH RECURSIVE r(id, d) AS ("
            f"SELECT dst, 1 FROM {e} WHERE src = $1 "
            f"UNION SELECT e.dst, r.d + 1 FROM r JOIN {e} e ON e.src = r.id WHERE r.d < {int(hops)}) "
        )

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        rows = self._q(self._reach_sql(spec, hops) + "SELECT id FROM r WHERE id <> $1", [int(node_id)])
        return {int(r[0]) for r in rows}

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        n = ident(spec.node_label)
        rows = self._q(self._reach_sql(spec, hops) + f"SELECT r.id FROM r JOIN {n} ON {n}.node_id = r.id WHERE r.id <> $1 AND {sql_filter(filter)}", [int(node_id)])
        return {int(r[0]) for r in rows}

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        rows = self._q(self._reach_sql(spec, max_hops) + "SELECT min(d) FROM r WHERE id = $2", [int(a), int(b)])
        return int(rows[0][0]) if rows and rows[0][0] is not None else None
