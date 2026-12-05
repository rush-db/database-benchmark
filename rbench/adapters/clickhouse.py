"""ClickHouse (single server, MergeTree tables) over HTTP with the official
``clickhouse-connect`` client.

ClickHouse is a column-oriented OLAP engine, not a search engine; it is here
because applications use it for vector search over analytical data. Vectors
are ``Array(Float32)`` columns; the approximate series use the
``vector_similarity`` (HNSW) skip index, the exact series a table without it.
The text index (GA since 26.2) filters on tokens but does not rank, so the
text and hybrid areas are not supported. Every route is described in
systems/clickhouse/TUNING.md.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import time
from typing import Any, Optional, Sequence

from .base import (
    Adapter,
    AggQuery,
    FieldDef,
    Filter,
    NotSupported,
    Rejected,
    SchemaDef,
    SchemaDescription,
    SchemaFacts,
    Support,
    VectorCollectionSpec,
    VectorItem,
    VectorSeries,
    batched,
    settle_s,
)

COLUMN_TYPES = {"int": "Int64", "float": "Float64", "str": "String", "bool": "Bool"}
# Data-skipping index per payload type for the "indexed" filtering series
SKIP_INDEX = {"int": "set(0)", "float": "minmax", "str": "set(0)", "bool": "set(2)"}
DISTANCE = {"cosine": ("cosineDistance", "ASC"), "l2": ("L2Distance", "ASC"), "dot": ("dotProduct", "DESC")}
AGG_FN = {"count": "count", "sum": "sum", "avg": "avg", "min": "min", "max": "max", "count_distinct": "uniqExact"}
# Server error codes of an INSERT refused for the declared schema
# (src/Common/ErrorCodes.cpp): a CHECK constraint (VIOLATED_CONSTRAINT 469),
# or a value the column's type cannot parse (CANNOT_PARSE_TEXT 6,
# CANNOT_PARSE_INPUT_ASSERTION_FAILED 27, TYPE_MISMATCH 53,
# CANNOT_CONVERT_TYPE 70, CANNOT_PARSE_NUMBER 72, INCORRECT_DATA 117).
REJECT_CODES = {6, 27, 53, 70, 72, 117, 469}
REQUIRED_CHECK = re.compile(r"^\s*isNotNull\(\s*`?([^`()]+?)`?\s*\)\s*$")


def error_code(e: BaseException) -> Optional[int]:
    """The server's error code from a clickhouse-connect exception ("Code: 469. DB::Exception ...")."""
    code = getattr(e, "code", None)
    if isinstance(code, int):
        return code
    m = re.search(r"Code:\s*(\d+)", str(e))
    return int(m.group(1)) if m else None


def field_type(t: str) -> Optional[str]:
    """A ClickHouse column type -> int | float | str | bool (None for others)."""
    while t.startswith(("Nullable(", "LowCardinality(")):
        t = t[t.index("(") + 1 : -1]
    if t.startswith(("Int", "UInt")):
        return "int"
    if t.startswith(("Float", "Decimal", "BFloat")):
        return "float"
    if t.startswith(("String", "FixedString")):
        return "str"
    return "bool" if t == "Bool" else None


def clickhouse_facts(cols: Sequence[tuple], indexes: Sequence[tuple], constraints: Sequence[tuple]) -> set[tuple]:
    """SchemaFacts from system.columns (table, name, type, is_in_primary_key),
    system.data_skipping_indices (table, name, expr) and system.constraints
    (table, name, type, expression). A required field is a CHECK isNotNull(f)
    constraint; ClickHouse has no unique constraints and no foreign keys, so
    neither fact can appear."""
    facts: set[tuple] = set()
    for table, name, typ, in_pk in cols:
        facts |= {("entity", table), ("field", table, name)}
        if (t := field_type(typ)) is not None:
            facts.add(("type", table, name, t))
        if in_pk:
            facts.add(("key", table, name))
    keys = {(t, n) for t, n, _, pk in cols if pk}
    for table, _, ctype, expr in constraints:
        m = REQUIRED_CHECK.match(expr or "")
        if str(ctype) == "CHECK" and m and (table, m.group(1)) not in keys:
            facts.add(("required", table, m.group(1)))
    for table, _, expr in indexes:
        col = (expr or "").strip().strip("`")
        if re.fullmatch(r"\w+", col):
            facts.add(("index", table, col))
    return facts


def literal(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def sql_filter(f: Optional[Filter]) -> str:
    """Portable filter -> SQL predicate ("1" when there is none)."""
    if f is None:
        return "1"
    op = f[0]
    if op == "and":
        return "(" + " AND ".join(sql_filter(sub) for sub in f[1:]) + ")"
    col = ident(f[1])
    if op == "eq":
        return f"{col} = {literal(f[2])}"
    if op == "in":
        return f"{col} IN (" + ", ".join(literal(v) for v in f[2]) + ")"
    if op == "range":
        parts = []
        if f[2] is not None:
            parts.append(f"{col} >= {literal(f[2])}")
        if f[3] is not None:
            parts.append(f"{col} < {literal(f[3])}")
        return "(" + " AND ".join(parts) + ")" if parts else "1"
    raise ValueError(op)


def canonical(t: str) -> str:
    """A ClickHouse type name -> the suite's canonical type name."""
    while t.startswith(("Nullable(", "LowCardinality(")):
        t = t[t.index("(") + 1 : -1]
    if t.startswith(("Int", "UInt", "Float", "Decimal", "BFloat")):
        return "number"
    if t.startswith(("String", "FixedString", "Date", "UUID", "Enum")):
        return "string"
    if t == "Bool":
        return "boolean"
    if t.startswith("Array"):
        return "array"
    if t.startswith(("JSON", "Tuple", "Map", "Object")):
        return "object"
    return t


class ClickHouseAdapter(Adapter):
    name = "clickhouse"
    durability = "C"  # fsync_after_insert 0 (default): an acknowledged part is written but not fsynced
    filter_strategy = "WHERE + ORDER BY distance LIMIT k; vector_search_filter_strategy 'auto' (the default; post-filtering on the index's candidates)"
    schema_method = "system.columns for typed tables; distinctJSONPathsAndTypes(doc) over a JSON column for documents"
    json_modelling = "one row per customer in a JSON column (paths and types inferred per value; drifting types are kept side by side)"
    csv_route = "clickhouse-client INSERT ... FORMAT CSVWithNames inside the server container, reading /bench-data"
    add_field_note = "JSON column: a new path is stored on first write (no ALTER)"
    noop_route = "SELECT 1 (clickhouse-connect, HTTP)"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # schema-first series: typed columns reject unparsable values; required
        # = Nullable column + CHECK isNotNull (a CHECK constraint); no unique
        # constraint exists; system.* tables describe; ADD + MATERIALIZE INDEX
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.BUILTIN,  # uniqExact
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.c = None
        self.db = endpoint.get("database", "rbench")

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        import clickhouse_connect

        self.c = clickhouse_connect.get_client(
            host=self.endpoint.get("host", "127.0.0.1"),
            port=int(self.endpoint.get("port", 18123)),
            username=self.endpoint.get("user", "default"),
            password=self.endpoint.get("password", "rbench-password"),
            send_receive_timeout=settle_s(),
        )
        self.c.command(f"CREATE DATABASE IF NOT EXISTS {ident(self.db)}")

    def close(self) -> None:
        if self.c is not None:
            self.c.close()

    def noop(self) -> None:
        self.c.command("SELECT 1")

    def server_version(self) -> str:
        return str(self.c.command("SELECT version()"))

    def reset(self) -> None:
        self.c.command(f"DROP DATABASE IF EXISTS {ident(self.db)} SYNC")
        self.c.command(f"CREATE DATABASE {ident(self.db)}")

    def _t(self, name: str) -> str:
        return f"{ident(self.db)}.{ident(name)}"

    def _rows(self, sql: str, settings: Optional[dict[str, Any]] = None) -> list[tuple]:
        return self.c.query(sql, settings=settings or {}).result_rows

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Exact: a full scan ORDER BY distance (no vector index). HNSW at the
        # documented defaults (bf16 quantization, 32 connections per layer,
        # candidate list 128 at build); the search breadth is
        # hnsw_candidate_list_size_for_search (default 256). A full-precision
        # (f32) series is placed separately from the default bf16 one.
        sweep = [{"hnsw_candidate_list_size_for_search": ef} for ef in ef_sweep]
        return [
            VectorSeries("exact (ORDER BY distance, no vector index)", "flat", {}, [{}], exact=True),
            VectorSeries("vector_similarity hnsw (defaults: bf16, M=32, ef_construction=128)", "hnsw", {}, sweep, quantization="bf16"),
            VectorSeries("vector_similarity hnsw f32 (M=32, ef_construction=128)", "hnsw", {"quantization": "f32"}, sweep),
        ]

    def filter_routes(self) -> list[tuple[str, dict[str, Any], Support]]:
        # The documented alternative for selective filters: evaluate the WHERE
        # first, then a brute-force distance sort over the matches.
        return [("vector_search_filter_strategy=prefilter", {"vector_search_filter_strategy": "prefilter"}, Support.BUILTIN)]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        cols = ["doc_id UInt32", "embedding Array(Float32)"] + [f"{ident(f)} {COLUMN_TYPES[k]}" for f, k in spec.payload_fields.items()]
        if spec.index == "hnsw":
            fn = DISTANCE[spec.metric][0]
            args = ["'hnsw'", f"'{fn}'", str(int(spec.dims))]
            if spec.index_params.get("quantization"):
                args += [f"'{spec.index_params['quantization']}'", "0", "0"]  # 0 = the default connections and build candidate list
            cols.append(f"INDEX vec embedding TYPE vector_similarity({', '.join(args)})")
        elif spec.index not in ("flat", "none"):
            raise NotSupported(f"{spec.index} index")
        for f in spec.indexed_payload_fields:
            cols.append(f"INDEX {ident('i_' + f)} {ident(f)} TYPE {SKIP_INDEX[spec.payload_fields[f]]} GRANULARITY 1")
        self.c.command(f"CREATE TABLE {self._t(spec.name)} ({', '.join(cols)}) ENGINE = MergeTree ORDER BY doc_id")

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        names = ["doc_id", "embedding"] + list(spec.payload_fields)
        rows = [[it.doc_id, [float(x) for x in it.vector]] + [it.payload.get(f) for f in spec.payload_fields] for it in items]
        # The vector index is built once, in the final merge (finish_vector_load),
        # not for every small inserted part.
        self.c.insert(self._t(spec.name), rows, column_names=names, settings={"materialize_skip_indexes_on_insert": 0})

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # Merge to one part: each part carries its own HNSW graph, and a query
        # searches every part's graph. The merge builds the skip indexes
        # (materialize_skip_indexes_on_merge, on by default); the statement
        # returns when the merge is done.
        self.c.command(f"OPTIMIZE TABLE {self._t(spec.name)} FINAL", settings={"alter_sync": 2})
        if spec.index == "hnsw":
            parts = self._rows(f"SELECT count() FROM system.parts WHERE database = {literal(self.db)} AND table = {literal(spec.name)} AND active")[0][0]
            self.method_check(parts == 1, f"{parts} active part(s) after OPTIMIZE FINAL (expected 1)")

    def _vector_sql(self, spec, filter: Optional[Filter], k: int) -> str:
        fn, order = DISTANCE[spec.metric]
        where = f" WHERE {sql_filter(filter)}" if filter is not None else ""
        return f"SELECT doc_id FROM {self._t(spec.name)}{where} ORDER BY {fn}(embedding, {{q:Array(Float32)}}) {order} LIMIT {int(k)}"

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        settings: dict[str, Any] = dict(params or {})
        if exact and spec.index == "hnsw":
            settings["use_skip_indexes"] = 0  # the same table, scanned without the vector index
        res = self.c.query(self._vector_sql(spec, filter, k), parameters={"q": [float(x) for x in query]}, settings=settings)
        return [int(r[0]) for r in res.result_rows]

    def filter_query(self, spec, filter, limit) -> list[int]:
        return [int(r[0]) for r in self._rows(f"SELECT doc_id FROM {self._t(spec.name)} WHERE {sql_filter(filter)} LIMIT {int(limit)}")]

    # text & hybrid: the text index has no relevance ranking --------------------
    def create_text_collection(self, spec) -> None:
        raise NotSupported("ranked text search (the text index filters on tokens; there is no BM25 or other relevance score)")

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        raw_parts: list[str] = []
        cols = self._rows(f"SELECT table, name, type FROM system.columns WHERE database = {literal(self.db)} ORDER BY table, position")
        raw_parts.append(json.dumps(cols))
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for table, name, typ in cols:
            if typ.startswith("JSON") and name == "doc":
                paths = self._rows(f"SELECT distinctJSONPathsAndTypes(doc) FROM {self._t(table)}")[0][0]
                trips += 1
                raw_parts.append(json.dumps({"table": table, "paths": paths}))
                fields = labels.setdefault(table, {})
                for path, types in paths.items():
                    top, nested = path.split(".", 1)[0], "." in path
                    fields.setdefault(top, set()).update({"object"} if nested else {canonical(t) for t in types})
            else:
                labels.setdefault(table, {}).setdefault(name, set()).add(canonical(typ))
        raw = "\n".join(raw_parts)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first (schema area, series 2-6) -----------------------------------
    # A MergeTree table per entity, ORDER BY its key. Types are the column
    # types: a value the type cannot parse fails the INSERT. "Required" is a
    # CHECK constraint (CREATE TABLE, "Constraints": checked for every
    # inserted row) on a Nullable column: an omitted or NULL value stays NULL
    # and fails `isNotNull`. A non-Nullable column cannot serve the rule: an
    # omitted value is filled with the type default ('' or 0;
    # input_format_defaults_for_omitted_fields) and an explicit NULL is turned
    # into it as well (input_format_null_as_default), so nothing is rejected.
    # Optional fields are Nullable too, so a missing value reads back as NULL.
    def _keys(self) -> dict[str, str]:
        return self.__dict__.setdefault("_entity_keys", {})

    def _column(self, f: FieldDef, key: str) -> str:
        t = COLUMN_TYPES[f.type]
        return f"{ident(f.name)} {t if f.name == key else f'Nullable({t})'}"

    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        if "unique" in enforce:
            # The primary key is a sort key, not a constraint, and
            # ReplacingMergeTree only collapses duplicates in later merges
            # (docs: "Primary keys", ReplacingMergeTree); nothing rejects a duplicate.
            raise NotSupported("unique: ClickHouse has no unique constraint; the primary key sorts and does not deduplicate on INSERT (docs: MergeTree, Primary Keys and Indexes; ReplacingMergeTree)")
        for e in schema.entities:
            parts = [self._column(f, e.key) for f in e.fields]
            parts += [f"CONSTRAINT {ident(f'{f.name}_required')} CHECK isNotNull({ident(f.name)})" for f in e.fields if f.required and f.name != e.key]
            parts += [f"INDEX {ident(f'{e.name}_{fld}_idx')} {ident(fld)} TYPE {SKIP_INDEX[next(f.type for f in e.fields if f.name == fld)]} GRANULARITY 1" for fld in e.indexes]
            self.c.command(f"CREATE TABLE {self._t(e.name)} ({', '.join(parts)}) ENGINE = MergeTree ORDER BY {ident(e.key)}")
            self._keys()[e.name] = e.key

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        # Sent as JSONEachRow text, so the server (not the client's native
        # encoder) parses each value against the column type; an omitted
        # field takes the column default (NULL for a Nullable column).
        body = json.dumps(row).encode()
        try:
            self.c.raw_insert(self._t(entity), list(row), insert_block=body, fmt="JSONEachRow")
        except Exception as e:  # noqa: BLE001 - only schema violations become Rejected
            if error_code(e) in REJECT_CODES:
                raise Rejected(str(e)) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        if not rows:
            return 0
        names = list(rows[0])
        n = 0
        for chunk in batched(rows, batch_size):
            self.c.insert(self._t(entity), [[r.get(c) for c in names] for r in chunk], column_names=names)
            n += len(chunk)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        k = self._keys().get(entity, "id")  # a probe adapter never declared the schema
        res = self.c.query(f"SELECT * FROM {self._t(entity)} WHERE {ident(k)} = {{k:Int64}} LIMIT 1", parameters={"k": int(key)})
        return dict(zip(res.column_names, res.result_rows[0])) if res.result_rows else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        # A lightweight DELETE (rows masked at once, removed at the next merge).
        k = self._keys().get(entity, "id")
        for chunk in batched(list(keys), 5_000):
            self.c.command(f"DELETE FROM {self._t(entity)} WHERE {ident(k)} IN {{ks:Array(Int64)}}", parameters={"ks": [int(x) for x in chunk]})

    def describe_clean(self) -> SchemaFacts:
        db = literal(self.db)
        cols = self._rows(f"SELECT table, name, type, is_in_primary_key FROM system.columns WHERE database = {db} ORDER BY table, position")
        idx = self._rows(f"SELECT table, name, expr FROM system.data_skipping_indices WHERE database = {db} AND creation = 'Explicit' ORDER BY table, name")
        cons = self._rows(f"SELECT table, name, toString(type), expression FROM system.constraints WHERE database = {db} ORDER BY table, name")
        raw = "\n".join(json.dumps(part, default=str) for part in (cols, idx, cons))
        return SchemaFacts(facts=clickhouse_facts(cols, idx, cons), raw_bytes=len(raw.encode()), round_trips=3, raw_sample=raw)

    def _await_mutations(self, table: str, timeout_s: float | None = None) -> None:
        """Until system.mutations shows every mutation of the table done; a
        failing one raises (docs: system.mutations, is_done / latest_fail_reason)."""
        timeout_s = timeout_s or settle_s()
        t0 = time.monotonic()
        while True:
            pending = self._rows(
                f"SELECT mutation_id, command, latest_fail_reason FROM system.mutations "
                f"WHERE database = {literal(self.db)} AND table = {literal(table)} AND NOT is_done"
            )
            if not pending:
                return
            failed = [p for p in pending if p[2]]
            if failed:
                raise RuntimeError(f"mutation {failed[0][0]} ({failed[0][1]}) failing: {failed[0][2]}")
            if time.monotonic() - t0 > timeout_s:
                raise TimeoutError(f"{len(pending)} mutation(s) on {table} not done after {timeout_s:.0f} s")
            time.sleep(0.05)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # MODIFY COLUMN to another type is a mutation that rewrites the column
        # in every part (docs: ALTER ... COLUMN, MODIFY COLUMN); timed until done.
        self.c.command(f"ALTER TABLE {self._t(entity)} MODIFY COLUMN {ident(field)} Nullable({COLUMN_TYPES[new_type]})", settings={"alter_sync": 0})
        self._await_mutations(entity)
        return Support.BUILTIN

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # Metadata only ("the query is completed almost instantly"); key columns cannot be renamed.
        self.c.command(f"ALTER TABLE {self._t(entity)} RENAME COLUMN {ident(old)} TO {ident(new)}", settings={"alter_sync": 0})
        self._await_mutations(entity)
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # ADD COLUMN with a DEFAULT: existing parts read the default without a
        # rewrite; the CHECK makes it required for new rows (an added
        # constraint is not checked on existing data, which all hold the default).
        t = COLUMN_TYPES[field.type]
        self.c.command(
            f"ALTER TABLE {self._t(entity)} ADD COLUMN {ident(field.name)} Nullable({t}) DEFAULT {literal(field.default)}, "
            f"ADD CONSTRAINT {ident(f'{field.name}_required')} CHECK isNotNull({ident(field.name)})",
            settings={"alter_sync": 0},
        )
        self._await_mutations(entity)
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # ADD INDEX only changes metadata; MATERIALIZE INDEX builds it on the
        # existing parts as a mutation (docs: ALTER ... INDEX). Returns at once;
        # index_usable waits for the mutation.
        name = ident(f"{entity}_{field}_idx")
        typ = self._rows(f"SELECT type FROM system.columns WHERE database = {literal(self.db)} AND table = {literal(entity)} AND name = {literal(field)}")[0][0]
        kind = field_type(typ) or "str"
        self.c.command(f"ALTER TABLE {self._t(entity)} ADD INDEX {name} {ident(field)} TYPE {SKIP_INDEX[kind]} GRANULARITY 1")
        self.c.command(f"ALTER TABLE {self._t(entity)} MATERIALIZE INDEX {name}", settings={"mutations_sync": 0})

    def index_usable(self, entity: str, field: str) -> bool:
        rows = self._rows(
            f"SELECT countIf(NOT is_done), anyIf(latest_fail_reason, NOT is_done AND latest_fail_reason != '') FROM system.mutations "
            f"WHERE database = {literal(self.db)} AND table = {literal(entity)} AND command LIKE {literal('%MATERIALIZE INDEX%' + entity + '_' + field + '_idx%')}"
        )
        pending, fail = rows[0]
        if fail:
            raise RuntimeError(f"MATERIALIZE INDEX failing: {fail}")
        if pending:
            return False
        return bool(self._rows(f"SELECT count() FROM system.data_skipping_indices WHERE database = {literal(self.db)} AND table = {literal(entity)} AND name = {literal(entity + '_' + field + '_idx')}")[0][0])

    # write path ---------------------------------------------------------------
    def _json_table(self, label: str) -> None:
        self.c.command(f"CREATE TABLE IF NOT EXISTS {self._t(label)} (doc JSON) ENGINE = MergeTree ORDER BY tuple()")

    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        self._json_table(label)
        n = 0
        for chunk in batched(docs, batch_size):
            body = "\n".join(json.dumps({"doc": d}) for d in chunk).encode()
            self.c.raw_insert(self._t(label), ["doc"], insert_block=body, fmt="JSONEachRow")
            n += len(chunk)
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        # Sorting key: the low-cardinality grouping columns first, as the
        # primary-key guide recommends for the queries a table serves.
        key = [c for c in ("vendor", "payment", "pickup_hour") if c in columns] or [next(iter(columns))]
        cols = ", ".join(f"{ident(c)} {COLUMN_TYPES[t]}" for c, t in columns.items())
        self.c.command(f"CREATE TABLE IF NOT EXISTS {self._t(table)} ({cols}) ENGINE = MergeTree ORDER BY ({', '.join(ident(k) for k in key)})")
        self._columns = dict(columns)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        names = list(rows[0])
        n = 0
        for chunk in batched(rows, batch_size):
            self.c.insert(self._t(table), [[r[c] for c in names] for r in chunk], column_names=names)
            n += len(chunk)
        return n

    def _server_container(self) -> str:
        project = self.endpoint.get("compose_project", "rbench-clickhouse")
        out = subprocess.run(
            ["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}", "--filter", "label=com.docker.compose.service=clickhouse"],
            capture_output=True, text=True, check=True,
        ).stdout.split()
        if not out:
            raise RuntimeError(f"no running clickhouse container in {project}")
        return out[0]

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        # clickhouse-client next to the server reads the shared, read-only
        # /bench-data mount, so the file never crosses the client connection.
        from ..datasets import data_dir

        rel = os.path.relpath(os.path.abspath(path), os.path.abspath(data_dir()))
        if rel.startswith(".."):
            raise NotSupported("CSV outside the shared /bench-data directory")
        self.create_table(table, columns)
        pw = self.endpoint.get("password", "rbench-password")
        q = f"INSERT INTO {self._t(table)} FORMAT CSVWithNames"
        r = subprocess.run(
            ["docker", "exec", "-i", self._server_container(), "sh", "-c", f"clickhouse-client --password {shlex.quote(pw)} --query {shlex.quote(q)} < {shlex.quote('/bench-data/' + rel)}"],
            capture_output=True, text=True,
        )
        if r.returncode != 0:
            raise RuntimeError(f"clickhouse-client failed: {r.stderr.strip()[-2000:]}")
        with open(path, encoding="utf-8") as fh:
            return sum(1 for _ in fh) - 1

    def count(self, table: str) -> int:
        exists = self._rows(f"SELECT count() FROM system.tables WHERE database = {literal(self.db)} AND name = {literal(table)}")[0][0]
        return int(self._rows(f"SELECT count() FROM {self._t(table)}")[0][0]) if exists else 0

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        sel = [ident(g) for g in q.group_by]
        for name, (fn, fld) in q.aggs.items():
            if fn not in AGG_FN:
                raise NotSupported(fn)
            arg = "" if fld is None else ident(fld)
            sel.append(f"{AGG_FN[fn]}({arg}) AS {ident(name)}")
        sql = f"SELECT {', '.join(sel)} FROM {self._t(q.table)} WHERE {sql_filter(q.filter)}"
        if q.group_by:
            sql += " GROUP BY " + ", ".join(ident(g) for g in q.group_by)
        res = self.c.query(sql)
        return [dict(zip(res.column_names, row)) for row in res.result_rows]
