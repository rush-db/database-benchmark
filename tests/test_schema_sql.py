"""Schema area, series 2-6, for the SQL group: PostgreSQL (pgvector),
SereneDB, DuckDB and ClickHouse. No server: the PostgreSQL-family and
ClickHouse adapters run against a fake connection that records statements
and replays catalog rows; DuckDB runs the real statements in-process through
the worker's own request handler."""

from __future__ import annotations

import importlib.util
import os
from typing import Any

import pytest

from rbench.adapters.base import NotSupported, Rejected, Support
from rbench.datasets import schemas

TRUTH = schemas.truth_facts(schemas.COMMERCE)


# --- PostgreSQL (pgvector) ------------------------------------------------------

class _Cursor:
    def __init__(self, rows=(), names=()):
        self._rows = list(rows)
        self.description = [type("D", (), {"name": n})() for n in names]

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _PgConn:
    """Records every statement; `raise_on` maps a statement prefix to an exception."""

    def __init__(self):
        self.sql: list[tuple[str, Any]] = []
        self.raise_on: dict[str, Exception] = {}
        self.result = _Cursor()

    def execute(self, sql, params=None):
        self.sql.append((sql, params))
        for prefix, exc in self.raise_on.items():
            if sql.startswith(prefix):
                raise exc
        return self.result


def _pg(cls=None):
    from rbench.adapters.pgvector import PgvectorAdapter

    a = (cls or PgvectorAdapter)({})
    a.conn = _PgConn()
    return a


def test_postgres_create_schema_declares_every_rule_and_references_parents_first():
    a = _pg()
    a.create_schema(schemas.COMMERCE)
    ddl = [s for s, _ in a.conn.sql]
    tables = [s.split('"')[1] for s in ddl if s.startswith("CREATE TABLE")]
    for src, tgt in [("Address", "Customer"), ("OrderItem", "Order"), ("OrderItem", "Product"), ("Review", "Customer")]:
        assert tables.index(tgt) < tables.index(src)
    cust = next(s for s in ddl if s.startswith('CREATE TABLE "Customer"'))
    assert '"id" bigint PRIMARY KEY' in cust and '"email" text NOT NULL UNIQUE' in cust and '"city" text,' in cust
    item = next(s for s in ddl if s.startswith('CREATE TABLE "OrderItem"'))
    assert '"order_id" bigint NOT NULL REFERENCES "Order" ("id")' in item
    prod = next(s for s in ddl if s.startswith('CREATE TABLE "Product"'))
    assert '"price" double precision NOT NULL' in prod and '"in_stock" boolean' in prod
    assert 'CREATE INDEX "Customer_city_idx" ON "Customer" ("city")' in ddl
    # every rule is served: no NotSupported for any of them
    for rule in ("type", "required", "unique"):
        _pg().create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))


def test_postgres_schema_violations_become_rejected_and_other_errors_propagate():
    import psycopg

    a = _pg()
    for exc in (psycopg.errors.UniqueViolation("dup"), psycopg.errors.NotNullViolation("null"),
                psycopg.errors.InvalidTextRepresentation("bad int"), psycopg.errors.ForeignKeyViolation("fk")):
        a.conn.raise_on = {"INSERT": exc}
        with pytest.raises(Rejected):
            a.insert_record("Account", {"id": 1, "age": "thirty-0", "email": "x"})
    a.conn.raise_on = {"INSERT": psycopg.errors.QueryCanceled("timeout")}
    with pytest.raises(psycopg.errors.QueryCanceled):
        a.insert_record("Account", {"id": 1})
    a.conn.raise_on = {"INSERT": psycopg.OperationalError("connection lost")}
    with pytest.raises(psycopg.OperationalError):
        a.insert_record("Account", {"id": 1})
    # the insert names only the given columns, so a missing field hits NOT NULL
    a.conn.raise_on = {}
    a.insert_record("Account", {"id": 2, "age": 3})
    assert a.conn.sql[-1] == ('INSERT INTO "Account" ("id", "age") VALUES (%s, %s)', [2, 3])


def _pg_catalog() -> tuple[list, list, list]:
    """Representative rows for the three describe_clean queries on PostgreSQL 18
    after create_schema(COMMERCE), written from the catalog definitions
    (information_schema.columns: data_type and is_nullable YES/NO;
    pg_constraint.contype p/u/f with conkey resolved to names and confrelid to
    the referenced table; pg_index rows of indexes backing no constraint)."""
    pg_type = {"int": "bigint", "float": "double precision", "str": "text", "bool": "boolean"}
    cols, cons, idx = [], [], []
    for e in schemas.COMMERCE.entities:
        for f in e.fields:
            cols.append((e.name, f.name, pg_type[f.type], "NO" if f.required else "YES"))
            if f.name == e.key:
                cons.append(("p", e.name, [f.name], None))
            elif f.unique:
                cons.append(("u", e.name, [f.name], None))
        idx += [(e.name, f"{e.name}_{fld}_idx", [fld]) for fld in e.indexes]
    cons += [("f", r.source, [r.field], r.target) for r in schemas.COMMERCE.relations]
    return cols, cons, idx


def test_postgres_describe_clean_reads_only_the_catalog():
    a = _pg()
    cols, cons, idx = _pg_catalog()
    replies = iter([cols, cons, idx])
    queries = []
    a.rows = lambda sql, params=None: (queries.append(sql), next(replies))[1]
    d = a.describe_clean()
    assert d.facts == TRUTH
    assert d.round_trips == 3 and d.raw_bytes == len(d.raw_sample.encode()) and "Customer" in d.raw_sample
    assert "information_schema.columns" in queries[0] and "pg_constraint" in queries[1] and "pg_index" in queries[2]
    # nothing is copied from a declared schema: an empty catalog gives no facts
    replies = iter([[], [], []])
    assert a.describe_clean().facts == set()


def test_postgres_changes_and_index_statements():
    a = _pg()
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN
    a.create_index("Member", "city")
    ddl = [s for s, _ in a.conn.sql]
    assert ddl == [
        'ALTER TABLE "Member" ALTER COLUMN "signup_year" TYPE text USING "signup_year"::text',
        'ALTER TABLE "Member" RENAME COLUMN "city" TO "town"',
        "ALTER TABLE \"Member\" ADD COLUMN \"tier\" text NOT NULL DEFAULT 'basic'",
        'CREATE INDEX CONCURRENTLY "Member_city_idx" ON "Member" ("city")',
    ]
    a.rows = lambda sql, params=None: [(True,)] if params == ["rbench", "Member_city_idx"] else []
    assert a.index_usable("Member", "city") and not a.index_usable("Member", "name")


def test_postgres_read_record_and_copy_load():
    a = _pg()
    a.conn.result = _Cursor([(7, "member 7", "Oslo", "2019")], ["id", "name", "town", "signup_year"])
    assert a.read_record("Member", 7) == {"id": 7, "name": "member 7", "town": "Oslo", "signup_year": "2019"}
    assert a.conn.sql[-1] == ('SELECT * FROM "Member" WHERE "id" = %s', [7])


def test_postgres_family_members_out_of_scope_keep_their_support():
    from rbench.adapters.age import AGEAdapter
    from rbench.adapters.paradedb import ParadeDBAdapter

    for cls in (ParadeDBAdapter, AGEAdapter):
        assert not any(k.startswith("schema.enforce") for k in cls.support)


# --- SereneDB -----------------------------------------------------------------------

def test_serenedb_dialect_statements():
    from rbench.adapters.serenedb import SereneDBAdapter

    a = _pg(SereneDBAdapter)
    a.create_schema(schemas.POPULATED)
    a.add_required_field("Member", schemas.NEW_REQUIRED)
    a.create_index("Member", "city")
    a.change_type("Member", "signup_year", "str")
    ddl = [s for s, _ in a.conn.sql]
    assert ddl[0] == 'CREATE TABLE "Member" ("id" BIGINT PRIMARY KEY, "name" TEXT NOT NULL, "city" TEXT, "signup_year" BIGINT)'
    # ADD COLUMN takes no inline NOT NULL in SereneDB, and CONCURRENTLY does not parse
    assert ddl[1:3] == ["ALTER TABLE \"Member\" ADD COLUMN \"tier\" TEXT DEFAULT 'basic'", 'ALTER TABLE "Member" ALTER COLUMN "tier" SET NOT NULL']
    assert ddl[3] == 'CREATE INDEX "Member_city_idx" ON "Member" ("city")'
    assert ddl[4] == 'ALTER TABLE "Member" ALTER COLUMN "signup_year" TYPE TEXT USING "signup_year"::TEXT'


def test_serenedb_rejects_by_sqlstate():
    import psycopg

    from rbench.adapters.serenedb import SereneDBAdapter

    a = _pg(SereneDBAdapter)
    # SereneDB maps a native constraint error to class 23 (a generic 23000 when
    # it cannot tell the kind) and a failed cast to 22P02.
    for exc in (psycopg.errors.IntegrityConstraintViolation("constraint"), psycopg.errors.UniqueViolation("dup"), psycopg.errors.InvalidTextRepresentation("cast")):
        a.conn.raise_on = {"INSERT": exc}
        with pytest.raises(Rejected):
            a.insert_record("Account", {"id": 1})
    a.conn.raise_on = {"INSERT": psycopg.errors.InternalError_("boom")}
    with pytest.raises(psycopg.errors.InternalError_):
        a.insert_record("Account", {"id": 1})


def test_serenedb_describe_clean_from_sdb_functions():
    from rbench.adapters.serenedb import SereneDBAdapter, index_columns

    # Representative sdb_* rows: the column sets and value forms of the
    # metadata-functions page at v26.11.2 (is_nullable a BOOLEAN, constraint
    # types spelled out, constraint_column_names a VARCHAR[], sdb_indexes.sql
    # the CREATE INDEX text with `expressions` always NULL).
    sdb_type = {"int": "BIGINT", "float": "DOUBLE", "str": "VARCHAR", "bool": "BOOLEAN"}
    cols, cons, idx = [], [], []
    for e in schemas.COMMERCE.entities:
        for f in e.fields:
            cols.append((e.name, f.name, sdb_type[f.type], not f.required))
            if f.name == e.key:
                cons.append(("PRIMARY KEY", e.name, [f.name], None))
            elif f.unique:
                cons.append(("UNIQUE", e.name, [f.name], None))
        idx += [(e.name, f"{e.name}_{fld}_idx", f'CREATE INDEX "{e.name}_{fld}_idx" ON rbench."{e.name}"({fld});') for fld in e.indexes]
    cons += [("FOREIGN KEY", r.source, [r.field], r.target) for r in schemas.COMMERCE.relations]
    a = _pg(SereneDBAdapter)
    replies, queries = iter([cols, cons, idx]), []
    a.rows = lambda sql, params=None: (queries.append(sql), next(replies))[1]
    assert a.describe_clean().facts == TRUTH
    assert "sdb_columns()" in queries[0] and "sdb_constraints()" in queries[1] and "sdb_indexes()" in queries[2]
    assert index_columns("CREATE INDEX i ON t(a, b);") == ["a", "b"] and index_columns("") == []


# --- DuckDB (real statements, in-process) -------------------------------------------

def _duck():
    import duckdb

    from rbench.adapters.duckdb import DuckDBAdapter

    path = os.path.join(os.path.dirname(__file__), "..", "rbench", "adapters", "_duckdb_worker.py")
    spec = importlib.util.spec_from_file_location("_duckdb_worker_t", path)
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    db = duckdb.connect(":memory:")
    a, b = DuckDBAdapter({}), DuckDBAdapter({})

    def caller(cur):
        def call(op, *args):
            try:
                return worker.handle(cur, op, args)
            except Exception as e:  # noqa: BLE001 - as the worker reports it
                raise RuntimeError(f"{type(e).__name__}: {e}") from e
        return call

    a._call, b._call = caller(db.cursor()), caller(db.cursor())  # two connections, as the probes use
    return a, b


def test_duckdb_enforces_each_rule_with_its_error_class():
    a, _ = _duck()
    valid = schemas.account_rows(20)
    for rule in ("type", "required", "unique"):
        a.reset()
        a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
        assert a.insert_records("Account", valid, batch_size=7) == 20
        for row in schemas.violating_rows(rule, 5, start=20, existing=valid):
            with pytest.raises(Rejected):
                a.insert_record("Account", row)
        a.insert_record("Account", schemas.account_rows(1, start=99)[0])
    with pytest.raises(RuntimeError):  # not a schema violation: propagates
        a.insert_record("NoSuchTable", {"id": 1})


def test_duckdb_describe_clean_matches_truth_from_metadata_functions():
    a, _ = _duck()
    a.reset()
    a.create_schema(schemas.COMMERCE)
    rows = schemas.commerce_rows(200)
    for e in schemas.COMMERCE.entities:
        a.insert_records(e.name, rows[e.name], batch_size=50)
    d = a.describe_clean()
    assert d.facts == TRUTH, (TRUTH - d.facts, d.facts - TRUTH)
    assert d.round_trips == 3 and "FOREIGN KEY" in d.raw_sample
    a.reset()  # tables referenced by foreign keys are dropped in rounds
    assert a.describe_clean().facts == set()


def test_duckdb_changes_with_an_index_present_and_a_second_connection():
    a, probe = _duck()
    a.reset()
    a.create_schema(schemas.POPULATED)
    a.insert_records("Member", schemas.member_rows(3000), batch_size=1000)
    a.create_index("Member", "city")
    assert a.index_usable("Member", "city") and not a.index_usable("Member", "town")
    want = schemas.member_rows(3000)[42]
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN
    got = probe.read_record("Member", 42)
    assert got == {"id": 42, "name": want["name"], "town": want["city"], "signup_year": str(want["signup_year"]), "tier": "basic"}
    probe.insert_record("Member", {"id": 10**9, "name": "probe"})
    assert probe.read_record("Member", 10**9)["tier"] == "basic"
    # the index was recreated on the renamed column
    assert a._q("SELECT expressions FROM duckdb_indexes() WHERE index_name = 'Member_city_idx'") == [("[town]",)]
    with pytest.raises(Rejected):
        probe.insert_record("Member", {"id": 10**9 + 1, "name": "p", "tier": None})
    assert probe.read_record("Member", -5) is None


# --- ClickHouse ------------------------------------------------------------------

class _ChClient:
    def __init__(self):
        self.commands: list[tuple[str, Any]] = []
        self.inserts: list[tuple] = []
        self.insert_error: Exception | None = None

    def command(self, sql, settings=None):
        self.commands.append((sql, settings))

    def raw_insert(self, table, column_names, insert_block, fmt):
        self.inserts.append((table, column_names, insert_block, fmt))
        if self.insert_error:
            raise self.insert_error


def _ch():
    from rbench.adapters.clickhouse import ClickHouseAdapter

    a = ClickHouseAdapter({})
    a.c = _ChClient()
    return a


def test_clickhouse_required_is_a_check_on_a_nullable_column_and_unique_is_not_supported():
    a = _ch()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("required",))
    ddl = a.c.commands[0][0]
    assert ddl == (
        "CREATE TABLE `rbench`.`Account` (`id` Int64, `age` Nullable(Int64), `email` Nullable(String), `name` Nullable(String), "
        "CONSTRAINT `email_required` CHECK isNotNull(`email`)) ENGINE = MergeTree ORDER BY `id`"
    )
    with pytest.raises(NotSupported, match="unique"):
        _ch().create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))
    a = _ch()
    a.create_schema(schemas.COMMERCE)
    cust = next(s for s, _ in a.c.commands if "`Customer`" in s)
    assert "INDEX `Customer_city_idx` `city` TYPE set(0) GRANULARITY 1" in cust


def test_clickhouse_rejects_by_server_error_code():
    a = _ch()
    a.insert_record("Account", {"id": 1, "name": "n"})
    assert a.c.inserts[-1] == ("`rbench`.`Account`", ["id", "name"], b'{"id": 1, "name": "n"}', "JSONEachRow")
    for msg in ("Code: 469. DB::Exception: Constraint `email_required` for table rbench.Account (...) is violated at row 1. (VIOLATED_CONSTRAINT)",
                "Code: 27. DB::Exception: Cannot parse input: expected ',' before: 'thirty-0'. (CANNOT_PARSE_INPUT_ASSERTION_FAILED)",
                "Code: 72. DB::Exception: Cannot parse number. (CANNOT_PARSE_NUMBER)"):
        a.c.insert_error = Exception(msg)
        with pytest.raises(Rejected):
            a.insert_record("Account", {"id": 2})
    a.c.insert_error = Exception("Code: 241. DB::Exception: Memory limit exceeded. (MEMORY_LIMIT_EXCEEDED)")
    with pytest.raises(Exception, match="241"):
        a.insert_record("Account", {"id": 3})


def test_clickhouse_describe_clean_from_system_tables():
    from rbench.adapters.clickhouse import COLUMN_TYPES

    # Representative rows: system.columns (type, is_in_primary_key),
    # system.data_skipping_indices (Explicit only, expr the column) and
    # system.constraints (type CHECK, expression as stored) after
    # create_schema(COMMERCE), per the 26.10 system-table pages.
    cols, idx, cons = [], [], []
    for e in schemas.COMMERCE.entities:
        for f in e.fields:
            t = COLUMN_TYPES[f.type]
            cols.append((e.name, f.name, t if f.name == e.key else f"Nullable({t})", int(f.name == e.key)))
            if f.required and f.name != e.key:
                cons.append((e.name, f"{f.name}_required", "CHECK", f"isNotNull({f.name})"))
        idx += [(e.name, f"{e.name}_{fld}_idx", fld) for fld in e.indexes]
    a = _ch()
    replies, queries = iter([cols, idx, cons]), []
    a._rows = lambda sql, settings=None: (queries.append(sql), next(replies))[1]
    got = a.describe_clean().facts
    # no unique constraints and no foreign keys exist in ClickHouse: those facts are missed, nothing else
    missed = {f for f in TRUTH if f[0] in ("unique", "relation")}
    assert got == TRUTH - missed
    assert "system.columns" in queries[0] and "data_skipping_indices" in queries[1] and "system.constraints" in queries[2]


def test_clickhouse_changes_wait_for_system_mutations():
    a = _ch()
    pending = [[("0000000001", "MODIFY COLUMN signup_year", "")], [("0000000001", "MODIFY COLUMN signup_year", "")], []]
    polls = []
    a._rows = lambda sql, settings=None: (polls.append(sql), pending.pop(0) if pending else [])[1]
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    assert a.c.commands[-1] == ("ALTER TABLE `rbench`.`Member` MODIFY COLUMN `signup_year` Nullable(String)", {"alter_sync": 0})
    assert len(polls) == 3 and all("system.mutations" in p and "NOT is_done" in p for p in polls)
    a._rows = lambda sql, settings=None: [("0000000002", "MODIFY COLUMN x", "Cannot parse")]
    with pytest.raises(RuntimeError, match="Cannot parse"):
        a.change_type("Member", "signup_year", "str")
    a._rows = lambda sql, settings=None: []
    a.rename_field("Member", "city", "town")
    a.add_required_field("Member", schemas.NEW_REQUIRED)
    assert a.c.commands[-2][0] == "ALTER TABLE `rbench`.`Member` RENAME COLUMN `city` TO `town`"
    assert a.c.commands[-1][0] == ("ALTER TABLE `rbench`.`Member` ADD COLUMN `tier` Nullable(String) DEFAULT 'basic', "
                                   "ADD CONSTRAINT `tier_required` CHECK isNotNull(`tier`)")


def test_clickhouse_index_is_usable_once_materialize_index_is_done():
    a = _ch()
    a._rows = lambda sql, settings=None: [("Nullable(String)",)]
    a.create_index("Member", "city")
    assert [s for s, _ in a.c.commands] == [
        "ALTER TABLE `rbench`.`Member` ADD INDEX `Member_city_idx` `city` TYPE set(0) GRANULARITY 1",
        "ALTER TABLE `rbench`.`Member` MATERIALIZE INDEX `Member_city_idx`",
    ]
    state = {"pending": 1, "fail": ""}
    a._rows = lambda sql, settings=None: [(state["pending"], state["fail"])] if "system.mutations" in sql else [(1,)]
    assert not a.index_usable("Member", "city")
    state["pending"] = 0
    assert a.index_usable("Member", "city")
    state.update(pending=1, fail="Memory limit exceeded")
    with pytest.raises(RuntimeError):
        a.index_usable("Member", "city")
