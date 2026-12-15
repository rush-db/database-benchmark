"""Schema area, series 2-6, for the graph group (Neo4j, Relate, Memgraph,
FalkorDB, LadybugDB): the statements each adapter builds, the mapping of
violation errors to Rejected, fact extraction from introspection responses,
and NotSupported cases. No servers: the Bolt and RESP adapters get a fake
``_run`` that records statements and answers from canned responses.

Where the responses come from:
- Neo4j / Relate: the documented column sets of db.schema.nodeTypeProperties(),
  SHOW CONSTRAINTS and SHOW INDEXES, and db.schema.visualization() as the
  neo4j driver's Record.data() renders it (a relationship becomes
  (start props, type, end props)); Relate's columns from
  relate-executor/src/exec/catalog_show at v1.2.0.
- Memgraph: the SHOW SCHEMA INFO JSON shape of memgraph.com/docs/querying/schema.
- FalkorDB: db.indexes() / db.constraints() columns from
  graph/src/runtime/functions/procedures.rs at v6.0.4.
- LadybugDB: the real engine in-process (ladybug 0.23.1 is embedded), without
  connect(), so no extension is downloaded; skipped when not installed.
"""

from __future__ import annotations

import json
import re

import pytest

from rbench.adapters.base import FieldDef, NotSupported, Rejected, Support
from rbench.adapters.falkordb import FalkorDBAdapter, falkordb_facts
from rbench.adapters.memgraph import MemgraphAdapter, memgraph_facts
from rbench.adapters.neo4j import Neo4jAdapter, neo4j_facts
from rbench.adapters.relate import RelateAdapter
from rbench.datasets import schemas


def fake(cls, answer=None):
    """An adapter whose _run records every statement and answers via `answer(q, params)`."""

    class Fake(cls):
        def __init__(self):
            super().__init__({})
            self.log: list[tuple[str, dict]] = []

        def _run(self, query, params=None):
            self.log.append((query, dict(params or {})))
            return (answer or (lambda q, p: []))(query, params or {})

        def _wait_indexes(self, *a, **k):
            pass

    return Fake()


def stmts(a, pattern=""):
    return [q for q, _ in a.log if re.search(pattern, q)]


# --- Neo4j Community ----------------------------------------------------------

def test_neo4j_community_refuses_type_and_required_and_declares_unique():
    a = fake(Neo4jAdapter)
    for rule in ("type", "required"):
        with pytest.raises(NotSupported, match="Enterprise Edition"):
            a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
    a.log.clear()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))
    cons = stmts(a, "CREATE CONSTRAINT")
    assert "CREATE CONSTRAINT Account_email_unique IF NOT EXISTS FOR (n:Account) REQUIRE n.email IS UNIQUE" in cons
    assert "CREATE CONSTRAINT Account_id_unique IF NOT EXISTS FOR (n:Account) REQUIRE n.id IS UNIQUE" in cons
    assert not [q for q in cons if "NOT NULL" in q or "::" in q or "NODE KEY" in q]  # Enterprise only
    assert a.support["schema.enforce.type"] == Support.NOT_SUPPORTED and a.support["schema.enforce.unique"] == Support.BUILTIN


def test_neo4j_rejected_only_for_constraint_violations():
    from neo4j.exceptions import ClientError, ConstraintError

    a = fake(Neo4jAdapter)

    def boom(exc):
        def run(q, p):
            raise exc
        return run

    a._run = boom(ConstraintError._hydrate_neo4j(code="Neo.ClientError.Schema.ConstraintValidationFailed", message="Node(1) already exists with label `Account` and property `email` = 'user1@example.org'"))
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 1, "email": "user1@example.org"})
    a._run = boom(ClientError._hydrate_neo4j(code="Neo.ClientError.Statement.SyntaxError", message="bad"))
    with pytest.raises(ClientError):
        a.insert_record("Account", {"id": 1})


def test_neo4j_commerce_load_creates_relationships_after_nodes():
    a = fake(Neo4jAdapter)
    a.create_schema(schemas.COMMERCE)
    assert "CREATE INDEX Customer_city IF NOT EXISTS FOR (n:Customer) ON (n.city)" in stmts(a, "CREATE INDEX")
    rows = schemas.commerce_rows(100)
    a.log.clear()
    a.insert_records("Review", rows["Review"], batch_size=500)
    q = [q for q, _ in a.log]
    assert q[0] == "UNWIND $rows AS r CREATE (x:Review) SET x = r"
    assert "MATCH (a:Review {id: r.s}) MATCH (b:Product {id: r.t}) CREATE (a)-[:REVIEWS]->(b)" in q[1]
    assert "CREATE (a)-[:WRITTEN_BY]->(b)" in q[2]
    assert a.log[1][1]["rows"][0] == {"s": rows["Review"][0]["id"], "t": rows["Review"][0]["product_id"]}


def test_neo4j_changes_are_one_batched_statement_each():
    a = fake(Neo4jAdapter)
    a.create_schema(schemas.POPULATED)
    a.log.clear()
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.EMULATED  # filled, not required (Community)
    batched = stmts(a, "IN TRANSACTIONS")
    assert batched == [
        "MATCH (x:Member) WHERE x.signup_year IS NOT NULL AND x.signup_year IS NOT :: STRING CALL (x) { SET x.signup_year = toString(x.signup_year) } IN TRANSACTIONS OF 10000 ROWS",
        "MATCH (x:Member) WHERE x.city IS NOT NULL CALL (x) { SET x.town = x.city, x.city = null } IN TRANSACTIONS OF 10000 ROWS",
        "MATCH (x:Member) WHERE x.tier IS NULL CALL (x) { SET x.tier = $d } IN TRANSACTIONS OF 10000 ROWS",
    ]
    assert [p for q, p in a.log if q == batched[2]] == [{"d": "basic"}]
    assert not stmts(a, "CREATE CONSTRAINT")


def test_neo4j_index_usable_follows_show_indexes_state():
    state = {"s": "POPULATING"}
    a = fake(Neo4jAdapter, lambda q, p: [{"state": state["s"], "failureMessage": ""}] if q.startswith("SHOW INDEXES") else [])
    a.create_index("Member", "city")
    assert stmts(a, "CREATE INDEX") == ["CREATE INDEX Member_city IF NOT EXISTS FOR (n:Member) ON (n.city)"]
    assert not a.index_usable("Member", "city")
    state["s"] = "ONLINE"
    assert a.index_usable("Member", "city")
    assert a.log[-1][1] == {"n": "Member_city"}


NEO4J_PROPS = [
    {"nodeType": ":`Customer`", "nodeLabels": ["Customer"], "propertyName": "id", "propertyTypes": ["Long"], "mandatory": True},
    {"nodeType": ":`Customer`", "nodeLabels": ["Customer"], "propertyName": "email", "propertyTypes": ["String"], "mandatory": True},
    {"nodeType": ":`Customer`", "nodeLabels": ["Customer"], "propertyName": "city", "propertyTypes": ["String"], "mandatory": True},
    {"nodeType": ":`Address`", "nodeLabels": ["Address"], "propertyName": "customer_id", "propertyTypes": ["Long"], "mandatory": True},
    {"nodeType": ":`Product`", "nodeLabels": ["Product"], "propertyName": "price", "propertyTypes": ["Double"], "mandatory": True},
]
NEO4J_CONSTRAINTS = [
    {"id": 4, "name": "Customer_email_unique", "type": "NODE_PROPERTY_UNIQUENESS", "entityType": "NODE", "labelsOrTypes": ["Customer"], "properties": ["email"], "ownedIndex": "Customer_email_unique", "propertyType": None},
    {"id": 2, "name": "Customer_id_unique", "type": "UNIQUENESS", "entityType": "NODE", "labelsOrTypes": ["Customer"], "properties": ["id"], "ownedIndex": "Customer_id_unique", "propertyType": None},
]
NEO4J_INDEXES = [
    {"name": "Customer_city", "state": "ONLINE", "type": "RANGE", "entityType": "NODE", "labelsOrTypes": ["Customer"], "properties": ["city"], "owningConstraint": None},
    {"name": "Customer_email_unique", "state": "ONLINE", "type": "RANGE", "entityType": "NODE", "labelsOrTypes": ["Customer"], "properties": ["email"], "owningConstraint": "Customer_email_unique"},
    {"name": "index_343aff4e", "state": "ONLINE", "type": "LOOKUP", "entityType": "NODE", "labelsOrTypes": None, "properties": None, "owningConstraint": None},
]
NEO4J_VIS = [{
    "nodes": [{"name": "Customer", "indexes": ["city"], "constraints": []}, {"name": "Address", "indexes": [], "constraints": []}],
    "relationships": [({"name": "Address", "indexes": [], "constraints": []}, "LIVES_AT", {"name": "Customer", "indexes": ["city"], "constraints": []})],
}]


def test_neo4j_facts_from_the_catalog():
    facts = neo4j_facts(NEO4J_PROPS, NEO4J_CONSTRAINTS, NEO4J_INDEXES, NEO4J_VIS)
    assert {("entity", "Customer"), ("field", "Customer", "email"), ("type", "Customer", "id", "int"), ("type", "Product", "price", "float")} <= facts
    assert ("unique", "Customer", "email") in facts and ("unique", "Customer", "id") in facts  # no key constraint in Community
    assert ("index", "Customer", "city") in facts and ("index", "Customer", "email") not in facts  # constraint-owned
    assert ("relation", "Address", "Customer") in facts
    assert not [f for f in facts if f[0] == "required"]  # `mandatory` is observed data, not a declared rule


def test_neo4j_describe_clean_counts_four_round_trips():
    answers = {"CALL db.schema.nodeTypeProperties()": NEO4J_PROPS, "SHOW CONSTRAINTS": NEO4J_CONSTRAINTS, "SHOW INDEXES": NEO4J_INDEXES, "CALL db.schema.visualization()": NEO4J_VIS}
    a = fake(Neo4jAdapter, lambda q, p: answers[q])
    d = a.describe_clean()
    assert d.round_trips == 4 and d.raw_bytes == len(d.raw_sample.encode()) and "LIVES_AT" in d.raw_sample
    assert ("relation", "Address", "Customer") in d.facts


# --- Relate ---------------------------------------------------------------------

def test_relate_declares_every_rule_and_reports_the_node_key():
    a = fake(RelateAdapter)
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("type", "required", "unique"))
    cons = stmts(a, "CREATE CONSTRAINT")
    assert "CREATE CONSTRAINT Account_id_key IF NOT EXISTS FOR (n:Account) REQUIRE (n.id) IS NODE KEY" in cons
    assert "CREATE CONSTRAINT Account_email_unique IF NOT EXISTS FOR (n:Account) REQUIRE n.email IS UNIQUE" in cons
    assert "CREATE CONSTRAINT Account_email_required IF NOT EXISTS FOR (n:Account) REQUIRE n.email IS NOT NULL" in cons
    assert "CREATE CONSTRAINT Account_age_type IF NOT EXISTS FOR (n:Account) REQUIRE n.age IS :: INTEGER" in cons
    assert not [q for q in cons if "Account_id_unique" in q or "Account_id_required" in q]  # implied by NODE KEY
    con = [
        {"name": "Account_id_key", "type": "NODE_KEY", "entityType": "NODE", "labelsOrTypes": ["Account"], "properties": ["id"], "propertyType": None},
        {"name": "Account_email_required", "type": "NODE_PROPERTY_EXISTENCE", "entityType": "NODE", "labelsOrTypes": ["Account"], "properties": ["email"], "propertyType": None},
        {"name": "Account_age_type", "type": "NODE_PROPERTY_TYPE", "entityType": "NODE", "labelsOrTypes": ["Account"], "properties": ["age"], "propertyType": "INTEGER"},
    ]
    props = [{"nodeType": ":Account", "nodeLabels": ["Account"], "propertyName": "age", "propertyTypes": ["INTEGER NOT NULL"], "mandatory": True}]
    facts = neo4j_facts(props, con, [], [])
    assert {("key", "Account", "id"), ("required", "Account", "email"), ("type", "Account", "age", "int")} <= facts


@pytest.mark.parametrize("code,msg,rejected", [
    ("Neo.ClientError.Statement.SemanticError", "semantic error: ConstraintValidationFailed: `Account_age_type` property type", True),
    ("Neo.ClientError.Statement.SemanticError", "semantic error: ConstraintValidationFailed: `Account_email_required` requires properties", True),
    ("Neo.ClientError.Schema.ConstraintValidationFailed", "Node(1) already exists with label `Account` and property `email`", True),
    ("Neo.ClientError.Statement.SemanticError", "semantic error: unknown function foo", False),
])
def test_relate_maps_every_constraint_violation_to_a_rejection(code, msg, rejected):
    class E(Exception):  # the driver's errors carry .code and .message
        pass

    e = E(msg)
    e.code, e.message = code, msg
    assert RelateAdapter({})._rejected(e) is rejected


def test_relate_changes_are_harness_batches_around_the_type_constraint():
    left = {"n": 2}

    def answer(q, p):
        if "LIMIT 10000 SET" in q:
            left["n"] -= 1
            return [{"c": 10000 if left["n"] > 0 else 0}]
        return []

    a = fake(RelateAdapter, answer)
    a.create_schema(schemas.POPULATED)
    a.log.clear()
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    q = [q for q, _ in a.log]
    assert q[0].startswith("DROP CONSTRAINT Member_signup_year_")
    loop = "MATCH (x:Member) WHERE x.signup_year IS NOT NULL AND x.signup_year IS NOT :: STRING WITH x LIMIT 10000 SET x.signup_year = toString(x.signup_year) RETURN count(*) AS c"
    assert q.count(loop) == 2  # until a batch changes nothing
    assert q[-1] == "CREATE CONSTRAINT Member_signup_year_type IF NOT EXISTS FOR (n:Member) REQUIRE n.signup_year IS :: STRING"
    assert not stmts(a, "IN TRANSACTIONS")


def test_relate_required_field_is_redeclared_after_probe_writes():
    tries = {"n": 0}

    def answer(q, p):
        if "IS NOT NULL" in q and q.startswith("CREATE CONSTRAINT Member_tier_required"):
            tries["n"] += 1
            if tries["n"] == 1:
                raise RuntimeError("existing data violates the constraint")
        return [{"c": 0}] if "LIMIT" in q else []

    a = fake(RelateAdapter, answer)
    a.create_schema(schemas.POPULATED)
    a.log.clear()
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.EMULATED
    assert len(stmts(a, r"WHERE x.tier IS NULL")) == 2 and tries["n"] == 2  # backfill, refused, backfill, declared


# --- Memgraph ---------------------------------------------------------------------

def test_memgraph_declares_existence_unique_and_type_constraints():
    a = fake(MemgraphAdapter)
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("type", "required", "unique"))
    q = [q for q, _ in a.log]
    assert "CREATE CONSTRAINT ON (n:Account) ASSERT n.id IS UNIQUE" in q
    assert "CREATE CONSTRAINT ON (n:Account) ASSERT EXISTS (n.email)" in q
    assert "CREATE CONSTRAINT ON (n:Account) ASSERT n.age IS TYPED INTEGER" in q
    assert "CREATE CONSTRAINT ON (n:Account) ASSERT n.name IS TYPED STRING" in q
    assert "CREATE CONSTRAINT ON (n:Account) ASSERT EXISTS (n.name)" not in q
    assert "CREATE INDEX ON :Account(id)" in q


def test_memgraph_drops_a_boolean_type_constraint_by_its_ddl_keyword():
    """SHOW CONSTRAINT INFO reports BOOL; DROP ... IS TYPED needs BOOLEAN
    (Memgraph 3.14), so reset read back BOOL and failed every later area."""
    q = MemgraphAdapter._constraint_ddl("DROP", "data_type", "T", ["flag"], "BOOL")
    assert q == "DROP CONSTRAINT ON (n:T) ASSERT n.flag IS TYPED BOOLEAN"
    assert MemgraphAdapter._constraint_ddl("DROP", "data_type", "T", ["n"], "INTEGER").endswith("IS TYPED INTEGER")


@pytest.mark.parametrize("msg,rejected", [
    ("Unable to commit due to unique constraint violation on :Account(email)", True),
    ("Unable to commit due to existence constraint violation on :Account(email)", True),
    ("IS TYPED INTEGER violation on Account(age)", True),
    ("Query failed: Socket timeout", False),
])
def test_memgraph_violation_messages(msg, rejected):
    from neo4j.exceptions import ClientError

    a = fake(MemgraphAdapter)

    def run(q, p):
        raise ClientError._hydrate_neo4j(code="Memgraph.ClientError.MemgraphError.MemgraphError", message=msg)

    a._run = run
    with pytest.raises(Rejected if rejected else ClientError):
        a.insert_record("Account", {"id": 1, "age": "x"})


def test_memgraph_changes_use_periodic_commit_and_move_constraints():
    a = fake(MemgraphAdapter)
    a.create_schema(schemas.POPULATED)
    a.log.clear()
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN
    q = [q for q, _ in a.log]
    assert q[:3] == [
        "DROP CONSTRAINT ON (n:Member) ASSERT n.signup_year IS TYPED INTEGER",
        "USING PERIODIC COMMIT 10000 MATCH (x:Member) WHERE x.signup_year IS NOT NULL AND true SET x.signup_year = toString(x.signup_year)",
        "CREATE CONSTRAINT ON (n:Member) ASSERT n.signup_year IS TYPED STRING",
    ]
    assert "CREATE CONSTRAINT ON (n:Member) ASSERT n.town IS TYPED STRING" in q
    assert "CREATE CONSTRAINT ON (n:Member) ASSERT EXISTS (n.tier)" in q


def test_memgraph_index_usable_from_the_plan():
    plan = {"p": [{"QUERY PLAN": " * Produce {n}"}, {"QUERY PLAN": " * ScanAllByLabel (n :Member)"}]}
    a = fake(MemgraphAdapter, lambda q, p: plan["p"] if q.startswith("EXPLAIN") else [])
    assert not a.index_usable("Member", "city")
    plan["p"] = [{"QUERY PLAN": " * ScanAllByLabelProperties (n :Member {city})"}]
    assert a.index_usable("Member", "city")


SCHEMA_INFO = {
    "nodes": [
        {"labels": ["Customer"], "count": 10, "properties": [
            {"key": "id", "count": 10, "filling_factor": 100.0, "types": [{"type": "Integer", "count": 10}]},
            {"key": "email", "count": 10, "filling_factor": 100.0, "types": [{"type": "String", "count": 10}]},
            {"key": "city", "count": 10, "filling_factor": 100.0, "types": [{"type": "String", "count": 10}]}]},
        {"labels": ["Address"], "count": 10, "properties": [{"key": "customer_id", "count": 10, "filling_factor": 100.0, "types": [{"type": "Integer", "count": 10}]}]},
    ],
    "edges": [{"type": "LIVES_AT", "start_node_labels": ["Address"], "end_node_labels": ["Customer"], "count": 10, "properties": []}],
    "node_constraints": [
        {"type": "unique", "labels": ["Customer"], "properties": ["email"]},
        {"type": "unique", "labels": ["Customer"], "properties": ["id"]},
        {"type": "existence", "labels": ["Customer"], "properties": ["email"]},
        {"type": "data_type", "labels": ["Customer"], "properties": ["city"], "data_type": "STRING"},
    ],
    "node_indexes": [
        {"labels": ["Customer"], "properties": ["id"], "count": 10, "type": "label+property"},
        {"labels": ["Customer"], "properties": ["city"], "count": 10, "type": "label+property"},
    ],
    "edge_indexes": [], "enums": [],
}


def test_memgraph_facts_from_show_schema_info():
    facts = memgraph_facts(SCHEMA_INFO)
    assert {("entity", "Customer"), ("type", "Customer", "id", "int"), ("relation", "Address", "Customer"),
            ("unique", "Customer", "email"), ("required", "Customer", "email"), ("type", "Customer", "city", "str"),
            ("index", "Customer", "city")} <= facts
    assert ("index", "Customer", "id") not in facts  # the key's lookup index, reported with its constraint
    a = fake(MemgraphAdapter, lambda q, p: [{"schema": json.dumps(SCHEMA_INFO)}])
    d = a.describe_clean()
    assert d.round_trips == 1 and d.facts == facts


# --- FalkorDB -----------------------------------------------------------------------

class FakeConn:
    def __init__(self):
        self.commands: list[tuple] = []

    def execute_command(self, *args):
        self.commands.append(args)
        return "PENDING"


def falkor(answer=None):
    a = fake(FalkorDBAdapter, answer)
    a.db = type("DB", (), {"connection": FakeConn()})()
    return a


def test_falkordb_refuses_type_and_declares_mandatory_and_unique():
    a = falkor()
    with pytest.raises(NotSupported, match="MANDATORY or UNIQUE only"):
        a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("type",))
    a = falkor()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))
    cmds = a.db.connection.commands
    assert ("GRAPH.CONSTRAINT", "CREATE", "rbench", "UNIQUE", "NODE", "Account", "PROPERTIES", 1, "email") in cmds
    assert ("GRAPH.CONSTRAINT", "CREATE", "rbench", "MANDATORY", "NODE", "Account", "PROPERTIES", 1, "email") in cmds
    assert ("GRAPH.CONSTRAINT", "CREATE", "rbench", "UNIQUE", "NODE", "Account", "PROPERTIES", 1, "id") in cmds
    q = [q for q, _ in a.log]
    # the exact-match index precedes each UNIQUE constraint; constraints are awaited
    assert q.index("CREATE INDEX FOR (n:Account) ON (n.id)") == 0 and "CREATE INDEX FOR (n:Account) ON (n.email)" in q
    assert any(s.startswith("CALL db.constraints()") for s in q)


def test_falkordb_failed_constraint_raises():
    a = falkor(lambda q, p: [{"type": "UNIQUE", "label": "Account", "properties": ["email"], "status": "FAILED"}] if "db.constraints" in q else [])
    with pytest.raises(RuntimeError, match="failed"):
        a._wait_constraints()


def test_falkordb_violation_messages():
    from redis.exceptions import ResponseError

    a = falkor()
    for msg, rejected in [("unique constraint violation on node of type Account", True),
                          ("mandatory constraint violation: node with label Account missing property email", True),
                          ("Type mismatch: expected String but was Integer", False)]:
        def run(q, p, msg=msg):
            raise ResponseError(msg)
        a._run = run
        with pytest.raises(Rejected if rejected else ResponseError):
            a.insert_record("Account", {"id": 1})


def test_falkordb_type_change_loops_on_typeof():
    calls = {"n": 0}

    def answer(q, p):
        if "LIMIT 10000 SET" in q:
            calls["n"] += 1
            return [{"c": 0 if calls["n"] > 1 else 10000}]
        return []

    a = falkor(answer)
    a.create_schema(schemas.POPULATED)
    a.log.clear()
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    assert stmts(a, "LIMIT")[0] == "MATCH (x:Member) WHERE x.signup_year IS NOT NULL AND typeOf(x.signup_year) <> 'String' WITH x LIMIT 10000 SET x.signup_year = toString(x.signup_year) RETURN count(*) AS c"
    assert calls["n"] == 2


def test_falkordb_index_usable_waits_for_operational():
    status = {"s": "[Indexing] 10/2000: UNDER CONSTRUCTION"}
    a = falkor(lambda q, p: [{"label": "Member", "properties": ["id", "city"], "types": {"id": ["RANGE"], "city": ["RANGE"]}, "entitytype": "NODE", "status": status["s"]}])
    assert not a.index_usable("Member", "city")
    status["s"] = "OPERATIONAL"
    assert a.index_usable("Member", "city") and not a.index_usable("Member", "tier")


def test_falkordb_facts():
    facts = falkordb_facts(
        labels=[{"label": "Customer"}, {"label": "Address"}],
        constraints=[{"type": "UNIQUE", "label": "Customer", "properties": ["email"], "entitytype": "NODE", "status": "OPERATIONAL"},
                     {"type": "MANDATORY", "label": "Customer", "properties": ["email"], "entitytype": "NODE", "status": "OPERATIONAL"}],
        indexes=[{"label": "Customer", "properties": ["id", "email", "city"], "types": {"id": ["RANGE"], "email": ["RANGE"], "city": ["RANGE"]}, "entitytype": "NODE", "status": "OPERATIONAL"}],
        fields=[{"label": "Customer", "key": "id", "types": ["Integer"]}, {"label": "Address", "key": "zip", "types": ["String"]}],
        rels=[{"src": ["Address"], "rel": "LIVES_AT", "dst": ["Customer"]}],
    )
    assert {("unique", "Customer", "email"), ("required", "Customer", "email"), ("index", "Customer", "city"), ("index", "Customer", "id"),
            ("type", "Customer", "id", "int"), ("field", "Address", "zip"), ("relation", "Address", "Customer")} <= facts
    assert ("index", "Customer", "email") not in facts  # the UNIQUE constraint's required index


# --- LadybugDB (embedded engine, in-process) ------------------------------------------

lb = pytest.importorskip("ladybug")


@pytest.fixture
def lady(tmp_path):
    from rbench.adapters.ladybug import LadybugAdapter

    db = lb.Database(str(tmp_path / "t.lbdb"), buffer_pool_size=128 << 20, max_num_threads=1)

    class Local(LadybugAdapter):
        def connect(self):  # no INSTALL/LOAD of the network extensions
            self.conn = lb.Connection(db)

    a = Local({"path": str(tmp_path)})
    a.connect()
    yield a
    a.close()
    db.close()


def test_ladybug_refuses_required_and_non_key_unique(lady):
    with pytest.raises(NotSupported, match="NOT NULL"):
        lady.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("required",))
    with pytest.raises(NotSupported, match="primary key"):
        lady.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))
    with pytest.raises(NotSupported, match="secondary"):
        lady.create_index("Member", "city")


def test_ladybug_enforces_types_and_the_key(lady):
    lady.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("type",))
    valid = schemas.account_rows(5)
    assert lady.insert_records("Account", valid, batch_size=2) == 5
    for bad in schemas.violating_rows("type", 3, 5, valid):
        with pytest.raises(Rejected, match="Conversion exception"):
            lady.insert_record("Account", bad)
    with pytest.raises(Rejected, match="primary key"):
        lady.insert_record("Account", dict(valid[0], email="other@example.org"))
    assert lady.read_record("Account", 2) == valid[2]


def test_ladybug_clean_describe_and_changes(lady):
    lady.create_schema(schemas.COMMERCE)
    rows = schemas.commerce_rows(200)
    for e in schemas.COMMERCE.entities:
        lady.insert_records(e.name, rows[e.name], batch_size=50)
    d = lady.describe_clean()
    truth = schemas.truth_facts(schemas.COMMERCE)
    got = d.facts
    for kind in ("entity", "field", "type", "key", "relation"):
        assert {f for f in truth if f[0] == kind} == {f for f in got if f[0] == kind}, kind
    assert not [f for f in got if f[0] in ("required", "unique", "index")]  # none exist in Ladybug
    assert d.round_trips == 2 + 6 + 6

    lady.reset()
    lady.create_schema(schemas.POPULATED)
    members = schemas.member_rows(30)
    lady.insert_records("Member", members, batch_size=10)
    assert lady.change_type("Member", "signup_year", "str") == Support.EMULATED
    assert lady.read_record("Member", 3)["signup_year"] == str(members[3]["signup_year"])
    assert lady.rename_field("Member", "city", "town") == Support.BUILTIN
    r = lady.read_record("Member", 4)
    assert r["town"] == members[4]["city"] and "city" not in r
    assert lady.add_required_field("Member", FieldDef("tier", "str", required=True, default="basic")) == Support.BUILTIN
    lady.insert_record("Member", {"id": 10**9, "name": "probe"})
    assert lady.read_record("Member", 5)["tier"] == "basic" and lady.read_record("Member", 10**9)["tier"] == "basic"


# --- Deadline: a schema change cannot outlast the settle limit ------------------------

def test_relate_backfill_stops_at_the_deadline():
    # A loop whose batches never reach 0 (the 2026-12-06 hang may have been one)
    # ends at the deadline instead of running on.
    import time

    def answer(q, p):
        if "LIMIT 10000 SET" in q:
            time.sleep(0.01)
            return [{"c": 10000}]
        return []

    a = fake(RelateAdapter, answer)
    a.deadline = time.monotonic() + 0.1
    with pytest.raises(TimeoutError, match="backfill of Member not done within the settle limit"):
        a._backfill("Member", "x.tier IS NULL", "x.tier = $d", {"d": "basic"})
    assert 1 <= len(stmts(a, "LIMIT 10000 SET")) < 50


class _Session:
    """A Bolt session that records what the driver would send."""

    def __init__(self, error=None, delay=0.0):
        self.sent, self.error, self.delay = [], error, delay

    def run(self, query, params):
        import time

        self.sent.append(query)
        time.sleep(self.delay)
        if self.error:
            raise self.error

        class R:
            def data(self):
                return [{"ok": 1}]

        return R()


def _bolt(cls, **session):
    a = cls({})
    a.session = _Session(**session)
    return a


@pytest.mark.parametrize("cls", [Neo4jAdapter, RelateAdapter])
def test_bolt_statement_carries_the_time_left_as_its_transaction_timeout(cls):
    import time

    from neo4j import Query

    a = _bolt(cls)
    a._run("RETURN 1")
    assert a.session.sent == ["RETURN 1"]  # no deadline: the server's default
    a.deadline = time.monotonic() + 30
    a._run("MATCH (n) SET n.x = 1")
    q = a.session.sent[-1]
    assert isinstance(q, Query) and q.text == "MATCH (n) SET n.x = 1" and 28 < q.timeout <= 30
    a.deadline = time.monotonic() + 0.2
    a._run("RETURN 2")
    assert a.session.sent[-1].timeout == 1.0  # never 0, which the server reads as no timeout
    a.deadline = time.monotonic() - 1
    with pytest.raises(TimeoutError):
        a._run("RETURN 3")
    assert len(a.session.sent) == 3  # not sent past the deadline


def test_bolt_error_at_the_deadline_is_a_timeout_and_before_it_is_not():
    import time

    a = _bolt(RelateAdapter, error=RuntimeError("Transaction timed out"), delay=0.15)
    a.deadline = time.monotonic() + 0.1
    with pytest.raises(TimeoutError, match="settle limit"):
        a._run("MATCH (n) SET n.x = 1")
    a = _bolt(RelateAdapter, error=RuntimeError("syntax error"))
    a.deadline = time.monotonic() + 30
    with pytest.raises(RuntimeError, match="syntax error"):
        a._run("MATCH (n) SET n.x = 1")


def test_memgraph_sends_no_transaction_timeout():
    import time

    a = _bolt(MemgraphAdapter)
    a.deadline = time.monotonic() + 30
    a._run("RETURN 1")
    assert a.session.sent == ["RETURN 1"]
