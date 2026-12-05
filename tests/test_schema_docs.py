"""Schema area, series 2-6, for the document and embedded adapters (MongoDB,
SurrealDB, Elasticsearch, LanceDB): the statements each adapter builds, the
mapping of schema refusals to Rejected, fact extraction from introspection
responses and the NotSupported cases. No servers: clients are replaced by
small fakes that record calls and answer with representative responses (their
shape follows each vendor's documented output, as noted per test)."""

from __future__ import annotations

import pytest

from rbench.adapters.base import NotSupported, Rejected, Support
from rbench.datasets import schemas

TRUTH = schemas.truth_facts(schemas.COMMERCE)
NO_RELATIONS = {f for f in TRUTH if f[0] != "relation"}


# --- MongoDB -------------------------------------------------------------------

class FakeColl:
    def __init__(self, db, name):
        self.db, self.name = db, name

    def create_index(self, field, unique=False, name=None):
        self.db.indexes.setdefault(self.name, []).append({"v": 2, "key": {field: 1}, "name": name or f"{field}_1", **({"unique": True} if unique else {})})

    def insert_one(self, doc):
        self.db.inserted.append((self.name, doc))
        if self.db.fail is not None:
            raise self.db.fail

    def update_many(self, flt, update):
        self.db.updates.append((self.name, flt, update))

    def list_indexes(self):
        return [{"v": 2, "key": {"_id": 1}, "name": "_id_"}] + self.db.indexes.get(self.name, [])

    def find_one(self, flt):
        return {"_id": flt["_id"], "name": "x"}


class FakeMongoDB:
    name = "rbench"

    def __init__(self):
        self.colls: dict = {}
        self.indexes: dict = {}
        self.inserted: list = []
        self.updates: list = []
        self.commands: list = []
        self.fail = None

    def create_collection(self, name, **opts):
        self.colls[name] = opts

    def __getitem__(self, name):
        return FakeColl(self, name)

    def command(self, cmd):
        self.commands.append(cmd)
        if "listCollections" in cmd:
            # the documented listCollections shape: cursor.firstBatch of {name, type, options}
            names = [cmd["filter"]["name"]] if "name" in cmd.get("filter", {}) else list(self.colls)
            return {"cursor": {"firstBatch": [{"name": n, "type": "collection", "options": {k: v for k, v in self.colls[n].items() if k == "validator"}} for n in names]}, "ok": 1}
        if "listIndexes" in cmd:
            return {"cursor": {"firstBatch": FakeColl(self, cmd["listIndexes"]).list_indexes()}, "ok": 1}
        if "collMod" in cmd:
            self.colls[cmd["collMod"]]["validator"] = cmd["validator"]
            return {"ok": 1}
        raise AssertionError(cmd)


def _mongo():
    from rbench.adapters.mongodb import MongoDBAdapter

    a = MongoDBAdapter({})
    a.db = FakeMongoDB()
    MongoDBAdapter._app_defaults.clear()
    return a


def test_mongodb_declares_a_json_schema_validator_and_unique_indexes():
    a = _mongo()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("type",))
    v = a.db.colls["Account"]
    js = v["validator"]["$jsonSchema"]
    assert v["validationLevel"] == "strict" and v["validationAction"] == "error"
    assert js["properties"]["age"] == {"bsonType": ["int", "long"]} and js["properties"]["_id"]["title"] == "id"
    assert js["required"] == ["_id", "email"]
    assert {"key": {"email": 1}, "unique": True}.items() <= a.db.indexes["Account"][0].items()


def test_mongodb_maps_validation_and_duplicate_key_errors_to_rejected():
    from pymongo.errors import DuplicateKeyError, WriteError

    a = _mongo()
    a.create_schema(schemas.ACCOUNT_SCHEMA)
    a.db.fail = WriteError("Document failed validation", 121)
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 1, "age": "x", "email": "e"})
    assert a.db.inserted[-1][1]["_id"] == 1 and "id" not in a.db.inserted[-1][1]
    a.db.fail = DuplicateKeyError("E11000 duplicate key", 11000)
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 2, "email": "e"})
    a.db.fail = WriteError("other", 2)
    with pytest.raises(WriteError):
        a.insert_record("Account", {"id": 3, "email": "f"})


def test_mongodb_describe_clean_reads_validators_and_indexes():
    a = _mongo()
    a.create_schema(schemas.COMMERCE)
    got = a.describe_clean()
    # MongoDB has no foreign keys: every fact but the relations, nothing extra.
    assert got.facts == NO_RELATIONS
    assert got.round_trips == 1 + len(schemas.COMMERCE.entities)
    assert '"$jsonSchema"' in got.raw_sample and got.raw_bytes == len(got.raw_sample.encode())


def test_mongodb_changes_are_server_side_updates_and_collmod():
    a = _mongo()
    a.create_schema(schemas.POPULATED)
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    coll, flt, upd = a.db.updates[-1]
    assert upd == [{"$set": {"signup_year": {"$convert": {"input": "$signup_year", "to": "string"}}}}]
    assert a.db.colls["Member"]["validator"]["$jsonSchema"]["properties"]["signup_year"] == {"bsonType": "string"}
    # collMod before the update, so the strict validator accepts the converted documents
    assert [c for c in a.db.commands if "collMod" in c]
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert a.db.updates[-1][2] == {"$rename": {"city": "town"}}
    assert "town" in a.db.colls["Member"]["validator"]["$jsonSchema"]["properties"]
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN
    assert a.db.updates[-1][1:] == ({"tier": {"$exists": False}}, {"$set": {"tier": "basic"}})
    assert "tier" in a.db.colls["Member"]["validator"]["$jsonSchema"]["required"]
    # a second connection (the probe) writes the application default
    from rbench.adapters.mongodb import MongoDBAdapter

    MongoDBAdapter._app_defaults[("rbench", "Member")] = {"tier": "basic"}
    b = MongoDBAdapter({})
    b.db = a.db
    b.insert_record("Member", {"id": 10**9, "name": "probe"})
    assert a.db.inserted[-1][1]["tier"] == "basic"
    a.create_index("Member", "city")
    assert a.index_usable("Member", "city")


def test_mongodb_describe_without_validator_samples_and_records_the_size():
    from rbench.adapters.mongodb import SCHEMA_SAMPLE, MongoDBAdapter

    assert MongoDBAdapter.schema_sample == SCHEMA_SAMPLE
    a = _mongo()
    a.db.colls["Loose"] = {}
    a._sampled_fields = lambda c: ([{"field": "_id", "type": "int"}, {"field": "x", "type": "string"}], "sampled")
    got = a.describe_clean()
    assert ("field", "Loose", "x") in got.facts and ("key", "Loose", "_id") not in got.facts and got.round_trips == 3


# --- SurrealDB -----------------------------------------------------------------

def _surreal(answers=None):
    from rbench.adapters.surrealdb import SurrealDBAdapter

    a = SurrealDBAdapter({})
    a.sent = []
    answers = answers or {}

    def raw(sql, vars=None):
        a.sent.append((sql, vars))
        for prefix, res in answers.items():
            if sql.startswith(prefix):
                r = res(sql) if callable(res) else res
                return [{"status": "OK", "result": x} for x in r], 100
        return [{"status": "OK", "result": None}], 10

    a._raw = raw
    return a


def test_surrealdb_declares_schemafull_tables_typed_fields_unique_indexes_and_relations():
    a = _surreal()
    a.create_schema(schemas.COMMERCE)
    sql = a.sent[0][0]
    assert "DEFINE TABLE `Order` SCHEMAFULL;" in sql
    assert "DEFINE FIELD `id` ON `Customer` TYPE int;" in sql
    assert "DEFINE FIELD `email` ON `Customer` TYPE string;" in sql  # required: no option<>
    assert "DEFINE FIELD `city` ON `Customer` TYPE option<string>;" in sql
    assert "DEFINE INDEX Customer_email ON `Customer` FIELDS `email` UNIQUE;" in sql
    assert "DEFINE INDEX Order_placed_year ON `Order` FIELDS `placed_year`;" in sql
    assert "DEFINE TABLE `LIVES_AT` TYPE RELATION IN `Address` OUT `Customer`;" in sql


def test_surrealdb_maps_schema_errors_to_rejected():
    from rbench.adapters.surrealdb import SurrealError

    a = _surreal()
    for msg in ("Couldn't coerce value for field `age` of `Account:5`: Expected `option<int>` but found `'thirty-0'`",
                "Couldn't coerce value for field `email` of `Account:6`: Expected `string` but found `NONE`",
                "Database index `Account_email` already contains 'user1@example.org', with record `Account:1`"):
        def boom(sql, vars=None, msg=msg):
            raise SurrealError(f"{msg} in: {sql}")
        a._raw = boom
        with pytest.raises(Rejected):
            a.insert_record("Account", {"id": 5})

    def other(sql, vars=None):
        raise SurrealError("There was a problem with the database: connection reset")
    a._raw = other
    with pytest.raises(SurrealError):
        a.insert_record("Account", {"id": 5})


def test_surrealdb_inserts_relations_as_edges_with_cbor_record_ids():
    a = _surreal()
    a.create_schema(schemas.COMMERCE)
    a.insert_records("Address", [{"id": 0, "customer_id": 3, "city": "Oslo"}], 500)
    sql, vars = a.sent[-1]
    assert sql == "INSERT RELATION INTO `LIVES_AT` $edges RETURN NONE;"
    e = vars["edges"][0]
    assert (e["in"].tag, e["in"].value, e["out"].value) == (8, ["Address", 0], ["Customer", 3])


def _info_db():
    # INFO FOR DB / INFO FOR TABLE as the 4.x INFO docs render them: each
    # definition is its DEFINE statement text.
    tables = {e.name: f"DEFINE TABLE {e.name} TYPE NORMAL SCHEMAFULL PERMISSIONS NONE" for e in schemas.COMMERCE.entities}
    tables["Order"] = "DEFINE TABLE `Order` TYPE NORMAL SCHEMAFULL PERMISSIONS NONE"
    for r in schemas.COMMERCE.relations:
        tables[r.name] = f"DEFINE TABLE {r.name} TYPE RELATION IN {r.source} OUT {r.target} SCHEMALESS PERMISSIONS NONE"
    return {"accesses": {}, "compatibility": 4, "tables": tables}


def _info_table(sql):
    from rbench.adapters.surrealdb import SURQL_TYPES

    out = []
    for stmt in sql.split(";"):
        if not stmt.strip():
            continue
        name = stmt.split("INFO FOR TABLE ")[1].strip().strip("`")
        e = schemas.COMMERCE.entity(name)
        fields = {}
        for f in e.fields:
            kind = SURQL_TYPES[f.type] if (f.required or f.name == e.key) else f"option<{SURQL_TYPES[f.type]}>"
            fields[f.name] = f"DEFINE FIELD {f.name} ON {name} TYPE {kind} PERMISSIONS FULL"
        idx = {f"{name}_{f.name}": f"DEFINE INDEX {name}_{f.name} ON {name} FIELDS {f.name} UNIQUE" for f in e.fields if f.unique and f.name != e.key}
        idx |= {f"{name}_{f}": f"DEFINE INDEX {name}_{f} ON {name} FIELDS {f}" for f in e.indexes}
        out.append({"events": {}, "fields": fields, "indexes": idx, "lives": {}, "tables": {}})
    return out


def test_surrealdb_describe_clean_parses_info_for_db_and_table():
    a = _surreal({"INFO FOR DB": [_info_db()], "INFO FOR TABLE": _info_table})
    got = a.describe_clean()
    assert got.facts == TRUTH
    assert got.round_trips == 2


def test_surrealdb_field_parsing_handles_unions_and_trailing_clauses():
    from rbench.adapters.surrealdb import parse_field, parse_index, parse_relation

    assert parse_field("DEFINE FIELD tier ON Member TYPE string DEFAULT 'basic' PERMISSIONS FULL") == ("str", True)
    assert parse_field("DEFINE FIELD age ON Account TYPE none | int PERMISSIONS FULL") == ("int", False)
    assert parse_index("DEFINE INDEX i ON t FIELDS a, b") == (["a", "b"], False)
    assert parse_relation("DEFINE TABLE x TYPE RELATION FROM a TO b | c ENFORCED SCHEMALESS") == (["a"], ["b", "c"])
    assert parse_relation("DEFINE TABLE x TYPE NORMAL SCHEMAFULL") is None


def test_surrealdb_changes_migrate_existing_rows_and_wait_for_guaranteed():
    polls = {"n": 0}

    def info(sql):
        polls["n"] += 1
        return [{"fields": {}, "migrations": {"generation": 2, "guaranteed": ["signup_year", "tier"] if polls["n"] > 1 else [], "migrations": []}}]

    a = _surreal({"INFO FOR TABLE": info})
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    sql = a.sent[0][0]
    assert sql == ("ALTER FIELD `signup_year` ON `Member` TYPE option<string> MIGRATE EXISTING ROWS AS signup_year_to_string "
                   "USING <string> $value FALLBACK NONE;")
    assert polls["n"] == 2
    a.sent.clear()
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN
    assert a.sent[0][0] == 'DEFINE FIELD `tier` ON `Member` TYPE string DEFAULT "basic" MIGRATE EXISTING ROWS AS tier_default USING "basic" FALLBACK "basic";'
    a.sent.clear()
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert [s for s, _ in a.sent] == [
        "INFO FOR TABLE `Member`;",  # no index on `city` here: nothing to move
        "DEFINE FIELD `town` ON `Member` TYPE option<string>;",
        "UPDATE `Member` SET `town` = `city`, `city` = NONE WHERE `city` != NONE RETURN NONE;",
        "REMOVE FIELD `city` ON `Member`;",
    ]


def test_surrealdb_index_build_is_concurrent_and_polled():
    ready = {"building": {"status": "ready", "pending": 0, "compacting": False, "queued": False}}
    a = _surreal({"INFO FOR INDEX": [ready]})
    a.create_index("Member", "city")
    assert a.sent[0][0] == "DEFINE INDEX Member_city ON `Member` FIELDS `city` CONCURRENTLY;"
    assert a.index_usable("Member", "city")


# --- Elasticsearch -------------------------------------------------------------

class ESError(Exception):
    """Shaped like elasticsearch.ApiError: `body` holds the server's error."""

    def __init__(self, etype, status=400):
        super().__init__(etype)
        self.body = {"error": {"root_cause": [{"type": etype}], "type": etype}, "status": status}


class NS:
    def __init__(self, es, prefix):
        self._es, self._prefix = es, prefix

    def __getattr__(self, name):
        def call(**kw):
            self._es.calls.append((f"{self._prefix}{name}", kw))
            h = self._es.handlers.get(f"{self._prefix}{name}")
            return h(**kw) if h else {}
        return call


class FakeES:
    def __init__(self):
        self.calls: list = []
        self.handlers: dict = {}
        self.indices = NS(self, "indices.")
        self.ingest = NS(self, "ingest.")
        self.tasks = NS(self, "tasks.")

    def options(self, **kw):
        return self

    def __getattr__(self, name):
        return NS(self, "").__getattr__(name)


def _es():
    from rbench.adapters.elasticsearch import ElasticsearchAdapter

    a = ElasticsearchAdapter({})
    a.es = FakeES()
    return a


def _calls(a, name):
    return [kw for n, kw in a.es.calls if n == name]


def test_elasticsearch_strict_mapping_no_coercion_and_required_pipeline():
    a = _es()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("required",))
    create = _calls(a, "indices.create")[0]
    assert create["index"] == "account_v1" and create["aliases"] == {"account": {}}
    assert create["mappings"]["dynamic"] == "strict" and create["mappings"]["_meta"] == {"entity": "Account"}
    assert create["mappings"]["properties"]["age"] == {"type": "long", "index": False}
    assert create["settings"]["mapping.coerce"] is False and create["settings"]["default_pipeline"] == "rbench-account"
    pipe = _calls(a, "ingest.put_pipeline")[0]
    assert pipe["processors"] == [{"fail": {"if": "ctx['email'] == null", "message": "email is required", "tag": "required:email"}}]
    with pytest.raises(NotSupported):
        _es().create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))


def test_elasticsearch_maps_parsing_strict_and_fail_processor_errors_to_rejected():
    a = _es()
    for etype in ("document_parsing_exception", "strict_dynamic_mapping_exception", "fail_processor_exception"):
        def boom(etype=etype, **kw):
            raise ESError(etype)
        a.es.handlers["index"] = boom
        with pytest.raises(Rejected):
            a.insert_record("Account", {"id": 1, "age": "thirty-0"})

    def other(**kw):
        raise ESError("es_rejected_execution_exception", 429)
    a.es.handlers["index"] = other
    with pytest.raises(ESError):
        a.insert_record("Account", {"id": 1})


def test_elasticsearch_describe_clean_reads_mapping_and_pipelines():
    from rbench.adapters.elasticsearch import FIELD_TYPES, _required_processor

    # GET _mapping as the docs show it: {index: {mappings: {_meta, properties}}}
    mapping, pipes = {}, {}
    for e in schemas.COMMERCE.entities:
        props = {f.name: ({"type": FIELD_TYPES[f.type]} if f.name in e.indexes else {"type": FIELD_TYPES[f.type], "index": False}) for f in e.fields}
        mapping[f"{e.name.lower()}_v1"] = {"mappings": {"dynamic": "strict", "_meta": {"entity": e.name}, "properties": props}}
        pipes[f"rbench-{e.name.lower()}"] = {"processors": [_required_processor(f.name) for f in e.fields if f.required and f.name != e.key]}
    a = _es()
    a.es.handlers["indices.get_mapping"] = lambda **kw: mapping
    a.es.handlers["ingest.get_pipeline"] = lambda **kw: pipes
    got = a.describe_clean()
    # No key (the mapping does not name _id's source), no unique, no relations.
    want = {f for f in TRUTH if f[0] in ("entity", "field", "type", "required", "index")}
    assert got.facts == want and got.round_trips == 2


def _es_member(a, props=None):
    props = props or {"id": {"type": "long", "index": False}, "name": {"type": "keyword", "index": False},
                      "city": {"type": "keyword", "index": False}, "signup_year": {"type": "long", "index": False}}
    a.es.handlers["indices.get_alias"] = lambda **kw: {"member_v1": {"aliases": {"member": {}}}}
    a.es.handlers["indices.get_mapping"] = lambda **kw: {"member_v1": {"mappings": {"dynamic": "strict", "properties": dict(props)}}}
    a.es.handlers["indices.get_settings"] = lambda **kw: {"member_v1": {"settings": {"index": {"number_of_shards": "1", "number_of_replicas": "0", "default_pipeline": "rbench-member"}}}}
    state = {"n": 0}

    def task(**kw):
        state["n"] += 1
        return {"completed": state["n"] > 1, "response": {"failures": []}}

    a.es.handlers["tasks.get"] = task
    a.es.handlers["reindex"] = lambda **kw: {"task": "node:1"}
    a.es.handlers["update_by_query"] = lambda **kw: {"task": "node:2"}
    a.es.handlers["ingest.get_pipeline"] = lambda **kw: {"rbench-member": {"processors": [{"fail": {"tag": "required:name"}}]}}
    return state


def test_elasticsearch_type_change_reindexes_and_swaps_the_alias_after_the_task():
    a = _es()
    state = _es_member(a)
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    new = _calls(a, "indices.create")[0]
    assert new["index"] == "member_v2" and new["mappings"]["properties"]["signup_year"] == {"index": False, "type": "keyword"}
    assert new["settings"]["default_pipeline"] == "rbench-member"
    rx = _calls(a, "reindex")[0]
    assert rx["wait_for_completion"] is False and "String.valueOf(v)" in rx["script"]["source"]
    assert state["n"] == 2  # polled until completed
    assert _calls(a, "indices.update_aliases")[0]["actions"] == [{"add": {"index": "member_v2", "alias": "member"}}, {"remove_index": {"index": "member_v1"}}]
    names = [n for n, _ in a.es.calls]
    assert names.index("indices.update_aliases") > names.index("tasks.get")


def test_elasticsearch_rename_and_required_field_with_default_pipeline():
    a = _es()
    _es_member(a)
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert "town" in _calls(a, "indices.create")[0]["mappings"]["properties"]
    a = _es()
    _es_member(a)
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN
    names = [n for n, _ in a.es.calls]
    assert names.index("indices.put_mapping") < names.index("ingest.put_pipeline")  # strict mapping first
    procs = _calls(a, "ingest.put_pipeline")[0]["processors"]
    assert procs[0] == {"set": {"field": "tier", "value": "basic", "override": False, "tag": "default:tier"}} and procs[1]["fail"]["tag"] == "required:name"
    ubq = _calls(a, "update_by_query")[0]
    assert ubq["pipeline"] == "rbench-member" and ubq["query"] == {"bool": {"must_not": {"exists": {"field": "tier"}}}}


def test_elasticsearch_index_on_loaded_data_is_a_subfield_and_update_by_query():
    a = _es()
    _es_member(a)
    a.create_index("Member", "city")
    pm = _calls(a, "indices.put_mapping")[0]
    assert pm["properties"]["city"] == {"type": "keyword", "index": False, "fields": {"idx": {"type": "keyword"}}}
    assert _calls(a, "update_by_query")[0]["conflicts"] == "proceed"
    assert not a.index_usable("Member", "city")  # task still running
    assert a.index_usable("Member", "city")


# --- LanceDB -------------------------------------------------------------------

class FakeLanceTable:
    def __init__(self, schema):
        self.schema = schema
        self.calls: list = []
        self.fail = None
        self.indices: list = []

    def set_unenforced_primary_key(self, col):
        import pyarrow as pa

        self.calls.append(("pk", col))
        i = self.schema.get_field_index(col)
        self.schema = self.schema.set(i, self.schema.field(col).with_metadata({b"lance-schema:unenforced-primary-key": b"true"}))

    def add(self, data):
        self.calls.append(("add", data))
        if self.fail:
            raise self.fail

    def create_scalar_index(self, col, index_type, name):
        self.calls.append(("index", col, index_type))
        self.indices.append(type("IndexConfig", (), {"name": name, "index_type": index_type, "columns": [col]})())

    def list_indices(self):
        return list(self.indices)

    def add_columns(self, t):
        self.calls.append(("add_columns", t))

    def drop_columns(self, c):
        self.calls.append(("drop_columns", c))

    def alter_columns(self, *alts):
        import pyarrow as pa

        self.calls.append(("alter_columns", alts))
        for a in alts:  # a rename only; the add/drop pair before it stands for the cast
            if a["path"].endswith("__str"):
                self.schema = self.schema.set(self.schema.get_field_index("signup_year"), pa.field("signup_year", pa.string()))
            else:
                i = self.schema.get_field_index(a["path"])
                self.schema = self.schema.set(i, self.schema.field(i).with_name(a["rename"]))


class FakeLanceDB:
    def __init__(self):
        self.tables: dict = {}

    def create_table(self, name, schema):
        self.tables[name] = FakeLanceTable(schema)
        return self.tables[name]

    def table_names(self):
        return list(self.tables)


def _lance():
    from rbench.adapters.lancedb import LanceDBAdapter

    a = LanceDBAdapter({})
    a.db = FakeLanceDB()
    a._table = lambda name: a.db.tables[name]
    return a


def test_lancedb_schema_is_arrow_with_non_nullable_required_fields_and_a_primary_key():
    a = _lance()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("required",))
    t = a.db.tables["Account"]
    assert [(f.name, str(f.type), f.nullable) for f in t.schema] == [("id", "int64", False), ("age", "int64", True), ("email", "string", False), ("name", "string", True)]
    assert ("pk", "id") in t.calls and a._key("Account") == "id"
    with pytest.raises(NotSupported):
        _lance().create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))


def test_lancedb_maps_cast_and_nullability_errors_to_rejected():
    a = _lance()
    a.create_schema(schemas.ACCOUNT_SCHEMA)
    t = a.db.tables["Account"]
    for err in (ValueError("Cast error: Cannot cast string 'thirty-0' to value of Int64 type"),
                RuntimeError("Invalid user input: Column email is non-nullable but the input contains null values")):
        t.fail = err
        with pytest.raises(Rejected):
            a.insert_record("Account", {"id": 1})
    t.fail = OSError("No space left on device")
    with pytest.raises(OSError):
        a.insert_record("Account", {"id": 1})


def test_lancedb_describe_clean_from_schema_and_list_indices():
    a = _lance()
    a.create_schema(schemas.COMMERCE)
    rows = schemas.commerce_rows(60)
    for e in schemas.COMMERCE.entities:
        a.insert_records(e.name, rows[e.name], 500)
    got = a.describe_clean()
    want = {f for f in TRUTH if f[0] not in ("unique", "relation")}
    assert got.facts == want
    assert "unenforced-primary-key" in got.raw_sample and got.round_trips == 1 + 2 * 6


def test_lancedb_changes_use_schema_evolution():
    a = _lance()
    a.create_schema(schemas.POPULATED)
    t = a.db.tables["Member"]
    assert a.change_type("Member", "signup_year", "str") == Support.BUILTIN
    assert t.calls[-3:] == [("add_columns", {"signup_year__str": "arrow_cast(signup_year, 'Utf8')"}), ("drop_columns", ["signup_year"]),
                            ("alter_columns", ({"path": "signup_year__str", "rename": "signup_year"},))]
    assert a.take_method_checks()[0][0]
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert t.calls[-1] == ("alter_columns", ({"path": "city", "rename": "town"},))
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.EMULATED  # filled, not required
    assert t.calls[-1] == ("add_columns", {"tier": "arrow_cast('basic', 'Utf8')"})
    assert not a.index_usable("Member", "town")
    a.create_index("Member", "town")
    assert t.calls[-1] == ("index", "town", "BITMAP") and a.index_usable("Member", "town")


def test_lancedb_missing_non_nullable_column_is_a_rejection():
    """Omitting a non-nullable column fails the append ("Append with different
    schema: fields did not match, missing=[email]", seen at the first smoke)."""
    a = _lance()
    a.create_schema(schemas.ACCOUNT_SCHEMA)
    t = a.db.tables["Account"]
    t.fail = RuntimeError("lance error: Append with different schema: fields did not match, missing=[email], unexpected=[]")
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 1})


def test_lancedb_drifting_documents_are_accepted_or_refused_by_lancedb(tmp_path):
    """Embedded, on a temporary directory: the table takes its types from the
    first document; a batch the schema refuses is retried per document, and
    every refused document is counted, not stored."""
    pytest.importorskip("lancedb")
    from rbench.adapters.lancedb import LanceDBAdapter

    a = LanceDBAdapter({"path": str(tmp_path / "db")})
    a.connect()
    docs = [{"customer_id": 1, "name": "a", "age": 3},
            {"customer_id": "100", "name": "b", "age": 4},  # a numeric string casts to int64
            {"customer_id": 2, "name": "c", "age": "old"},  # does not cast: refused
            {"customer_id": 3, "name": "d", "age": 5, "late": True}]  # a field the schema lacks: refused
    assert a.ingest_json("Customer", docs, batch_size=500) == 2
    [(ok, detail)] = a.take_method_checks()
    assert ok and "2 of 4 documents refused" in detail
    labels = a.describe_schema().labels
    assert set(labels["Customer"]) == {"customer_id", "name", "age"}
    assert a.ingest_json("Customer", [{"customer_id": 9, "name": "e", "age": 1}], batch_size=1) == 1
    assert not a.take_method_checks()  # nothing refused, table already there


def test_lancedb_schema_changes_retry_a_preempted_commit(monkeypatch):
    """A Merge preempted by a concurrent Append (the availability probe) is
    retried, as the error asks ("Retryable commit conflict ... Please retry")."""
    from rbench.adapters import lancedb as lmod

    a = _lance()
    a.create_schema(schemas.POPULATED)
    t = a.db.tables["Member"]
    real, fails = t.alter_columns, iter([True, False])

    def flaky(*args):
        if next(fails):
            raise RuntimeError("lance error: Retryable commit conflict for version 6: This Merge transaction was preempted by concurrent transaction Append at version 6. Please retry.")
        return real(*args)

    t.alter_columns = flaky
    monkeypatch.setattr(lmod.time, "sleep", lambda s: None)
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    assert t.calls[-1] == ("alter_columns", ({"path": "city", "rename": "town"},))
    t.alter_columns = lambda *a: (_ for _ in ()).throw(RuntimeError("lance error: corrupt manifest"))
    with pytest.raises(RuntimeError, match="corrupt"):
        a.rename_field("Member", "town", "city")


def test_surrealdb_rename_moves_the_index_on_the_old_field():
    """REMOVE FIELD refuses a field an index reads ("remove the index first",
    4.0): the index is removed before the move and built again on the new
    field, and the change waits for that build."""
    a = _surreal({"INFO FOR TABLE": [{"indexes": {"Member_city": "DEFINE INDEX Member_city ON Member FIELDS city", "Member_id": "DEFINE INDEX Member_id ON Member FIELDS id UNIQUE"}}],
                  "INFO FOR INDEX": [{"building": {"status": "ready"}}]})
    assert a.rename_field("Member", "city", "town") == Support.BUILTIN
    sql = [s for s, _ in a.sent]
    order = [next(i for i, s in enumerate(sql) if s.startswith(p)) for p in
             ("REMOVE INDEX Member_city", "UPDATE `Member`", "REMOVE FIELD `city`", "DEFINE INDEX Member_town ON Member FIELDS `town` CONCURRENTLY", "INFO FOR INDEX Member_town")]
    assert order == sorted(order)
    assert not any("REMOVE INDEX Member_id" in s for s in sql)
