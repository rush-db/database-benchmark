"""Schema area, series 2-6, for the vector and search systems (Qdrant,
Weaviate, Milvus, Redis and Valkey, HelixDB): the statements and calls each
adapter builds, the mapping of schema violations to Rejected, the facts read
from an introspection response, and the rules that are not supported. The
clients are fakes or httpx mock transports; no servers.

Representative responses are shaped after each vendor's API reference at the
pinned version (cited per test); values are the suite's own schemas."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from rbench.adapters.base import FieldDef, NotSupported, Rejected, Support
from rbench.datasets import schemas


class Recorder:
    """A fake client: records every call, answers from `answers` by method name."""

    def __init__(self, **answers: Any):
        self.calls: list[tuple[str, tuple, dict]] = []
        self.answers = answers

    def __getattr__(self, name: str):
        def call(*args, **kwargs):
            self.calls.append((name, args, kwargs))
            a = self.answers.get(name)
            if isinstance(a, Exception):
                raise a
            return a(*args, **kwargs) if callable(a) else a

        return call

    def named(self, name: str) -> list[tuple[tuple, dict]]:
        return [(a, k) for n, a, k in self.calls if n == name]


def _mock_http(routes: dict[tuple[str, str], Any], seen: list | None = None) -> httpx.Client:
    def handler(req: httpx.Request) -> httpx.Response:
        if seen is not None:
            seen.append((req.method, req.url.path, req.content))
        body = routes[(req.method, req.url.path)]
        return httpx.Response(200, json=body) if not isinstance(body, httpx.Response) else body

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://db")


# --- Qdrant ------------------------------------------------------------------

def _qdrant():
    pytest.importorskip("qdrant_client")
    from rbench.adapters.qdrant import QdrantAdapter

    a = QdrantAdapter({})
    a.client = Recorder(collection_exists=False)
    return a


def test_qdrant_enforces_nothing_and_declares_indexes():
    a = _qdrant()
    for rule in ("type", "required", "unique"):
        with pytest.raises(NotSupported, match="schemaless"):
            a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
    a.client = Recorder(collection_exists=False)
    a.create_schema(schemas.COMMERCE)
    created = [args[0] for args, _ in a.client.named("create_collection")]
    assert created == [e.name for e in schemas.COMMERCE.entities]
    idx = {(args[0], args[1]) for args, _ in a.client.named("create_payload_index")}
    assert idx == {("Customer", "city"), ("Order", "placed_year"), ("Review", "stars")}


def test_qdrant_describe_clean_reads_payload_schema_and_sample():
    # REST shapes: GET /collections, GET /collections/{name} (result.payload_schema),
    # POST /collections/{name}/points/query (result.points), API reference v1.20.
    a = _qdrant()
    a.http = _mock_http({
        ("GET", "/collections"): {"result": {"collections": [{"name": "Customer"}]}},
        ("GET", "/collections/Customer"): {"result": {"status": "green", "points_count": 2,
                                                       "payload_schema": {"city": {"data_type": "keyword", "points": 2}}}},
        ("POST", "/collections/Customer/points/query"): {"result": {"points": [
            {"id": 0, "payload": {"id": 0, "email": "c0@example.org", "name": "customer 0", "city": "Oslo", "signup_year": 2015}},
            {"id": 1, "payload": {"id": 1, "email": "c1@example.org", "name": "customer 1", "city": "Lima", "signup_year": 2020}},
        ]}},
    })
    d = a.describe_clean()
    assert ("index", "Customer", "city") in d.facts and ("type", "Customer", "signup_year", "int") in d.facts
    assert ("type", "Customer", "city", "str") in d.facts and ("entity", "Customer") in d.facts
    assert not {f for f in d.facts if f[0] in ("key", "required", "unique", "relation")}
    assert d.round_trips == 3 and d.raw_bytes == len(d.raw_sample.encode())


def test_qdrant_changes():
    """A type change and a rename are one server-side set_payload per distinct
    value (filtered on it), not one operation per point; the scroll skips
    points without the field (the schema probe's rows)."""
    from qdrant_client import models as m

    a = _qdrant()
    pts = [m.Record(id=i, payload={"signup_year": 2010 + i % 2}) for i in range(4)]
    a.client = Recorder(scroll=(pts, None), get_collection=type("I", (), {"payload_schema": {}})())
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    assert a.client.named("batch_update_points") == []
    (_, scroll_kw), = a.client.named("scroll")
    assert scroll_kw["scroll_filter"].must_not[0].is_empty.key == "signup_year"
    sets = a.client.named("set_payload")
    assert [kw["payload"] for _, kw in sets] == [{"signup_year": "2010"}, {"signup_year": "2011"}]
    assert [kw["points"].filter.must[0].match.value for _, kw in sets] == [2010, 2011]

    a.client = Recorder(scroll=([m.Record(id=5, payload={"city": "Oslo"}), m.Record(id=6, payload={"city": "Lima"})], None), get_collection=type("I", (), {"payload_schema": {}})())
    assert a.rename_field("Member", "city", "town") == Support.EMULATED
    assert [kw["payload"] for _, kw in a.client.named("set_payload")] == [{"town": "Lima"}, {"town": "Oslo"}]
    (_, kw), = a.client.named("delete_payload")
    assert kw["keys"] == ["city"] and kw["points"] == m.FilterSelector(filter=m.Filter())

    a.client = Recorder()
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.EMULATED  # filled, not required afterwards
    (args, kw), = a.client.named("set_payload")
    assert kw["payload"] == {"tier": "basic"}
    assert kw["points"].filter.must[0].is_empty.key == "tier"


def test_qdrant_change_falls_back_to_per_point_for_floats():
    from qdrant_client import models as m

    a = _qdrant()
    pts = [m.Record(id=i, payload={"score": 0.5 + i}) for i in range(3)]
    a.client = Recorder(scroll=(pts, None), get_collection=type("I", (), {"payload_schema": {}})())
    assert a.change_type("Member", "score", "str") == Support.EMULATED
    (_, kw), = a.client.named("batch_update_points")
    assert [o.set_payload.points for o in kw["update_operations"]] == [[0], [1], [2]]


def test_qdrant_change_stops_at_the_deadline():
    import time

    from qdrant_client import models as m

    a = _qdrant()
    a.client = Recorder(scroll=([m.Record(id=1, payload={"signup_year": 2010})], None))
    a.deadline = time.monotonic() - 1
    with pytest.raises(TimeoutError):
        a.change_type("Member", "signup_year", "str")


def test_qdrant_sends_no_empty_batch():
    """1.20 rejects batch_update_points with no operations (INVALID_ARGUMENT,
    "operations: value [] invalid"); a field no point carries sends nothing."""
    from qdrant_client import models as m

    a = _qdrant()
    a.client = Recorder(scroll=([m.Record(id=1, payload={})], None), get_collection=type("I", (), {"payload_schema": {}})())
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    assert a.client.named("batch_update_points") == [] and a.client.named("set_payload") == []


def test_qdrant_index_usable_needs_listing_and_green():
    from qdrant_client import models as m

    a = _qdrant()
    info = lambda schema, status: type("I", (), {"payload_schema": schema, "status": status})()  # noqa: E731
    a.client = Recorder(get_collection=info({}, m.CollectionStatus.GREEN))
    assert not a.index_usable("Member", "city")
    a.client = Recorder(get_collection=info({"city": object()}, m.CollectionStatus.YELLOW))
    assert not a.index_usable("Member", "city")
    a.client = Recorder(get_collection=info({"city": object()}, m.CollectionStatus.GREEN))
    assert a.index_usable("Member", "city")


# --- Weaviate ----------------------------------------------------------------

def _weaviate():
    pytest.importorskip("weaviate")
    from rbench.adapters.weaviate import WeaviateAdapter

    a = WeaviateAdapter({})
    return a


class _Col(Recorder):
    def __init__(self, **answers):
        super().__init__(**answers)
        self.data = Recorder(**answers)
        self.config = Recorder()


def test_weaviate_type_enforced_required_and_unique_not():
    a = _weaviate()
    for rule in ("required", "unique"):
        with pytest.raises(NotSupported, match="no required or unique"):
            a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
    cols = Recorder()
    a.client = type("C", (), {"collections": cols})()
    a.create_schema(schemas.COMMERCE)
    by_name = {args[0]: kw for args, kw in cols.named("create")}
    assert list(by_name) == [e.name for e in schemas.COMMERCE.entities]
    # The key is the object UUID; `id` (reserved) is not a property.
    assert "id" not in {p.name for p in by_name["Customer"]["properties"]}
    city = next(p for p in by_name["Customer"]["properties"] if p.name == "city")
    email = next(p for p in by_name["Customer"]["properties"] if p.name == "email")
    assert city.indexFilterable and not email.indexFilterable
    refs = {(r.name, r.target_collection) for r in by_name["OrderItem"]["references"]}
    assert refs == {("part_of", "Order"), ("of_product", "Product")}


def test_weaviate_insert_maps_422_invalid_object_to_rejected():
    from weaviate.exceptions import UnexpectedStatusCodeError

    a = _weaviate()

    def resp(code: int, msg: str) -> UnexpectedStatusCodeError:
        return UnexpectedStatusCodeError("Object was not added", httpx.Response(code, json={"error": [{"message": msg}]}))

    bad = resp(422, "invalid object: invalid integer property 'age' on class 'Account': requires an integer, the given value is 'thirty-0'")
    col = _Col(insert=bad)
    a.client = type("C", (), {"collections": Recorder(use=col)})()
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 7, "age": "thirty-0", "email": "x@example.org"})
    (_, kw), = col.data.named("insert")
    assert kw["uuid"].int == 7 and "id" not in kw["properties"]
    taken = _Col(insert=resp(422, "id '00000000-0000-0000-0000-000000000007' already exists"))
    a.client = type("C", (), {"collections": Recorder(use=taken)})()
    with pytest.raises(UnexpectedStatusCodeError):
        a.insert_record("Account", {"id": 7, "age": 30, "email": "x@example.org"})


def test_weaviate_describe_clean_from_schema_and_aliases():
    # GET /v1/schema (classes[].properties[] with dataType and index flags) and
    # GET /v1/aliases ({"aliases": [{"alias", "class"}]}), OpenAPI spec v1.40.5.
    a = _weaviate()
    a.http = _mock_http({
        ("GET", "/v1/schema"): {"classes": [
            {"class": "Customer", "properties": [
                {"name": "email", "dataType": ["text"], "indexFilterable": False, "indexSearchable": False},
                {"name": "city", "dataType": ["text"], "indexFilterable": True},
                {"name": "signup_year", "dataType": ["int"], "indexFilterable": False, "indexRangeFilters": False},
            ]},
            {"class": "Order_v2", "properties": [
                {"name": "total", "dataType": ["number"], "indexFilterable": False},
                {"name": "placed_by", "dataType": ["Customer"]},
            ]},
        ]},
        ("GET", "/v1/aliases"): {"aliases": [{"alias": "Order", "class": "Order_v2"}]},
    })
    d = a.describe_clean()
    assert ("relation", "Order", "Customer") in d.facts and ("entity", "Order") in d.facts
    assert ("index", "Customer", "city") in d.facts and ("index", "Customer", "email") not in d.facts
    assert ("type", "Order", "total", "float") in d.facts and ("field", "Order", "placed_by") not in d.facts
    assert not {f for f in d.facts if f[0] == "key"} and d.round_trips == 2


def test_weaviate_index_lifecycle_uses_runtime_reindex():
    a = _weaviate()
    a.client = type("C", (), {"alias": Recorder(get=None)})()
    seen: list = []
    a.http = _mock_http({
        ("PUT", "/v1/schema/Member/properties/city/index/filterable"): httpx.Response(202, json={"taskId": "t1", "status": "STARTED"}),
        ("GET", "/v1/schema/Member/indexes"): {"collection": "Member", "properties": [
            {"name": "city", "indexes": [{"type": "filterable", "status": "indexing", "progress": 0.4, "taskId": "t1"}]}]},
    }, seen)
    a.create_index("Member", "city")
    assert seen[0][:2] == ("PUT", "/v1/schema/Member/properties/city/index/filterable") and json.loads(seen[0][2]) == {}
    assert not a.index_usable("Member", "city")
    a.http = _mock_http({("GET", "/v1/schema/Member/indexes"): {"properties": [{"name": "city", "indexes": [{"type": "filterable", "status": "ready"}]}]}})
    assert a.index_usable("Member", "city")


# --- Milvus ------------------------------------------------------------------

def _milvus():
    pytest.importorskip("pymilvus")
    from rbench.adapters.milvus import MilvusAdapter

    return MilvusAdapter({})


def test_milvus_schema_typed_nullable_and_unique_not_supported():
    a = _milvus()
    with pytest.raises(NotSupported, match="unique"):
        a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))

    class IP(list):
        def add_index(self, field, **kw):
            self.append((field, kw))

    a.client = Recorder(prepare_index_params=lambda: IP())
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("type",))
    (args, kw), = a.client.named("create_collection")
    fields = {f.name: f for f in kw["schema"].fields}
    assert fields["id"].is_primary and not fields["email"].nullable and fields["age"].nullable
    assert fields["age"].dtype.name == "INT64" and fields["email"].dtype.name == "VARCHAR"
    a.client = Recorder(prepare_index_params=lambda: IP())
    a.create_schema(schemas.COMMERCE)
    ips = {args[0]: kw["index_params"] for args, kw in a.client.named("create_collection")}
    assert ("city", {"index_type": "INVERTED", "index_name": "city"}) in ips["Customer"]


def test_milvus_insert_maps_client_schema_check_to_rejected():
    from pymilvus.exceptions import DataNotMatchException, MilvusException

    a = _milvus()
    a.client = Recorder(insert=DataNotMatchException(message="Insert missed an field `email` to collection without set nullable==true or set default_value"))
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 1, "age": 30})
    a.client = Recorder(insert=MilvusException(message="server unavailable"))
    with pytest.raises(MilvusException):
        a.insert_record("Account", {"id": 1, "age": 30, "email": "a@example.org"})


def test_milvus_describe_clean_from_describe_collection():
    # describe_collection and describe_index dicts as pymilvus 3.0.2 builds
    # them (client/abstract.py FieldSchema.dict, grpc_handler.describe_index).
    from pymilvus import DataType

    a = _milvus()
    desc = {"collection_name": "Customer", "aliases": [], "fields": [
        {"name": "id", "type": DataType.INT64, "is_primary": True},
        {"name": "_v", "type": DataType.FLOAT_VECTOR, "params": {"dim": 2}},
        {"name": "email", "type": DataType.VARCHAR, "params": {"max_length": 1024}},
        {"name": "city", "type": DataType.VARCHAR, "nullable": True},
        {"name": "signup_year", "type": DataType.INT64, "nullable": True},
    ]}
    a.client = Recorder(list_collections=["Customer"], describe_collection=desc, list_indexes=["_v", "city"],
                        describe_index=lambda name, index_name: {"field_name": index_name, "index_name": index_name, "state": "Finished"})
    d = a.describe_clean()
    assert ("key", "Customer", "id") in d.facts and ("required", "Customer", "email") in d.facts
    assert ("required", "Customer", "city") not in d.facts and ("index", "Customer", "city") in d.facts
    assert ("field", "Customer", "_v") not in d.facts and ("index", "Customer", "_v") not in d.facts
    assert ("type", "Customer", "signup_year", "int") in d.facts and d.round_trips == 5


def test_milvus_add_field_with_default_and_index_status():
    a = _milvus()
    a.client = Recorder(describe_alias={"alias": "Member"})
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.BUILTIN  # the server fills the default for later writes too
    (args, kw), = a.client.named("add_collection_field")
    assert args[:2] == ("Member", "tier") and kw["nullable"] and kw["default_value"] == "basic"
    a.client = Recorder(describe_alias={"alias": "Member", "collection_name": "Member_v2"},
                        describe_index={"state": "InProgress", "pending_index_rows": 10})
    assert not a.index_usable("Member", "city")
    assert a.client.named("describe_index")[0][0][0] == "Member_v2"
    a.client = Recorder(describe_alias={"alias": "Member"}, describe_index={"state": "Finished", "pending_index_rows": 0})
    assert a.index_usable("Member", "city")


# --- Redis and Valkey ---------------------------------------------------------

class FakeRedis:
    """Records commands; answers FT.* / JSON.GET from a table and SCAN from keys."""

    def __init__(self, answers: dict[str, Any], keys: list[bytes] = ()):
        self.answers, self.keys, self.sent = answers, list(keys), []

    def execute_command(self, *args):
        self.sent.append(args)
        a = self.answers.get(args[0])
        return a(*args) if callable(a) else a

    def scan(self, cursor=0, match=None, count=None, _type=None):
        self.sent.append(("SCAN", match, _type))
        return 0, [k for k in self.keys if match is None or k.decode().startswith(match.rstrip("*"))]

    def pipeline(self, transaction=False):
        outer = self

        class P:
            def __init__(self):
                self.q = []

            def execute_command(self, *args):
                self.q.append(args)

            def execute(self):
                return [outer.execute_command(*c) for c in self.q]

        return P()


def _redis(cls="redis"):
    from rbench.adapters.redisdb import RedisAdapter
    from rbench.adapters.valkey import ValkeyAdapter

    return (RedisAdapter if cls == "redis" else ValkeyAdapter)({})


def test_redis_enforces_nothing_and_indexes_declared_fields_on_json():
    a = _redis()
    for rule in ("type", "required", "unique"):
        with pytest.raises(NotSupported, match="schemaless"):
            a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
    a.r = FakeRedis({})
    a.create_schema(schemas.COMMERCE)
    creates = [c for c in a.r.sent if c[0] == "FT.CREATE"]
    assert ("FT.CREATE", "Customer", "ON", "JSON", "PREFIX", 1, "Customer:", "SCHEMA", "$.city", "AS", "city", "TAG", "CASESENSITIVE") in creates
    assert ("FT.CREATE", "Review", "ON", "JSON", "PREFIX", 1, "Review:", "SCHEMA", "$.stars", "AS", "stars", "NUMERIC") in creates
    assert len(creates) == 3
    a.insert_record("Customer", {"id": 4, "city": "Oslo"})
    assert a.r.sent[-1] == ("JSON.SET", "Customer:4", "$", json.dumps({"id": 4, "city": "Oslo"}))


def test_redis_describe_clean_from_ft_info_and_sample():
    # FT.INFO as a RESP2 key/value list (index_definition with prefixes,
    # attributes with identifier/attribute/type), per the FT.INFO reference.
    info = [b"index_name", b"Customer", b"index_definition", [b"key_type", b"JSON", b"prefixes", [b"Customer:"]],
            b"attributes", [[b"identifier", b"$.city", b"attribute", b"city", b"type", b"TAG"]], b"num_docs", 2]
    docs = {b"Customer:0": '[{"id":0,"email":"c0@example.org","city":"Oslo","signup_year":2015}]',
            b"Order:0": '[{"id":0,"customer_id":0,"total":12.5}]'}
    a = _redis()
    a.r = FakeRedis({"FT._LIST": [b"Customer"], "FT.INFO": info, "JSON.GET": lambda _c, key, _p: docs[key]}, keys=list(docs))
    d = a.describe_clean()
    assert ("index", "Customer", "city") in d.facts and ("entity", "Order") in d.facts
    assert ("type", "Order", "total", "float") in d.facts and ("type", "Customer", "signup_year", "int") in d.facts
    assert not {f for f in d.facts if f[0] in ("key", "required", "unique", "relation")}


def test_redis_changes_are_scan_and_json_set():
    a = _redis()
    a.r = FakeRedis({"JSON.GET": lambda _c, key, path: "[2015]", "FT._LIST": []}, keys=[b"Member:0", b"Member:1"])
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    sets = [c for c in a.r.sent if c[0] == "JSON.SET"]
    assert sets == [("JSON.SET", b"Member:0", "$.signup_year", '"2015"'), ("JSON.SET", b"Member:1", "$.signup_year", '"2015"')]
    a.r = FakeRedis({"JSON.GET": lambda _c, key, path: '["Oslo"]', "FT._LIST": []}, keys=[b"Member:0"])
    assert a.rename_field("Member", "city", "town") == Support.EMULATED
    assert [c for c in a.r.sent if c[0] in ("JSON.SET", "JSON.DEL")] == [("JSON.SET", b"Member:0", "$.town", '"Oslo"'), ("JSON.DEL", b"Member:0", "$.city")]
    a.r = FakeRedis({}, keys=[b"Member:0"])
    assert a.add_required_field("Member", schemas.NEW_REQUIRED) == Support.EMULATED
    assert [c for c in a.r.sent if c[0] == "JSON.SET"] == [("JSON.SET", b"Member:0", "$.tier", '"basic"', "NX")]


def test_index_usable_reads_redis_and_valkey_progress_fields():
    a = _redis()
    a.r = FakeRedis({"FT.INFO": [b"indexing", 1, b"percent_indexed", b"0.4"]})
    assert not a.index_usable("Member", "city")
    a.r = FakeRedis({"FT.INFO": [b"indexing", 0, b"percent_indexed", b"1"]})
    assert a.index_usable("Member", "city")
    v = _redis("valkey")
    v.r = FakeRedis({"FT.INFO": [b"backfill_in_progress", b"1", b"backfill_complete_percent", b"0.3", b"state", b"backfill_in_progress"]})
    assert not v.index_usable("Member", "city")
    v.r = FakeRedis({"FT.INFO": [b"backfill_in_progress", b"0", b"backfill_complete_percent", b"1", b"state", b"ready"]})
    assert v.index_usable("Member", "city")
    v.create_index("Member", "city")
    assert v.r.sent[-1] == ("FT.CREATE", "Member_city", "ON", "JSON", "PREFIX", 1, "Member:", "SCHEMA", "$.city", "AS", "city", "TAG", "CASESENSITIVE")


# --- HelixDB -----------------------------------------------------------------

def _helix(responses):
    """HelixDB adapter whose cypher() and query() are captured."""
    from rbench.adapters.helixdb import HelixDBAdapter

    a = HelixDBAdapter({})
    a.sent = []

    def cypher(q, params=None, max_conflict_resends=None):
        a.sent.append(("cypher", q, params))
        r = responses(q, params)
        if isinstance(r, Exception):
            raise r
        return r

    def query(kind, entries, returns):
        a.sent.append(("query", kind, entries))
        return {"idx": {}, "op": {"status": "running"}}

    a.cypher, a.query = cypher, query
    return a


def test_helixdb_unique_index_only():
    a = _helix(lambda q, p: [])
    for rule in ("type", "required"):
        with pytest.raises(NotSupported, match="schemaless"):
            a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=("unique",))
    specs = [e[0][1]["create_index"]["spec"] for kind, *rest in a.sent if kind == "query" for e in [rest[1]]]
    assert {"node_range": {"label": "Account", "property": "id"}} in specs
    assert {"node_equality": {"label": "Account", "property": "email", "unique": True}} in specs


def test_helixdb_unique_violation_is_rejected():
    from rbench.adapters.helixdb import HelixError

    err = HelixError('HTTP 409 on /v2/cypher: {"error":"unique_constraint_violation","msg":"unique index already owns the value"}')
    a = _helix(lambda q, p: err if "CREATE" in q else [])
    with pytest.raises(Rejected):
        a.insert_record("Account", {"id": 1, "email": "user0@example.org"})
    a = _helix(lambda q, p: HelixError("HTTP 500 on /v2/cypher: internal") if "CREATE" in q else [])
    with pytest.raises(HelixError):
        a.insert_record("Account", {"id": 1, "email": "x@example.org"})


def test_helixdb_changes_are_key_ordered_cypher_batches():
    state = {"n": 0}

    def answer(q, p):
        state["n"] += 1
        return [[20000, 19999]] if state["n"] == 1 else [[0, None]]

    a = _helix(answer)
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    q1, q2 = [s for s in a.sent if s[0] == "cypher"]
    assert q1[1] == "MATCH (n:Member) WHERE n.id > $lo WITH n ORDER BY n.id LIMIT 20000 SET n.signup_year = toString(n.signup_year) RETURN count(n), max(n.id)"
    assert q2[2]["lo"] == 19999
    a = _helix(lambda q, p: [[0, None]])
    a.add_required_field("Member", FieldDef("tier", "str", required=True, default="basic"))
    assert "SET n.tier = coalesce(n.tier, $d)" in a.sent[0][1] and a.sent[0][2]["d"] == "basic"
    a = _helix(lambda q, p: [[0, None]] if "SET" in q else [])
    a.rename_field("Member", "city", "town")
    assert "SET n.town = n.city, n.city = null" in a.sent[0][1]


def test_helixdb_change_halves_its_batch_when_it_keeps_conflicting():
    """A change statement that keeps losing a retryable conflict to the probe
    writer is resent a few times, then split, not resent until the settle limit."""
    from rbench.adapters.helixdb import HelixError

    state = {"n": 0}

    def answer(q, p):
        state["n"] += 1
        if "LIMIT 20000" in q:
            return HelixError('HTTP 409 on /v2/cypher: {"error":"transaction_conflict","retryable":true}')
        return [[10000, 9999]] if state["n"] == 2 else [[0, None]]

    a = _helix(answer)
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    limits = [q[1].split("LIMIT ")[1].split()[0] for q in a.sent if q[0] == "cypher"]
    assert limits == ["20000", "10000", "10000"]


def test_helixdb_describe_clean_from_cypher_sample():
    rows = {
        "labels": [["Order"]],
        "props": [[{"id": 0, "customer_id": 3, "total": 12.5}]],
        "rels": [["PLACED_BY", "Customer"]],
    }
    a = _helix(lambda q, p: rows["labels"] if "DISTINCT labels" in q else rows["rels"] if "type(r)" in q else rows["props"])
    d = a.describe_clean()
    assert d.facts == {("entity", "Order"), ("field", "Order", "id"), ("type", "Order", "id", "int"), ("field", "Order", "customer_id"),
                       ("type", "Order", "customer_id", "int"), ("field", "Order", "total"), ("type", "Order", "total", "float"),
                       ("relation", "Order", "Customer")}
    assert d.round_trips == 3


def test_helixdb_resends_a_retryable_conflict_but_not_a_unique_violation(monkeypatch):
    """409 with retryable: true (transaction_conflict) committed nothing and is
    resent unchanged; 409 unique_constraint_violation (retryable: false) is not
    (docs: Query error reference, failure classes)."""
    from rbench.adapters import helixdb

    monkeypatch.setattr(helixdb.time, "sleep", lambda s: None)

    class R:
        def __init__(self, code, text):
            self.status_code, self.text = code, text

        def json(self):
            return {"rows": [[1]]}

    conflict = R(409, '{"error":"transaction_conflict","msg":"conflict","retryable":true}')
    unique = R(409, '{"error":"unique_constraint_violation","msg":"owned","retryable":false}')

    class Http:
        def __init__(self, replies):
            self.replies, self.sent = list(replies), 0

        def post(self, path, content):
            self.sent += 1
            return self.replies.pop(0)

    a = helixdb.HelixDBAdapter({})
    a.http = Http([conflict, conflict, R(200, "")])
    assert a.cypher("MATCH (n) SET n.x = 1") == [[1]] and a.http.sent == 3 and a.conflict_retries == 2
    a.http = Http([unique])
    with pytest.raises(helixdb.HelixError, match="unique_constraint_violation"):
        a.cypher("CREATE (n:Account {email: 'x'})")
    assert a.http.sent == 1
    monkeypatch.setattr(helixdb, "settle_s", lambda: 0.0)  # past the settle limit: raised
    a.http = Http([conflict, R(200, "")])
    with pytest.raises(helixdb.HelixError, match="transaction_conflict"):
        a.cypher("MATCH (n) SET n.x = 1")


def test_weaviate_index_lifecycle_is_not_supported_while_runtime_reindex_is_off():
    """1.40.5 refuses reindex submissions unless RUNTIME_REINDEX_ENABLED, a
    setting no configuration doc lists: no route, not an error."""
    a = _weaviate()
    a.client = type("C", (), {"alias": Recorder(get=None)})()
    a.http = _mock_http({("PUT", "/v1/schema/Member/properties/city/index/filterable"): httpx.Response(
        422, json={"error": [{"message": "runtime reindex is disabled; enable with RUNTIME_REINDEX_ENABLED=true"}]})})
    with pytest.raises(NotSupported, match="RUNTIME_REINDEX_ENABLED"):
        a.create_index("Member", "city")


def test_helixdb_link_and_delete_chunks_halve_on_the_deadline():
    from rbench.adapters.helixdb import HelixError

    def answer(q, p):
        if len((p or {}).get("rows", [])) > 2:
            return HelixError('HTTP 408 on /v2/cypher: {"error":"query_deadline_exceeded"}')
        return []

    a = _helix(answer)
    a._cypher_chunks("UNWIND $rows AS k MATCH (n:Member {id: k}) DETACH DELETE n", list(range(5)), batch=4, smallest=1)
    assert [len(p["rows"]) for kind, q, p in a.sent if kind == "cypher"] == [4, 2, 2, 1]
    a = _helix(lambda q, p: [])
    a.delete_records("Member", [1, 2])
    assert a.sent[0][1] == "UNWIND $rows AS k MATCH (n:Member {id: k}) DETACH DELETE n" and a.sent[0][2] == {"rows": [1, 2]}
