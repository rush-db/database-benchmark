"""Query translation for the systems added on 2026-11-26 (Redis, Valkey,
Elasticsearch, ClickHouse, DuckDB, LanceDB). No Docker, no server."""

import pytest

COMBINED = ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0))
TYPES = {"tenant": "int", "category": "str", "price": "float", "active": "bool"}


def test_redisearch_filters():
    pytest.importorskip("numpy")
    from rbench.adapters._redisearch import query_filter, tag, text_query

    assert query_filter(None, TYPES) == "*"
    assert query_filter(("eq", "category", "books"), TYPES) == "@category:{books}"
    assert query_filter(("eq", "active", False), TYPES) == "@active:{false}"
    assert query_filter(("eq", "tenant", 7), TYPES) == "@tenant:[7 7]"
    # an IN over integers is one range per run of consecutive values
    assert query_filter(("in", "tenant", list(range(100))), TYPES) == "@tenant:[0 99]"
    assert query_filter(("in", "tenant", [1, 2, 5]), TYPES) == "(@tenant:[1 2] | @tenant:[5 5])"
    assert query_filter(("in", "category", ["a b", "c"]), TYPES) == r"@category:{a\ b | c}"
    # the suite's ranges are lo <= x < hi: exclusive upper bound
    assert query_filter(("range", "price", 1.0, 1.4), TYPES) == "@price:[1.0 (1.4]"
    assert query_filter(("range", "price", None, 100.0), TYPES) == "@price:[-inf (100.0]"
    assert query_filter(COMBINED, TYPES) == "(@active:{true} @category:{music} @price:[-inf (100.0])"
    assert tag("x-y.z") == r"x\-y\.z"
    assert text_query("What is BRCA1's role?") == "(What | is | BRCA1 | s | role)"
    # valkey-search rejects a stop word inside an OR, so the valkey adapter leaves them out
    from rbench.adapters.valkey import ValkeyAdapter

    assert text_query("A Direct Search Method to solve", ValkeyAdapter.TEXT_STOPWORDS) == "(Direct | Search | Method | solve)"


def test_redisearch_replies():
    pytest.importorskip("numpy")
    from rbench.adapters._redisearch import RediSearchAdapter

    knn = [2, b"v:7", [b"dist", b"0.25"], b"v:3", [b"dist", b"0.5"]]
    assert RediSearchAdapter._parse_search(knn, "dist") == [(7, 0.25), (3, 0.5)]
    assert RediSearchAdapter._parse_hybrid([2, [b"__key", b"d:1", b"__score", b"0.03"], [b"__key", b"d:9"]]) == [1, 9]
    # Redis 8.10 over RESP2: a flat map (FT.HYBRID reply)
    flat = [b"total_results", 4, b"results", [[b"__key", b"h:0"], [b"__key", b"h:1"]], b"warnings", [], b"execution_time", b"0.77"]
    assert RediSearchAdapter._parse_hybrid(flat) == [0, 1]


def test_redisearch_unindexed_filter_is_not_supported():
    pytest.importorskip("numpy")
    from rbench.adapters.base import NotSupported
    from rbench.adapters.redisdb import RedisAdapter

    a = RedisAdapter({})
    a._indexed["bench_filter"] = ()
    with pytest.raises(NotSupported):
        a._check_filterable("bench_filter", ("eq", "category", "books"))
    a._check_filterable("bench_filter", None)


def test_valkey_text_needs_search_13():
    from rbench.adapters.base import NotSupported
    from rbench.adapters.valkey import ValkeyAdapter

    a = ValkeyAdapter({})
    a.search_version = (1, 2, 1)
    with pytest.raises(NotSupported):
        a._text_supported()
    a.search_version = (1, 3, 0)
    a._text_supported()


def test_redisearch_connects_with_resp2(monkeypatch):
    """The FT.* replies are parsed as RESP2; redis-py 8 defaults to RESP3, where
    FT.SEARCH returns a map (KeyError: 1 at the first smoke)."""
    redis = pytest.importorskip("redis")
    from rbench.adapters.redisdb import RedisAdapter

    seen = {}

    class R:
        def __init__(self, **kw): seen.update(kw)
        def ping(self): pass

    monkeypatch.setattr(redis, "Redis", R)
    RedisAdapter({}).connect()
    assert seen["protocol"] == 2


def test_valkey_search_version_is_byte_packed():
    """MODULE LIST ver for valkey-search is major << 16 | minor << 8 | patch
    (vmsdk ValkeyVersion): 66049 is 1.2.1, not 6.60.49."""
    from rbench.adapters.valkey import search_version

    mods = [{b"name": b"json", b"ver": 10003}, {b"name": b"search", b"ver": 66049}]
    assert search_version(mods) == (1, 2, 1)
    assert search_version([{"name": "search", "ver": 0x010300}]) == (1, 3, 0)
    assert search_version([]) == (0, 0, 0)


def _cmds(a):
    sent = []
    a._cmd = lambda *args: sent.append(args) or [0]
    return sent


def test_valkey_query_grammar_differs_from_redis():
    """valkey-search 1.2.1: no SORTBY on the KNN alias (KNN replies come in
    distance order), no match-all non-vector query, FT.AGGREGATE sees only
    LOADed fields and GROUPBY needs a property."""
    pytest.importorskip("numpy")
    from rbench.adapters.base import AggQuery
    from rbench.adapters.redisdb import RedisAdapter
    from rbench.adapters.valkey import ValkeyAdapter

    for cls, sortby in ((RedisAdapter, True), (ValkeyAdapter, False)):
        a = cls({})
        a._types["v"] = {"tenant": "int"}
        sent = _cmds(a)
        a._knn("v", [0.1, 0.2], 3)
        assert ("SORTBY" in sent[0]) is sortby

    v = ValkeyAdapter({})
    assert v._match_all({"fare": "float", "payment": "str"}) == "-@payment:{rbench_matches_no_key}"
    assert v._match_all({"fare": "float"}) == "-@fare:[-inf -inf]"
    assert RedisAdapter({})._match_all({"payment": "str"}) == "*"

    for cls in (RedisAdapter, ValkeyAdapter):
        a = cls({})
        a._indexed["trips"] = ()
        a._types["trips"] = {"payment": "str", "fare": "float"}
        sent = _cmds(a)
        a.aggregate(AggQuery(table="trips", group_by=["payment"], aggs={"n": ("count", None), "s": ("sum", "fare")}, filter=None))
        a.aggregate(AggQuery(table="trips", group_by=[], aggs={"n": ("count", None)}, filter=None))
        grouped, total = sent
        if cls is RedisAdapter:
            assert grouped[2] == "*" and "LOAD" not in grouped and total[3:5] == ("GROUPBY", 0)
        else:
            assert grouped[2] == "-@payment:{rbench_matches_no_key}"
            assert grouped[3:7] == ("LOAD", 2, "@payment", "@fare")
            assert total[3:10] == ("APPLY", "1", "AS", "__all", "GROUPBY", 1, "@__all")


def test_elasticsearch_filters_and_series():
    from rbench.adapters.elasticsearch import ElasticsearchAdapter, es_filter

    assert es_filter(None) == {"match_all": {}}
    assert es_filter(("eq", "category", "books")) == {"term": {"category": "books"}}
    assert es_filter(("in", "tenant", [1, 2])) == {"terms": {"tenant": [1, 2]}}
    assert es_filter(("range", "price", 1.0, 1.4)) == {"range": {"price": {"gte": 1.0, "lt": 1.4}}}
    assert es_filter(("range", "price", None, 100.0)) == {"range": {"price": {"lt": 100.0}}}
    assert es_filter(COMBINED)["bool"]["filter"][0] == {"term": {"active": True}}
    a = ElasticsearchAdapter({})
    series = a.vector_series([16, 512, 20000])
    assert series[0].exact and series[1].build == {}  # the vendor default index type
    assert [p["num_candidates"] for p in series[1].sweep] == [16, 512, 10000]  # capped at the documented limit
    # the exact series stores vectors without an index; the default series sends no index_options
    assert a._vector_mapping(8, "cosine", "flat", {}) == {"type": "dense_vector", "dims": 8, "index": False}
    assert "index_options" not in a._vector_mapping(8, "cosine", "hnsw", {})
    assert a._vector_mapping(8, "cosine", "hnsw", {"type": "int8_hnsw"})["index_options"] == {"type": "int8_hnsw"}


def test_clickhouse_sql():
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.clickhouse import ClickHouseAdapter, canonical, sql_filter

    assert sql_filter(None) == "1"
    assert sql_filter(("eq", "category", "it's")) == "`category` = 'it\\'s'"
    assert sql_filter(("in", "tenant", [1, 2])) == "`tenant` IN (1, 2)"
    assert sql_filter(("range", "price", 1.0, 1.4)) == "(`price` >= 1.0 AND `price` < 1.4)"
    assert sql_filter(COMBINED) == "(`active` = true AND `category` = 'music' AND (`price` < 100.0))"
    assert [canonical(t) for t in ("Nullable(Int64)", "LowCardinality(String)", "Bool", "Array(JSON)", "JSON")] == ["number", "string", "boolean", "array", "object"]
    a = ClickHouseAdapter({})
    spec = VectorCollectionSpec("v", 4, "cosine", "hnsw")
    assert a._vector_sql(spec, None, 10) == "SELECT doc_id FROM `rbench`.`v` ORDER BY cosineDistance(embedding, {q:Array(Float32)}) ASC LIMIT 10"
    assert "WHERE `tenant` IN (0)" in a._vector_sql(spec, ("in", "tenant", [0]), 10)


def test_duckdb_sql_and_types():
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.duckdb import DuckDBAdapter, _top_level, canonical, sql_filter

    assert sql_filter(("eq", "category", "it's")) == "\"category\" = 'it''s'"
    assert sql_filter(COMBINED) == "(\"active\" = true AND \"category\" = 'music' AND (\"price\" < 100.0))"
    assert [canonical(t) for t in ("BIGINT", "VARCHAR", "BOOLEAN", "JSON", "STRUCT(a INTEGER)", "INTEGER[]")] == ["number", "string", "boolean", "mixed", "object", "array"]
    assert _top_level('{"a":"BIGINT","b":{"c":"VARCHAR"},"d":["DOUBLE"]}') == {"a": "BIGINT", "b": "{", "d": "["}
    a = DuckDBAdapter({})
    spec = VectorCollectionSpec("v", 4, "cosine", "hnsw")
    # the HNSW rewrite needs ORDER BY <distance> LIMIT k; exact on an indexed table must not match it
    assert a._vector_sql(spec, None, 10).endswith("ORDER BY array_cosine_distance(embedding, $1::FLOAT[4]) LIMIT 10")
    assert "+ 0 LIMIT" in a._vector_sql(spec, None, 10, scan=True)


def test_lancedb_series_and_filters():
    from rbench.adapters.lancedb import LanceDBAdapter

    a = LanceDBAdapter({})
    series = a.vector_series([16, 64])
    assert series[0].exact and {s.quantization for s in series[1:]} == {"pq", "sq8"}  # both index types are quantized
    assert LanceDBAdapter._where(None) is None
    assert LanceDBAdapter._where(("in", "tenant", [1, 2])) == '"tenant" IN (1, 2)'


def test_clickhouse_csv_command_survives_the_shell(monkeypatch, tmp_path):
    """The query names `db`.`table` in backticks: unquoted inside sh -c they are
    command substitution ("rbench: not found" at the first smoke)."""
    import shlex
    import subprocess

    pytest.importorskip("clickhouse_connect")
    from rbench.adapters import clickhouse

    monkeypatch.setenv("RBENCH_DATA", str(tmp_path))
    csv = tmp_path / "trips-2000.csv"
    csv.write_text("a\n1\n2\n")
    a = clickhouse.ClickHouseAdapter({})
    a.db = "rbench"
    monkeypatch.setattr(a, "create_table", lambda t, c: None)
    monkeypatch.setattr(a, "_server_container", lambda: "c")
    seen = []
    monkeypatch.setattr(clickhouse.subprocess, "run", lambda cmd, **kw: seen.append(cmd) or subprocess.CompletedProcess(cmd, 0, "", ""))
    assert a.ingest_csv("trips", str(csv), {"a": "int"}) == 2
    script = seen[0][-1]
    words = shlex.split(script.split(" < ")[0])
    assert words[words.index("--query") + 1] == f"INSERT INTO {a._t('trips')} FORMAT CSVWithNames"
    assert script.endswith("< /bench-data/trips-2000.csv")


def test_redisearch_exact_on_a_graph_index():
    """The filtering area runs its exact series on the HNSW collection: a plain
    KNN there is approximate (Valkey's exact filtered recall was 0.92). Redis
    forces brute force over the filtered keys (HYBRID_POLICY ADHOC_BF);
    valkey-search 1.2.1 has no such policy."""
    pytest.importorskip("numpy")
    from rbench.adapters.base import NotSupported
    from rbench.adapters.redisdb import RedisAdapter
    from rbench.adapters.valkey import ValkeyAdapter

    class Spec:
        name = "f"

    r = RedisAdapter({})
    r._types["f"], r._indexed["f"], r._vindex["f"] = {"tenant": "int"}, ("tenant",), "hnsw"
    sent = _cmds(r)
    r.vector_search(Spec, [0.1, 0.2], 10, filter=("eq", "tenant", 1), exact=True)
    assert "HYBRID_POLICY ADHOC_BF" in sent[0][2] and "EF_RUNTIME" not in sent[0][2]
    with pytest.raises(NotSupported):
        r.vector_search(Spec, [0.1, 0.2], 10, exact=True)
    r._vindex["f"] = "flat"  # a FLAT index is exact as it is
    r.vector_search(Spec, [0.1, 0.2], 10, exact=True)
    assert "HYBRID_POLICY" not in sent[-1][2]

    v = ValkeyAdapter({})
    v.search_version = (1, 2, 1)
    v._types["f"], v._indexed["f"], v._vindex["f"] = {"tenant": "int"}, ("tenant",), "hnsw"
    _cmds(v)
    with pytest.raises(NotSupported, match="FLAT"):
        v.vector_search(Spec, [0.1, 0.2], 10, filter=("eq", "tenant", 1), exact=True)


@pytest.mark.parametrize("plan", ["HNSW_INDEX_SCAN v", "│ ╭─ Hnsw Index Scan ─╮ │"])  # DuckDB 1.x, 2.0
def test_duckdb_plan_check_reads_both_renderers(plan):
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.duckdb import DuckDBAdapter

    a = DuckDBAdapter({})
    a._planned = set()
    a._q = lambda sql, params=None: [("physical_plan", plan)]
    spec = VectorCollectionSpec(name="v", dims=3, metric="cosine", index="hnsw", index_params={}, payload_fields={})
    a._check_plan(spec, "SELECT 1", exact=False, filter=None)
    a._check_plan(spec, "SELECT 1", exact=True, filter=None)
    assert [ok for ok, _ in a.take_method_checks()] == [True, False]  # used by ANN; exact must not use it
