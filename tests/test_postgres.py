"""Translation tests for the PostgreSQL family (pgvector, ParadeDB, AGE) and
SereneDB: portable filters to SQL and Cypher, aggregations, and the
single-statement fusion SQL. The generated SQL runs in DuckDB (no Docker)
and is compared with the oracle and rbench.fusion."""

import random

import duckdb
import pytest

from rbench import fusion
from rbench.adapters._postgres import agg_sql, hybrid_sql, q, vec_literal, where_sql
from rbench.adapters.age import cypher_literal, cypher_where
from rbench.adapters.base import AggQuery, VectorCollectionSpec, matches
from rbench.adapters.serenedb import index_fields
from rbench.datasets import synthetic
from rbench.oracle import aggregate_rows, compare_agg

FILTERS = [
    ("eq", "category", "books"),
    ("eq", "active", True),
    ("in", "tenant", [1, 5, 9, 500]),
    ("in", "tenant", []),
    ("range", "price", 1.0, 1.4),
    ("range", "price", None, 100.0),
    ("range", "price", 500.0, None),
    ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0)),
]


def _duck(sql: str) -> str:
    return sql.replace("%s", "?")


def test_where_sql_shapes():
    assert where_sql(None) == ("TRUE", [])
    assert where_sql(("eq", "category", "books")) == ('"category" = %s', ["books"])
    assert where_sql(("in", "tenant", [1, 2])) == ('"tenant" IN (%s, %s)', [1, 2])
    assert where_sql(("in", "tenant", [])) == ("FALSE", [])
    assert where_sql(("range", "price", 1, None)) == ('("price" >= %s)', [1])
    assert where_sql(("range", "price", None, 2)) == ('("price" < %s)', [2])
    sql, params = where_sql(("and", ("eq", "a", 1), ("range", "b", 0, 5)))
    assert sql == '("a" = %s AND ("b" >= %s AND "b" < %s))' and params == [1, 0, 5]
    with pytest.raises(ValueError):
        where_sql(("like", "a", "x"))


def test_identifier_quoting():
    assert q('we"ird') == '"we""ird"'


@pytest.mark.parametrize("f", FILTERS)
def test_where_sql_matches_oracle(f):
    vs = synthetic.vector_set(400, 4, 1)
    con = duckdb.connect()
    con.execute("CREATE TABLE t (doc_id INTEGER, category TEXT, tenant BIGINT, price DOUBLE, active BOOLEAN)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?)", [[it.doc_id, *(it.payload[c] for c in ("category", "tenant", "price", "active"))] for it in vs.items])
    sql, params = where_sql(f)
    got = {r[0] for r in con.execute(_duck(f"SELECT doc_id FROM t WHERE {sql}"), params).fetchall()}
    assert got == {it.doc_id for it in vs.items if matches(f, it.payload)}


def test_agg_sql_matches_oracle():
    from rbench.disciplines.aggregations import QUERIES

    rows = synthetic.trips(1500)
    con = duckdb.connect()
    cols = list(synthetic.TRIP_COLUMNS)
    types = {"int": "BIGINT", "float": "DOUBLE", "str": "TEXT"}
    con.execute(f"CREATE TABLE trips ({', '.join(f'{q(c)} {types[t]}' for c, t in synthetic.TRIP_COLUMNS.items())})")
    con.executemany(f"INSERT INTO trips VALUES ({', '.join('?' * len(cols))})", [[r[c] for c in cols] for r in rows])
    for name, aq in QUERIES.items():
        sql, params, names = agg_sql(aq, "trips")
        got = [dict(zip(names, r)) for r in con.execute(_duck(sql), params).fetchall()]
        ok, detail = compare_agg(got, aggregate_rows(rows, aq), aq)
        assert ok, f"{name}: {detail}"


def test_agg_sql_shape():
    sql, params, names = agg_sql(AggQuery("t", ("v",), {"n": ("count", None), "d": ("count_distinct", "z")}, filter=("eq", "p", "card")), '"t"')
    assert sql == 'SELECT "v", count(*) AS "n", count(DISTINCT "z") AS "d" FROM "t" WHERE "p" = %s GROUP BY "v"'
    assert params == ["card"] and names == ["v", "n", "d"]


def test_vec_literal_round_trips_float32():
    import numpy as np

    v = np.random.default_rng(1).normal(size=16).astype(np.float32)
    back = np.asarray([float(x) for x in vec_literal(v.tolist()).strip("[]").split(",")], dtype=np.float32)
    assert (back == v).all()


def test_cypher_where():
    assert cypher_where(("eq", "city", "Lisbon"), "b") == "b.city = 'Lisbon'"
    assert cypher_where(("in", "age", [20, 30]), "b") == "b.age IN [20, 30]"
    assert cypher_where(("range", "age", 20, None), "b") == "(b.age >= 20)"
    assert cypher_where(("and", ("eq", "active", True), ("range", "age", None, 40)), "n") == "(n.active = true AND (n.age < 40))"
    assert cypher_literal("O'Brien") == "'O\\'Brien'"
    assert cypher_where(None, "b") == "true"


def _legs(rng: random.Random, n: int) -> list[tuple[int, float]]:
    ids = rng.sample(range(200), n)
    return sorted(((d, round(rng.uniform(-5, 5), 3)) for d in ids), key=lambda x: (-x[1], x[0]))


@pytest.mark.parametrize("seed", range(5))
@pytest.mark.parametrize("fu", ["rrf", "dbsf"])
def test_hybrid_sql_matches_fusion(seed, fu):
    rng = random.Random(seed)
    text, vec = _legs(rng, 40), _legs(rng, 40)
    con = duckdb.connect()
    con.execute("CREATE TABLE tl (id INTEGER, s DOUBLE)")
    con.execute("CREATE TABLE vl (id INTEGER, s DOUBLE)")
    con.executemany("INSERT INTO tl VALUES (?, ?)", text)
    con.executemany("INSERT INTO vl VALUES (?, ?)", vec)
    sql, params = hybrid_sql(
        "SELECT id, s FROM tl WHERE %s ORDER BY s DESC, id LIMIT %s", [True],
        "SELECT id, s FROM vl WHERE %s ORDER BY s DESC, id LIMIT %s", [True],
        k=10, fusion=fu, rrf_k=60,
    )  # fmt: skip
    got = [r[0] for r in con.execute(_duck(sql), params).fetchall()]
    if fu == "rrf":
        want = fusion.rrf([[d for d, _ in text], [d for d, _ in vec]], k=60, limit=10)
    else:
        want = fusion.dbsf([text, vec], limit=10)
    assert got == want


def test_serenedb_index_fields():
    spec = VectorCollectionSpec("v", 8, index="hnsw", index_params={"m": 16, "quant": "none"}, payload_fields={"category": "str", "tenant": "int"}, indexed_payload_fields=("tenant",))
    keys, include = index_fields(spec)
    assert keys == ["embedding hnsw (metric = 'cosine', m = 16, quant = 'none')", '"tenant"']
    assert include == ["doc_id", '"category"']


def test_pgvector_records_a_build_that_outgrew_maintenance_work_mem():
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.pgvector import PgvectorAdapter

    a = PgvectorAdapter({})
    spec = VectorCollectionSpec("v", 4)
    a._notices = ["hnsw graph no longer fits into maintenance_work_mem after 61234 tuples"]
    assert "maintenance_work_mem" in a.vector_build_info(spec)["build_notice"]
    a._notices = []
    assert a.vector_build_info(spec) == {}
