"""Filter translation for the document and multi-model adapters (MongoDB,
SurrealDB, HelixDB). No Docker: each test checks the native filter the
adapter would send for a portable filter tuple."""

from rbench.adapters.mongodb import mql_filter


def test_mongo_eq_in_range():
    assert mql_filter(("eq", "category", "books")) == {"category": {"$eq": "books"}}
    assert mql_filter(("in", "tenant", [1, 2])) == {"tenant": {"$in": [1, 2]}}
    assert mql_filter(("range", "price", 1.0, 1.4)) == {"price": {"$gte": 1.0, "$lt": 1.4}}
    assert mql_filter(("range", "price", None, 100.0)) == {"price": {"$lt": 100.0}}
    assert mql_filter(("range", "passengers", 2, None)) == {"passengers": {"$gte": 2}}
    assert mql_filter(None) == {}


def test_mongo_and_keeps_every_clause():
    f = ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0))
    assert mql_filter(f) == {"$and": [{"active": {"$eq": True}}, {"category": {"$eq": "music"}}, {"price": {"$lt": 100.0}}]}
    # two clauses on one field must not overwrite each other
    f2 = ("and", ("range", "price", 1.0, None), ("range", "price", None, 5.0))
    assert mql_filter(f2) == {"$and": [{"price": {"$gte": 1.0}}, {"price": {"$lt": 5.0}}]}


def test_surreal_filters_bind_every_value():
    from rbench.adapters.surrealdb import surql_filter

    assert surql_filter(("eq", "category", "books")) == ("category = $f0", {"f0": "books"})
    assert surql_filter(("in", "tenant", (1, 2))) == ("tenant IN $f0", {"f0": [1, 2]})
    assert surql_filter(("range", "price", 1.0, 1.4)) == ("(price >= $f0 AND price < $f1)", {"f0": 1.0, "f1": 1.4})
    assert surql_filter(("range", "price", None, 100.0)) == ("(price < $f0)", {"f0": 100.0})
    cond, params = surql_filter(("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0)))
    assert cond == "(active = $f0 AND category = $f1 AND (price < $f2))"
    assert params == {"f0": True, "f1": "music", "f2": 100.0}
    assert surql_filter(None) == ("true", {})


def test_surreal_rejects_unsafe_field_names():
    import pytest

    from rbench.adapters.surrealdb import surql_filter

    with pytest.raises(ValueError):
        surql_filter(("eq", "a; REMOVE DATABASE rbench", 1))


def test_helix_native_predicates():
    from rbench.adapters.helixdb import native_predicate, nodes_where, value

    assert value(True) == {"bool": True} and value(3) == {"i64": 3} and value(1.5) == {"f64": 1.5}
    assert value([1, 2]) == {"i64_array": [1, 2]} and value(["a"]) == {"string_array": ["a"]}
    assert value({"x": [{"y": None}]}) == {"object": {"x": {"array": [{"object": {"y": "null"}}]}}}
    assert native_predicate(("eq", "category", "books")) == {"eq": {"left": {"property": "category"}, "right": {"constant": {"string": "books"}}}}
    assert native_predicate(("in", "tenant", [1, 2])) == {"is_in": {"value": {"property": "tenant"}, "values": {"constant": {"i64_array": [1, 2]}}}}
    assert native_predicate(("range", "price", None, 100.0)) == {"lt": {"left": {"property": "price"}, "right": {"constant": {"f64": 100.0}}}}
    rng = native_predicate(("range", "price", 1.0, 1.4))
    assert rng == {"and": {"predicates": [
        {"gte": {"left": {"property": "price"}, "right": {"constant": {"f64": 1.0}}}},
        {"lt": {"left": {"property": "price"}, "right": {"constant": {"f64": 1.4}}}},
    ]}}
    src = nodes_where("bench", ("eq", "active", True))["nodes_where"]["predicate"]["and"]["predicates"]
    assert src[0] == {"eq": {"left": {"property": "$label"}, "right": {"constant": {"string": "bench"}}}}
    assert src[1] == {"eq": {"left": {"property": "active"}, "right": {"constant": {"bool": True}}}}


def test_helix_cypher_filter():
    from rbench.adapters.helixdb import cypher_filter

    cond, params = cypher_filter(("and", ("eq", "payment", "card"), ("range", "passengers", 2, None), ("in", "tenant", (1, 2))))
    assert cond == "(n.payment = $f0 AND (n.passengers >= $f1) AND n.tenant IN $f2)"
    assert params == {"f0": "card", "f1": 2, "f2": [1, 2]}
    assert cypher_filter(None) == ("true", {})


def test_mongodb_full_precision_index_above_3gb_is_labelled():
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.mongodb import MongoDBAdapter

    class Coll:
        def __init__(self, n):
            self.n = n

        def estimated_document_count(self):
            return self.n

    a = MongoDBAdapter({})
    hnsw = VectorCollectionSpec("v", 1536, index="hnsw", index_params={"maxEdges": 16})
    a.db = {"v": Coll(999_000)}
    assert "3 GB" in a.vector_build_info(hnsw)["outside_vendor_guidance"]
    assert a.vector_build_info(VectorCollectionSpec("v", 1536, index="hnsw", index_params={"quantization": "binary"})) == {}
    a.db = {"v": Coll(100_000)}
    assert a.vector_build_info(hnsw) == {}
