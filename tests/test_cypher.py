"""Cypher-family translation: filters, nested JSON, CSV casts, text escaping. No Docker."""

import re

from rbench.adapters._cypher import (
    and_where,
    child_label,
    child_rel,
    csv_props,
    ident,
    lucene_escape,
    nested_create,
    schema_type,
    split_docs,
    where,
)
from rbench.adapters.base import AggQuery, matches
from rbench.adapters.falkordb import FalkorDBAdapter, redisearch_query
from rbench.adapters.memgraph import MemgraphAdapter, quote_operators
from rbench.adapters.neo4j import Neo4jAdapter


def _eval(pred: str, params: dict, payload: dict) -> bool:
    """Evaluate a generated predicate in Python (only the shapes `where` emits)."""
    expr = pred
    for k in sorted(params, key=len, reverse=True):
        expr = expr.replace("$" + k, repr(params[k]))
    expr = expr.replace(" AND ", " and ").replace(" = ", " == ").replace(" IN ", " in ")
    return eval(expr, {}, {"n": type("N", (), payload)})  # noqa: S307 - test-only


def test_where_eq_in_range():
    pred, params = where(("eq", "category", "books"))
    assert pred == "n.category = $f0" and params == {"f0": "books"}
    pred, params = where(("in", "tenant", (1, 2)))
    assert pred == "n.tenant IN $f0" and params == {"f0": [1, 2]}
    pred, params = where(("range", "price", 1.0, 1.4), var="x")
    assert pred == "x.price >= $f0 AND x.price < $f1" and params == {"f0": 1.0, "f1": 1.4}
    pred, params = where(("range", "price", None, 100.0))
    assert pred == "n.price < $f0" and params == {"f0": 100.0}


def test_where_and_numbers_params_in_order():
    f = ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0))
    pred, params = where(f)
    assert pred == "n.active = $f0 AND n.category = $f1 AND n.price < $f2"
    assert params == {"f0": True, "f1": "music", "f2": 100.0}


def test_where_none_and_extra_params_kept():
    assert where(None) == ("", {})
    pred, params = where(("eq", "city", "Lisbon"), "m", {"start": 3})
    assert pred == "m.city = $f1" and params == {"start": 3, "f1": "Lisbon"}
    assert and_where("m <> s", pred) == "WHERE m <> s AND m.city = $f1"
    assert and_where("", "") == ""


def test_where_agrees_with_oracle():
    f = ("and", ("in", "tenant", [1, 5]), ("range", "price", 2.0, 10.0), ("eq", "active", True))
    pred, params = where(f)
    for payload in ({"tenant": 1, "price": 2.0, "active": True}, {"tenant": 5, "price": 10.0, "active": True}, {"tenant": 2, "price": 3.0, "active": True}, {"tenant": 5, "price": 9.9, "active": False}):
        assert _eval(pred, params, payload) == matches(f, payload)


def test_ident_quotes_unsafe_names():
    assert ident("doc_id") == "doc_id"
    assert ident("email-address") == "`email-address`"
    assert ident("a`b") == "`a``b`"
    pred, _ = where(("eq", "email-address", "x"))
    assert pred == "n.`email-address` = $f0"


def test_nested_json_split_and_query():
    docs = [
        {"customer_id": 1, "name": "a", "orders": [{"order_id": 10, "items": [{"sku": "s", "qty": 1}]}]},
        {"customer_id": "2", "name": "b", "orders": []},
    ]
    rows, shape = split_docs(docs)
    assert shape == {"orders": {"items": {}}}
    assert rows[0] == {"p": {"customer_id": 1, "name": "a"}, "orders": [{"p": {"order_id": 10}, "items": [{"p": {"sku": "s", "qty": 1}}]}]}
    assert rows[1] == {"p": {"customer_id": "2", "name": "b"}, "orders": []}
    q = nested_create("Customer", shape)
    assert q.startswith("UNWIND $rows AS r CREATE (n:Customer) SET n = r.p FOREACH (c1_0 IN r.orders | CREATE (n)-[:HAS_ORDER]->(n1_0:`Order`)")  # Order is a reserved word, quoted
    assert "FOREACH (c2_0 IN c1_0.items | CREATE (n1_0)-[:HAS_ITEM]->(n2_0:Item) SET n2_0 = c2_0.p)" in q
    assert q.count("(") == q.count(")")
    assert child_label("line_items") == "LineItem" and child_rel("line_items") == "HAS_LINE_ITEM"


def test_csv_casts():
    assert csv_props({"trip_id": "int", "fare": "float", "vendor": "str"}) == "{trip_id: toInteger(r.trip_id), fare: toFloat(r.fare), vendor: r.vendor}"


def test_text_query_escaping():
    assert lucene_escape("graph node") == "graph node"
    assert lucene_escape('a:b (c) "d" AND e') == 'a\\:b \\(c\\) \\"d\\" and e'
    assert lucene_escape("virus' genome") == "virus\\' genome"
    assert redisearch_query("graph node 12") == "~graph ~node ~12"
    assert redisearch_query("a-b, c! x|y") == "~a ~b ~c ~x ~y"
    assert quote_operators("a and b NOT c order") == 'a "and" b "NOT" c order'


def test_relate_text_query_is_its_analyzer_tokens():
    from rbench.adapters.relate import relate_terms

    # Lucene reads the escaped Valve\-Point Neo4j gets as valve OR point;
    # Relate 1.5.0 refuses it as a phrase, so it gets the tokens as words.
    assert relate_terms("Valve-Point Economic Load Dispatch") == "Valve Point Economic Load Dispatch"
    assert relate_terms("Let's FaCT++ (OWL): M&S DC/AC RRT* why?") == "Let s FaCT OWL M S DC AC RRT why"
    assert relate_terms('"watchers" AND OR NOT snake_case résumé') == "watchers and or not snake_case résumé"
    assert relate_terms("人工知能学会(第26回)文化,科学") == "人工知能学会 第26回 文化 科学"
    assert not re.search(r"""[+\-!(){}\[\]^"'~*?:\\/&|]""", relate_terms("a-b +c !d (e) [f] {g} ^h \"i\" 'j' ~k *l ?m :n \\o /p &q |r"))


def test_relate_and_neo4j_send_their_own_text_query():
    from rbench.adapters.base import TextCollectionSpec
    from rbench.adapters.neo4j import Neo4jAdapter
    from rbench.adapters.relate import RelateAdapter

    for cls, want in ((Neo4jAdapter, "Valve\\-Point"), (RelateAdapter, "Valve Point")):
        sent = []

        class A(cls):
            def _run(self, q, p=None):
                sent.append(p["q"])
                return []

        A({}).text_search_scored(TextCollectionSpec("docs"), "Valve-Point", 10)
        assert sent == [want]



def test_schema_types():
    assert schema_type("INTEGER NOT NULL") == "number"
    assert schema_type("STRING") == "string"
    assert schema_type("LIST<FLOAT NOT NULL> NOT NULL") == "array"
    assert schema_type("Boolean") == "boolean"
    assert schema_type("List") == "array"


def test_aggregate_query_shape():
    a = Neo4jAdapter({})
    q = AggQuery("trips", ("vendor",), {"n": ("count", None), "fare": ("sum", "fare")}, filter=("and", ("eq", "payment", "card"), ("range", "passengers", 2, None)))
    query, params = a.agg_query(q)
    assert query == "MATCH (x:trips) WHERE x.payment = $f0 AND x.passengers >= $f1 RETURN x.vendor AS vendor, count(*) AS n, sum(x.fare) AS fare"
    assert params == {"f0": "card", "f1": 2}
    query, _ = a.agg_query(AggQuery("trips", (), {"zones": ("count_distinct", "dropoff_zone")}))
    assert query == "MATCH (x:trips)  RETURN count(DISTINCT x.dropoff_zone) AS zones"


def test_adapters_declare_labels():
    for cls in (Neo4jAdapter, MemgraphAdapter, FalkorDBAdapter):
        assert cls.durability in ("A", "B", "C")
        assert cls.filter_strategy and cls.text_scoring and cls.schema_method and cls.csv_route
        assert cls.text_analyzers
