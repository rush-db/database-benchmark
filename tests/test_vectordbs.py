"""Filter translation for the vector-database adapters. No Docker."""

import pytest

from rbench.adapters.chroma import ChromaAdapter
from rbench.adapters.milvus import MilvusAdapter
from rbench.adapters.qdrant import QdrantAdapter
from rbench.adapters.weaviate import WeaviateAdapter

COMBINED = ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0))


def test_milvus_expressions():
    f = MilvusAdapter.native_filter
    assert f(None) == ""
    assert f(("eq", "category", "books")) == 'category == "books"'
    assert f(("eq", "active", False)) == "active == false"
    assert f(("in", "tenant", [1, 2, 3])) == "tenant in [1, 2, 3]"
    assert f(("range", "price", 1.0, 1.4)) == "price >= 1.0 and price < 1.4"
    assert f(("range", "price", None, 100.0)) == "price < 100.0"
    assert f(("range", "price", 2, None)) == "price >= 2"
    assert f(COMBINED) == '(active == true) and (category == "music") and (price < 100.0)'
    assert f(("eq", "name", 'say "hi"')) == 'name == "say \\"hi\\""'


def test_qdrant_filters():
    pytest.importorskip("qdrant_client")
    from qdrant_client import models as m

    assert QdrantAdapter.native_filter(None) is None
    out = QdrantAdapter.native_filter(("in", "tenant", [0, 1]))
    assert out == m.Filter(must=[m.FieldCondition(key="tenant", match=m.MatchAny(any=[0, 1]))])
    out = QdrantAdapter.native_filter(COMBINED)
    assert out.must == [
        m.FieldCondition(key="active", match=m.MatchValue(value=True)),
        m.FieldCondition(key="category", match=m.MatchValue(value="music")),
        m.FieldCondition(key="price", range=m.Range(gte=None, lt=100.0)),
    ]


def test_weaviate_filters():
    pytest.importorskip("weaviate")
    from weaviate.collections.classes.filters import _FilterAnd, _FilterValue, _Operator

    assert WeaviateAdapter.native_filter(None) is None
    eq = WeaviateAdapter.native_filter(("eq", "category", "books"))
    assert isinstance(eq, _FilterValue) and eq.operator == _Operator.EQUAL and eq.value == "books"
    rng = WeaviateAdapter.native_filter(("range", "price", 1.0, 1.4))
    assert isinstance(rng, _FilterAnd)
    assert [(c.operator, c.value) for c in rng.filters] == [(_Operator.GREATER_THAN_EQUAL, 1.0), (_Operator.LESS_THAN, 1.4)]
    one_sided = WeaviateAdapter.native_filter(("range", "price", None, 100.0))
    assert isinstance(one_sided, _FilterValue) and one_sided.operator == _Operator.LESS_THAN
    inn = WeaviateAdapter.native_filter(("in", "tenant", [1, 2]))
    assert inn.operator == _Operator.CONTAINS_ANY and list(inn.value) == [1, 2]
    comb = WeaviateAdapter.native_filter(COMBINED)
    assert isinstance(comb, _FilterAnd) and len(comb.filters) == 3


def test_chroma_where():
    f = ChromaAdapter.native_filter
    assert f(None) is None
    assert f(("eq", "category", "books")) == {"category": {"$eq": "books"}}
    assert f(("in", "tenant", [1, 2])) == {"tenant": {"$in": [1, 2]}}
    assert f(("range", "price", 1.0, 1.4)) == {"$and": [{"price": {"$gte": 1.0}}, {"price": {"$lt": 1.4}}]}
    assert f(("range", "price", None, 100.0)) == {"price": {"$lt": 100.0}}
    assert f(COMBINED) == {"$and": [{"active": {"$eq": True}}, {"category": {"$eq": "music"}}, {"price": {"$lt": 100.0}}]}
