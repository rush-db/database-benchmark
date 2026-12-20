"""Valkey with valkey-search and valkey-json (the valkey-bundle image), over
redis-py.

valkey-search speaks the same FT.* command family as the Redis Query Engine,
so the routes are shared (adapters/_redisearch.py). Differences that change a
route: relevance scoring (BM25STD) and FT.HYBRID arrive in valkey-search 1.3;
on 1.2 a text query is a filter with no ranking, so the text and hybrid areas
are not supported there. Persistence as for Redis: AOF, ``appendfsync
everysec`` (class B). systems/valkey/TUNING.md lists every setting.
"""

from __future__ import annotations

from .base import NotSupported
from ._redisearch import RediSearchAdapter, _s


def search_version(modules) -> tuple[int, ...]:
    for m in modules:
        if _s(m.get(b"name", m.get("name", b""))) == "search":
            v = int(m.get(b"ver", m.get("ver", 0)))
            return (v >> 16 & 0xFFFF, v >> 8 & 0xFF, v & 0xFF)
    return (0, 0, 0)


class ValkeyAdapter(RediSearchAdapter):
    name = "valkey"
    DEFAULT_PORT = 16381
    HYBRID_LOAD_BEFORE_LIMIT = False  # valkey-search grammar: ... COMBINE ... LOAD ... PARAMS, then LIMIT in the pipeline part
    # valkey-search docs (1.2.1): FT.SEARCH "by default, vector results are
    # sorted in distance order", and SORTBY takes index fields only, not the
    # KNN alias; FT.AGGREGATE works on the fields LOADed into its working set.
    KNN_SORTBY = False
    AGG_LOAD = True
    AGG_GROUPBY_0 = False
    # valkey-search 1.3.0 removes a stop word's term from the query ("If the word is a
    # stop word, the term search operator is removed from the query expression",
    # search-query.md) and then rejects the OR it leaves ("Missing OR term" /
    # "Invalid Query Syntax"), so the query leaves them out. The default English list,
    # found by querying each candidate against the pinned image (2026-12-06).
    TEXT_STOPWORDS = frozenset(
        "a an and are as at be but by for if in into is it no not of on or such that the their then there these they this to was will with".split()
    )

    def connect(self) -> None:
        super().connect()
        self.search_version = self._search_version()

    def _search_version(self) -> tuple[int, ...]:
        """valkey-search's version from MODULE LIST. ver packs it as
        major << 16 | minor << 8 | patch (vmsdk ValkeyVersion, valkey-search
        vmsdk/src/utils.h; 66049 is 1.2.1), unlike valkey-json's decimal
        major*10000 + minor*100 + patch."""
        return search_version(self.r.module_list())

    def _exact_on_graph(self, filter):
        # valkey-search 1.2.1 documents exact KNN only as a FLAT index; a query
        # on an HNSW index has no brute-force policy.
        v = ".".join(map(str, self.search_version))
        raise NotSupported(f"exact search on an HNSW index (valkey-search {v}: exact KNN is a FLAT index, with no brute-force query policy)")

    def _match_all(self, types: dict[str, str]) -> str:
        # The query language has no match-all for a non-vector query (search-query.md:
        # `*` only in the pure-vector form). A negated query "returns all keys that
        # don't match the query", keys without the field included, so the negation
        # of a tag no key holds selects every key of the index.
        tags = sorted(f for f, t in types.items() if t in ("str", "bool"))
        if tags:
            return f"-@{tags[0]}:{{rbench_matches_no_key}}"
        nums = sorted(f for f, t in types.items() if t in ("int", "float"))
        if nums:
            return f"-@{nums[0]}:[-inf -inf]"  # no stored number equals -inf
        raise NotSupported("a query over every key (no match-all query, and the index declares no TAG or NUMERIC field)")

    def _check_vector_type(self, index: str, build: dict) -> None:
        # valkey-search has no SVS-VAMANA; FLOAT16 vectors arrive in 1.3
        # ("currently only FLOAT32 is supported" in 1.2.1's FT.CREATE).
        if index == "svs":
            raise NotSupported("SVS-VAMANA index (not in valkey-search)")
        if build.get("TYPE", "FLOAT32") != "FLOAT32" and self.search_version < (1, 3, 0):
            v = ".".join(map(str, self.search_version))
            raise NotSupported(f"vector TYPE {build['TYPE']} (valkey-search {v} supports FLOAT32 only; FLOAT16 arrives in 1.3)")

    def _text_supported(self) -> None:
        if self.search_version < (1, 3, 0):
            v = ".".join(map(str, self.search_version))
            raise NotSupported(f"text relevance ranking (valkey-search {v}; BM25STD scoring arrives in 1.3)")

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        self._text_supported()
        return super().hybrid_search(spec, query, vector, k, fusion=fusion, rrf_k=rrf_k)
