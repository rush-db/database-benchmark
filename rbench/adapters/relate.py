"""Relate 1.x (relatedb.ai, by Neo4j) over Bolt with the official Python driver.

Relate is an in-memory engine with a fsync'd WAL; ``relate serve`` puts it
behind Bolt 4.4/5.4 and the HTTP Query API v2 in one process, so the suite
reaches it the way it reaches Neo4j. The dialect is Neo4j's Cypher 25: the
``SEARCH`` clause for vector and full-text indexes, ``SHORTEST`` path
selectors, ``db.schema.nodeTypeProperties()``. Differences from Neo4j that
change a route are listed in systems/relate/TUNING.md:

- a vector index is not an ANN structure: ``SEARCH ... VECTOR INDEX`` is an
  exact scan over the indexed vectors (ADR-0256), so there is no HNSW series
  and no search-breadth sweep;
- vectors are plain float lists (no ``db.create.setNodeVectorProperty``, and
  the driver's packed Vector type needs Bolt 6, which Relate does not speak);
- full-text analyzers do not stem stored tokens, so there is no "english"
  series;
- local ``LOAD CSV`` reads at most 8 MiB per file, so CSV goes in as
  ``UNWIND $rows`` batches of 5,000 rows, the documented bulk route for
  driver clients.
"""

from __future__ import annotations

import csv
import re
from typing import Any, Optional, Sequence

from ._cypher import CypherAdapter, ident, where
from .base import Filter, NotSupported, Support, TextCollectionSpec, VectorSeries, batched
from .neo4j import Neo4jAdapter


# A token of Relate's default analyzer: a run of alphanumeric characters or
# "_" ("Latin text splits on any run of non-alphanumeric characters except
# `_`", exec/fulltext/analyzer.rs, v1.5.0). Han and Hiragana are one token per
# character there, which the server does itself for an unescaped word.
_TOKEN = re.compile(r"\w+")


def relate_terms(text: str) -> str:
    """A natural-language query as the plain words of Relate's own tokens.

    Lucene (Neo4j) reads an escaped word its analyzer splits, such as
    ``Valve\\-Point``, as an OR of the tokens. Relate 1.5.0 refuses such a word
    ("a literal term the analyzer reads as several is a phrase, which is not
    supported"), so each word goes as its tokens, unescaped: juxtaposed terms
    are OR there too, and no query syntax character is left to escape.
    Upper-case AND/OR/NOT are operators in both parsers and are lowercased,
    as lucene_escape does."""
    words = _TOKEN.findall(text)
    return " ".join(w.lower() if w in ("AND", "OR", "NOT") else w for w in words)


class RelateAdapter(Neo4jAdapter):
    name = "relate"
    durability = "A"  # durability-mode full (the default): the WAL is fsync'd before a commit is acknowledged
    filter_strategy = "pre-filter inside the vector index scan (SEARCH ... WHERE on properties declared WITH [...])"
    text_scoring = "BM25 (Lucene-calibrated, k1 1.2, b 0.75)"
    text_analyzers = ("default",)  # stored tokens are never stemmed: no english series
    csv_route = "client-side CSV parse, UNWIND $rows CREATE in batches of 5,000 rows (LOAD CSV is capped at 8 MiB per file)"
    support = {
        **Neo4jAdapter.support,
        "write.csv": Support.CLIENT_SIDE,
        # Schema-first series: unique, NOT NULL, NODE KEY and property type
        # (IS :: T) constraints (docs/reference/cypher-syntax.md, v1.2.0).
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
    }
    CONSTRAINTS = frozenset({"key", "unique", "required", "type"})

    ANALYZERS = {"default": None}
    CSV_BATCH = 5000

    DEFAULT_URI = "bolt://127.0.0.1:17689"
    # Bolt tx_timeout in RUN/BEGIN sets a request's own budget (CHANGELOG
    # 1.4.0); the server runs with --query-timeout-secs 0 and no ceiling.
    TX_TIMEOUT = True
    noop_route = "RETURN 1 (neo4j driver, Bolt, auto-commit)"

    def server_version(self) -> str:
        assert self.driver is not None
        return self.driver.get_server_info().agent

    def _rejected(self, e: Exception) -> bool:
        # Uniqueness arrives as Neo4j's ConstraintValidationFailed code; type and
        # NOT NULL violations arrive as Neo.ClientError.Statement.SemanticError
        # whose message names the failure ("semantic error:
        # ConstraintValidationFailed: `Account_age_type` property type").
        return super()._rejected(e) or (
            str(getattr(e, "code", "") or "") == "Neo.ClientError.Statement.SemanticError"
            and "ConstraintValidationFailed:" in str(getattr(e, "message", "") or e)
        )

    def reset(self) -> None:
        for r in self._run("SHOW CONSTRAINTS YIELD name RETURN name"):
            self._run(f"DROP CONSTRAINT {ident(r['name'])} IF EXISTS")
        for r in self._run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name"):
            self._run(f"DROP INDEX {ident(r['name'])} IF EXISTS")
        # One statement per 10,000 nodes: a per-row CALL ... IN TRANSACTIONS
        # counts each row against the fixed 100,000-pass nested-evaluation
        # budget per statement (docs/limitations.md, ADR-0395), so a reset over
        # more than 100,000 nodes fails partway.
        while self._run("MATCH (n) WITH n LIMIT 10000 DETACH DELETE n RETURN count(*) AS c")[0]["c"]:
            pass

    def _wait_indexes(self) -> None:
        # Index DDL commits with the index built: nothing populates in the background.
        pass

    def _backfill(self, entity, pred, assign, params=None) -> Support:
        # Not one CALL ... IN TRANSACTIONS statement: per-row CALL bodies count
        # against the fixed 100,000-pass per-statement budget
        # (docs/limitations.md, ADR-0395), which a populated table exceeds. The
        # harness sends MATCH ... WITH n LIMIT 10000 SET batches until none is
        # left, the pattern reset() uses (emulated).
        return CypherAdapter._backfill(self, entity, pred, assign, params)

    def _set_vectors_query(self, label: str) -> str:
        v = self.V
        return f"UNWIND $rows AS r CREATE ({v}:{ident(label)}) SET {v} = r.p, {v}.embedding = r.v"

    # vectors --------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # No ANN index exists (ADR-0256: "a vector index is schema metadata, not
        # an ANN structure"); the Neo4j HNSW keys are accepted and ignored. Two
        # exact routes: the brute-force MATCH ... ORDER BY, and the vector
        # index's own SEARCH scan (the route filtered search uses).
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("vector index (exact scan, no ANN)", "vector-index", {}, [{}]),
        ]

    def _create_vector_index(self, label: str, dims: int, metric: str, build: dict[str, Any], filter_fields: Sequence[str] = ()) -> None:
        with_ = (" WITH [" + ", ".join(f"n.{ident(f)}" for f in filter_fields) + "]") if filter_fields else ""
        sim = "euclidean" if metric == "l2" else "cosine"
        self._run(
            f"CREATE VECTOR INDEX {ident(self._vindex(label))} IF NOT EXISTS FOR (n:{ident(label)}) ON (n.embedding){with_} "
            f"OPTIONS {{indexConfig: {{`vector.dimensions`: {int(dims)}, `vector.similarity_function`: '{sim}'}}}}"
        )

    def _ann(self, label: str, vector: Sequence[float], k: int, candidates: int, filter: Optional[Filter]) -> list[tuple[int, float]]:
        v = self.V
        pred, params = where(filter, v)
        params["q"] = [float(x) for x in vector]
        inner = f"WHERE {pred} " if pred else ""
        rows = self._run(
            f"MATCH ({v}:{ident(label)}) SEARCH {v} IN (VECTOR INDEX {ident(self._vindex(label))} FOR $q {inner}LIMIT {int(k)}) "
            f"SCORE AS score RETURN {v}.doc_id AS id, score",
            params,
        )
        return [(int(r["id"]), float(r["score"])) for r in rows]

    # text -----------------------------------------------------------------------
    def _create_text_index(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in self.ANALYZERS:
            raise NotSupported(f"{spec.analyzer} analyzer")
        self._run(f"CREATE FULLTEXT INDEX {ident(spec.name + '_text')} IF NOT EXISTS FOR (n:{ident(spec.name)}) ON EACH [n.title, n.body]")

    def _fulltext_query(self, query: str) -> str:
        return relate_terms(query)

    # write path -----------------------------------------------------------------
    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        conv = {"int": int, "float": float, "str": str, "bool": lambda s: s.lower() == "true"}
        v = self.V
        q = f"UNWIND $rows AS r CREATE ({v}:{ident(table)}) SET {v} = r"
        n = 0
        with open(path, newline="", encoding="utf-8") as fh:
            for chunk in batched(csv.DictReader(fh), self.CSV_BATCH):
                self._run(q, {"rows": [{k: conv.get(columns.get(k, "str"), str)(s) for k, s in row.items()} for row in chunk]})
                n += len(chunk)
        return n
