"""Memgraph text area: why nDCG@10 on BEIR SciFact was far below the harness's
reference BM25 and the other unstemmed systems (Milvus, ParadeDB, HelixDB).

What the 3.14.0 source shows (links in probes/README.md):
- `text_search.search_all` parses the query with Tantivy's QueryParser and
  the index's `all` field as the default field, so bare terms already go to
  `all`, OR-ed (Tantivy's default). No prefix is bound to the first term only.
- Before parsing, Memgraph upper-cases every whitespace-separated word equal
  to and/or/not in any case (ToLowerCasePreservingBooleanOperators), so a
  claim's ordinary words "and", "or", "not" become Tantivy's AND / OR / NOT:
  `a and b` turns both neighbours into required terms, `not x` excludes
  every document containing x. lucene_escape lower-cases AND/OR/NOT, which
  this undoes.

Routes scored on the same index (text area, default analyzer):

  1. adapter: search_all with the escaped query (current)
  2. search_all, and/or/not written as one-word phrases ("and"), which the
     upper-casing does not touch: the same bag of terms, no operators
  3. search_all, and/or/not dropped (diagnostic: changes the query)
  4. text_search.search, every term qualified per property:
     data.title:t data.body:t ..., and/or/not quoted as in 2

and nDCG@10 split by queries that contain one of the three words.

Run only on a probe stack (this deletes every node), after the current
benchmark run has released the database cores:

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up memgraph
    taskset -c 8-11 .venv/bin/python probes/memgraph-text-query.py
    .venv/bin/rbench down memgraph
"""

from __future__ import annotations

import re

from _scifact import HEADER, K, guarded, load, score, scifact, setup

from rbench.adapters._cypher import lucene_escape
from rbench.adapters.base import TextCollectionSpec
from rbench.disciplines.common import wait_until

OPERATORS = {"and", "or", "not"}  # what Memgraph upper-cases (case-insensitive match)


def quoted_operators(text: str) -> str:
    """Escaped query with and/or/not as one-word phrases: plain terms to Tantivy."""
    return " ".join(f'"{w}"' if w.lower() in OPERATORS else w for w in lucene_escape(text).split())


def dropped_operators(text: str) -> str:
    return " ".join(w for w in lucene_escape(text).split() if w.lower() not in OPERATORS)


def per_property(text: str) -> str:
    terms = quoted_operators(text).split()
    return " ".join(f"data.{p}:{t}" for t in terms for p in ("title", "body"))


def main() -> None:
    a = setup("memgraph")
    ds = scifact(with_vectors=False)
    a.reset()
    spec = TextCollectionSpec(name="bench_docs", analyzer="default")
    print(f"loaded and indexed in {load(a, spec, ds):.1f}s")
    last = ds.docs[-1]
    print(f"queryable after {wait_until(lambda: last.doc_id in a.text_search(spec, last.title, 50), timeout=120):.2f}s")
    index = f"{spec.name}_text"

    def call(proc: str, query: str) -> list[int]:
        rows = a._run(
            f"CALL text_search.{proc}('{index}', $q, {{limit: {K}}}) YIELD node, score RETURN node.doc_id AS id ORDER BY score DESC LIMIT {K}",
            {"q": query},
        )
        return [int(r["id"]) for r in rows]

    with_op = [any(w.lower() in OPERATORS for w in re.findall(r"\S+", qt)) for _, qt, _ in ds.queries]
    print(f"{sum(with_op)} of {len(ds.queries)} queries contain and/or/not")
    sample = next(qt for (_, qt, _), w in zip(ds.queries, with_op) if w)
    print(f"example: {sample!r}\n  1 -> {lucene_escape(sample)!r}\n  2 -> {quoted_operators(sample)!r}\n  4 -> {per_property(sample)[:160]!r}...")

    routes = [
        ("1 adapter: search_all, escaped (current)", lambda qt, qv: a.text_search(spec, qt, K)),
        ("2 search_all, and/or/not as one-word phrases", lambda qt, qv: call("search_all", quoted_operators(qt))),
        ("3 search_all, and/or/not dropped (diagnostic)", lambda qt, qv: call("search_all", dropped_operators(qt))),
        ("4 search, data.title:t data.body:t per term", lambda qt, qv: call("search", per_property(qt))),
    ]
    print(HEADER + "   with and/or/not | without")
    for name, fn in routes:
        nd = guarded(name, lambda name=name, fn=fn: score(name, fn, ds))
        if nd:
            yes = [n for n, w in zip(nd, with_op) if w]
            no = [n for n, w in zip(nd, with_op) if not w]
            print(f"{'':<64} {'':>17}   {sum(yes) / max(1, len(yes)):.4f} | {sum(no) / max(1, len(no)):.4f}")
    a.close()


if __name__ == "__main__":
    main()
