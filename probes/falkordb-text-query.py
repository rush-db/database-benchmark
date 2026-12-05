"""FalkorDB text area: why nDCG@10 on BEIR SciFact is far below the harness's
reference BM25.

Re-run on 6.0.4 (2026-11-11): each index configuration now has its own label
(see main()); 6.0 indexes are created with the DDL form only.

What the 4.22.3 source shows (links in probes/README.md):
- `db.idx.fulltext.queryNodes` runs the query through RediSearch's library
  API with dialect 1 and the scorer fixed to "TFIDF"; neither is a procedure
  argument or an index option (6.0 also pins TFIDF on start-up).
- RediSearch's TFIDF divides each document's score by a proximity "slop":
  the summed minimum distance between consecutive matched terms. In a union
  of a sentence's terms, a document that matches more of them gets a larger
  slop, so matching more query terms can lower its score (the inversion
  noted in systems/falkordb/TUNING.md).
- An index created without a stopwords option has none: the library gets an
  empty list, so "of", "the", "a" are indexed and matched.

Routes, all documented FalkorDB / RediSearch query syntax or index options:

  index A, no options (FalkorDB's default: no stop words):
    1 union a|b|c   2 intersection a b c   3 optional ~a ~b ~c
    4 union plus optional (a|b|c) ~a ~b ~c
  index B, the adapter's index: stopwords = RediSearch's default English
    list (index option); B0 is the adapter's text_search, then the same four
  index C, one `content` property (title + ' ' + body) with the same stop
    words (diagnostic: a modelling change, as ParadeDB's generated column):
    the same four

Client-side scoring (one query per term, scores summed) is deliberately not
here: it is not FalkorDB's search.

Run only on a probe stack (this deletes the `rbench` graph), after the
current benchmark run has released the database cores:

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up falkordb
    taskset -c 8-11 .venv/bin/python probes/falkordb-text-query.py
    .venv/bin/rbench down falkordb
"""

from __future__ import annotations

import re

from _scifact import HEADER, K, guarded, load, score, scifact, setup

from rbench.adapters.base import TextCollectionSpec, batched

# RediSearch DEFAULT_STOPWORDS (src/stopwords.h at FalkorDB's pinned commit).
STOPWORDS = [
    "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for",
    "if", "in", "into", "it", "no", "not", "of", "on", "or", "such", "that", "their",
    "then", "there", "these", "they", "this", "to", "was", "will", "with",
]  # fmt: skip

FORMS = {
    "union a|b|c": lambda t: "|".join(t),
    "intersection a b c": lambda t: " ".join(t),
    "optional ~a ~b ~c": lambda t: " ".join("~" + w for w in t),
    "union + optional (a|b|c) ~a ~b ~c": lambda t: "(" + "|".join(t) + ") " + " ".join("~" + w for w in t),
}


def terms(text: str) -> list[str]:
    return re.findall(r"[A-Za-z0-9]+", text)  # as the adapter: punctuation is query syntax


def main() -> None:
    a = setup("falkordb")
    ds = scifact(with_vectors=False)
    a.reset()
    sw = "[" + ", ".join(f"'{w}'" for w in STOPWORDS) + "]"

    # One label per index configuration. On 6.0 a label's language and stop
    # words are fixed by its first index (re-creating them on the same label
    # fails with "Can not override index configuration", and a full-text
    # index added after a range index silently keeps no stop words), and
    # db.idx.fulltext.createNodeIndex / db.idx.fulltext.drop are no-ops or
    # errors, so each configuration is loaded into its own label and indexed
    # once with the DDL form, full-text index first.
    def build(label: str, fields: str, options: str, content: bool = False) -> TextCollectionSpec:
        spec = TextCollectionSpec(name=label, analyzer="default")
        for chunk in batched(ds.docs, 500):
            a.insert_docs(spec, chunk)
        if content:
            a._run(f"MATCH (n:{label}) SET n.content = n.title + ' ' + n.body")
        a._run(f"CREATE FULLTEXT INDEX FOR (n:{label}) ON ({fields}){options}")
        a._run(f"CREATE INDEX FOR (n:{label}) ON (n.doc_id)")
        a._wait_indexes()
        return spec

    def query(label: str, form, text: str) -> list[int]:
        q = form(terms(text))
        if not q:
            return []
        rows = a._run(
            f"CALL db.idx.fulltext.queryNodes('{label}', $q) YIELD node, score RETURN node.doc_id AS id ORDER BY score DESC LIMIT {K}",
            {"q": q},
        )
        return [int(r["id"]) for r in rows]

    def show_index(label: str) -> None:
        for r in a._run("CALL db.indexes() YIELD label, properties, types, language, stopwords RETURN label, properties, types, language, stopwords"):
            if r.get("label") == label:
                print(f"    {r}")

    print("\n== index A: title, body, no options (FalkorDB's default: no stop words)")
    guarded("build A", lambda: build("docs_a", "n.title, n.body", ""))
    guarded("db.indexes()", lambda: show_index("docs_a"))
    print(HEADER)
    for i, (name, form) in enumerate(FORMS.items(), start=1):
        guarded(f"A{i}", lambda i=i, name=name, form=form: score(f"A{i} {name}", lambda qt, qv: query("docs_a", form, qt), ds))

    print("\n== index B: the adapter's own load and index (stopwords = RediSearch default list)")
    spec = TextCollectionSpec(name="docs_b", analyzer="default")
    print(f"loaded and indexed in {load(a, spec, ds):.1f}s")
    guarded("db.indexes()", lambda: show_index("docs_b"))
    print(HEADER)
    guarded("B0", lambda: score("B0 adapter: text_search (current)", lambda qt, qv: a.text_search(spec, qt, K), ds))
    for i, (name, form) in enumerate(FORMS.items(), start=1):
        guarded(f"B{i}", lambda i=i, name=name, form=form: score(f"B{i} {name}", lambda qt, qv: query("docs_b", form, qt), ds))

    print("\n== index C: one content property, same stop words (diagnostic)")
    guarded("build C", lambda: build("docs_c", "n.content", f" OPTIONS {{language: 'english', stopwords: {sw}}}", content=True))
    guarded("db.indexes()", lambda: show_index("docs_c"))
    print(HEADER)
    for i, (name, form) in enumerate(FORMS.items(), start=1):
        guarded(f"C{i}", lambda i=i, name=name, form=form: score(f"C{i} {name}", lambda qt, qv: query("docs_c", form, qt), ds))
    a.reset()
    a.close()


if __name__ == "__main__":
    main()
