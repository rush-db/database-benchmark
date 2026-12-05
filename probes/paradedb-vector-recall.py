"""ParadeDB hybrid area, vector-only leg: why nDCG@10 on BEIR SciFact was
clearly below every other system's with the same embeddings, and why
`paradedb.vector_cluster_max_probe` 1.0 changed nothing.

Loads SciFact with vectors into the hybrid table exactly as the hybrid area
does (one ParadeDB index holding text and vectors), then scores:

  1. the adapter's route (max_probe 1.0)
  2. the server default max_probe 0.02 (the original run)
  3. an exact ORDER BY with no search operator (plain sort, no ParadeDB scan)
  4. max_probe 1.0 with paradedb.max_scan_levels = 0 (no 1-bit quantized
     pre-scoring; diagnostic: the GUC is registered in pg_search 0.26.4 but
     not on the documentation pages)
  5. the index rebuilt with training_sample_ratio = 1.0 (documented option)
  6. the index rebuilt with paradedb.vector_clustering_threshold above the
     row count, so segments keep flat (unclustered) vector storage (documented
     GUC, captured at CREATE INDEX)

and checks on the way that the GUC reaches the session (SHOW), that the
stored vectors equal the dataset's, and what plan each query takes (EXPLAIN
with paradedb.vector_stats). recall@10 is against an exact numpy top 10.

Run only on a probe stack (this drops the `rbench` schema), after the current
benchmark run has released the database cores:

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up paradedb
    taskset -c 8-11 .venv/bin/python probes/paradedb-vector-recall.py
    .venv/bin/rbench down paradedb
"""

from __future__ import annotations

import json

import numpy as np

from _scifact import HEADER, K, guarded, load, score, scifact, setup

from rbench.adapters._postgres import q, vec_literal
from rbench.adapters.base import TextCollectionSpec
from rbench.adapters.paradedb import TOKENIZER

PROBE = "paradedb.vector_cluster_max_probe"


def exact_truth(ds) -> dict[int, list[int]]:
    """Exact cosine top 10 per query, from the dataset's own vectors."""
    x = np.asarray([d.vector for d in ds.docs], dtype=np.float32)
    x /= np.linalg.norm(x, axis=1, keepdims=True)
    out = {}
    for qid, _, qv in ds.queries:
        v = np.asarray(qv, dtype=np.float32)
        s = x @ (v / np.linalg.norm(v))
        out[qid] = [int(i) for i in np.lexsort((np.arange(len(s)), -s))[:K]]
    return out


def main() -> None:
    a = setup("paradedb")
    ds = scifact(with_vectors=True)
    truth = exact_truth(ds)
    a.reset()
    spec = TextCollectionSpec(name="bench_hybrid", dims=ds.dims)
    print(f"loaded and indexed in {load(a, spec, ds):.1f}s")
    t = q(spec.name)

    # Stored vectors equal the dataset's (rules out a load or cast problem).
    stored = {r[0]: np.asarray(json.loads(r[1]), dtype=np.float32) for r in a.rows(f"SELECT doc_id, embedding::text FROM {t}")}
    diff = max(float(np.max(np.abs(stored[d.doc_id] - np.asarray(d.vector, dtype=np.float32)))) for d in ds.docs)
    norms = np.linalg.norm(np.stack(list(stored.values())), axis=1)
    print(f"stored vectors: {len(stored)} rows, max |stored - dataset| {diff:.2e}, norms {norms.min():.4f}..{norms.max():.4f}")

    def knn(qv, where: bool = True) -> list[int]:
        w = "WHERE doc_id @@@ pdb.all() " if where else ""
        return [r[0] for r in a.rows(f"SELECT doc_id FROM {t} {w}ORDER BY embedding <=> %s::vector, doc_id LIMIT %s", [vec_literal(qv), K])]

    def explain(label: str, where: bool = True) -> None:
        a.set_guc("paradedb.vector_stats", "on")
        w = "WHERE doc_id @@@ pdb.all() " if where else ""
        lit = vec_literal(ds.queries[0][2])
        plan = a.rows(f"EXPLAIN (ANALYZE, VERBOSE) SELECT doc_id FROM {t} {w}ORDER BY embedding <=> '{lit}'::vector, doc_id LIMIT {K}")
        a.set_guc("paradedb.vector_stats", "off")
        print(f"--- plan: {label}")
        for (line,) in plan:
            print("   ", line[:200])

    def gucs() -> None:
        for g in (PROBE, "paradedb.max_scan_levels", "paradedb.vector_clustering_threshold"):
            print(f"    SHOW {g} = {a.rows(f'SHOW {g}')[0][0]}")

    def index_name() -> str:
        return a.rows("SELECT indexname FROM pg_indexes WHERE schemaname = 'rbench' AND tablename = %s AND indexdef ILIKE '%%USING paradedb%%'", [spec.name])[0][0]

    def index_info() -> None:
        idx = index_name()
        print(f"    index {idx}: {a.rows('SELECT indexdef FROM pg_indexes WHERE indexname = %s', [idx])[0][0]}")
        # Present in later releases' docs; may not exist in 0.26.4.
        guarded("    paradedb.vector_info", lambda: print("   ", a.rows(f"SELECT * FROM paradedb.vector_info('rbench.{q(idx)}'::regclass, 'embedding')")))

    def rebuild(opts: str) -> None:
        a.exec(f"DROP INDEX rbench.{q(index_name())}")
        cols = f"doc_id, (content::{TOKENIZER[spec.analyzer]}), embedding vector_cosine_ops"
        a.exec(f"CREATE INDEX ON {t} USING paradedb ({cols}){f' WITH ({opts})' if opts else ''}")
        a.exec(f"VACUUM ANALYZE {t}")

    print("\n== index as the adapter builds it (default options)")
    index_info()
    a.set_guc(PROBE, 1.0)
    gucs()
    explain("max_probe 1.0")
    explain("no search operator", where=False)
    print(HEADER)
    score("1 adapter route: doc_vector_search (max_probe 1.0)", lambda qt, qv: a.doc_vector_search(spec, qv, K), ds, truth)
    a.set_guc(PROBE, 0.02)
    score("2 max_probe 0.02 (server default)", lambda qt, qv: knn(qv), ds, truth)
    score("3 exact: ORDER BY without @@@ (plain sort)", lambda qt, qv: knn(qv, where=False), ds, truth)
    a.set_guc(PROBE, 1.0)

    def no_quantized_scoring() -> None:
        a.set_guc("paradedb.max_scan_levels", 0)
        try:
            score("4 max_probe 1.0 + max_scan_levels 0 (diagnostic)", lambda qt, qv: knn(qv), ds, truth)
        finally:
            a.exec("RESET paradedb.max_scan_levels")
            a._gucs.pop("paradedb.max_scan_levels", None)

    guarded("4 max_scan_levels 0", no_quantized_scoring)

    print("\n== rebuilt WITH (training_sample_ratio = 1.0)")
    rebuild("training_sample_ratio = 1.0")
    index_info()
    explain("training_sample_ratio 1.0, max_probe 1.0")
    print(HEADER)
    a.set_guc(PROBE, 1.0)
    score("5a training_sample_ratio 1.0, max_probe 1.0", lambda qt, qv: knn(qv), ds, truth)
    a.set_guc(PROBE, 0.02)
    score("5b training_sample_ratio 1.0, max_probe 0.02", lambda qt, qv: knn(qv), ds, truth)

    print("\n== rebuilt with paradedb.vector_clustering_threshold above the row count (flat storage)")
    a.set_guc("paradedb.vector_clustering_threshold", 10 * len(ds.docs))
    rebuild("")
    a.set_guc("paradedb.vector_clustering_threshold", 500)
    index_info()
    explain("flat, max_probe 1.0")
    print(HEADER)
    a.set_guc(PROBE, 1.0)
    score("6 flat vector storage, max_probe 1.0", lambda qt, qv: knn(qv), ds, truth)
    a.close()


if __name__ == "__main__":
    main()
