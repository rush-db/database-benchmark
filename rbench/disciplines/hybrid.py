"""Area 4: hybrid search. nDCG@10 and latency of RRF (k=60) and DBSF, built in
where the system has it, otherwise fused in the harness with the same
definitions (rbench.fusion). Client-side fusion includes both round trips in
its latency. Text-only and vector-only baselines on the same data show what
fusion adds. See spec.md."""

from __future__ import annotations

import time

from .. import fusion
from ..adapters.base import NotSupported, TextCollectionSpec, batched
from ..datasets import load_docs
from ..metrics import latency_summary, ndcg_at_k
from .common import Ctx, guarded, timed

K = 10
PREFETCH = 4 * K  # each leg ranks 4x the page before fusion, as RushDB and Qdrant default


def run(ctx: Ctx) -> None:
    ds = load_docs(ctx, with_vectors=True)
    a = ctx.adapter
    a.reset()
    spec = TextCollectionSpec(name="bench_hybrid", dims=ds.dims)
    a.create_text_collection(spec)
    for chunk in batched(ds.docs, 500):
        a.insert_docs(spec, chunk)
    a.finish_text_load(spec)

    def score(name: str, fn, support: str) -> None:
        for _, qt, qv in ds.queries[: ctx.params["warmup"]]:
            fn(qt, qv)
        lat, nd = [], []
        t0 = time.perf_counter()
        for qid, qt, qv in ds.queries:
            got, ms = timed(lambda qt=qt, qv=qv: fn(qt, qv))
            lat.append(ms)
            nd.append(ndcg_at_k(got, ds.qrels[qid], K))
        wall = time.perf_counter() - t0
        s = sum(nd) / len(nd)
        ctx.rec.measure(name, {"ndcg_at_10": round(s, 5), "qps": round(len(lat) / wall, 2), **latency_summary(lat)}, support=support, latencies_ms=[round(x, 3) for x in lat])
        ctx.rec.check(name, s > 0.0, f"nDCG@10 {s:.4f}")

    guarded(ctx, "text only", lambda: score("text only", lambda qt, qv: a.text_search(spec, qt, K), ctx.support("text.bm25")))
    guarded(ctx, "vector only", lambda: score("vector only", lambda qt, qv: a.doc_vector_search(spec, qv, K), ctx.support("vector.docs")))

    for fu in ("rrf", "dbsf"):
        builtin = True
        try:
            a.hybrid_search(spec, ds.queries[0][1], ds.queries[0][2], K, fusion=fu, rrf_k=60)
        except NotSupported:
            builtin = False
        if builtin:
            label = f"{fu} {ctx.support('hybrid', 'built-in')}"  # "built-in", or "emulated" for fusion written as one SQL statement
            guarded(ctx, label, lambda fu=fu, label=label: score(label, lambda qt, qv: a.hybrid_search(spec, qt, qv, K, fusion=fu, rrf_k=60), ctx.support("hybrid", "built-in")))
        else:
            guarded(ctx, f"{fu} client-side", lambda fu=fu: score(f"{fu} client-side", lambda qt, qv: _client_side(a, spec, qt, qv, fu), "client-side"))


def _client_side(a, spec, qt, qv, fu: str) -> list[int]:
    if fu == "rrf":
        return fusion.rrf([a.text_search(spec, qt, PREFETCH), a.doc_vector_search(spec, qv, PREFETCH)], k=60, limit=K)
    scored_text = getattr(a, "text_search_scored", None)
    scored_vec = getattr(a, "doc_vector_search_scored", None)
    if not (scored_text and scored_vec):
        raise NotSupported("DBSF needs scores from both legs")
    return fusion.dbsf([scored_text(spec, qt, PREFETCH), scored_vec(spec, qv, PREFETCH)], limit=K)
