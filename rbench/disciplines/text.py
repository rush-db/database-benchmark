"""Area 3: full-text search. nDCG@10, MRR@10, QPS and index lag, with each
system's default analyzer and its English analyzer. See spec.md."""

from __future__ import annotations

import time

from ..adapters.base import TextCollectionSpec, batched
from ..datasets import load_docs
from ..metrics import latency_summary, mrr_at_k, ndcg_at_k
from .common import Ctx, guarded, settle_limit, timed, wait_until

K = 10


def run(ctx: Ctx) -> None:
    ds = load_docs(ctx, with_vectors=False)
    for analyzer in getattr(ctx.adapter, "text_analyzers", ("default",)):
        guarded(ctx, f"{analyzer} analyzer", lambda analyzer=analyzer: _run(ctx, ds, analyzer))


def _run(ctx: Ctx, ds, analyzer: str) -> None:
    a = ctx.adapter
    a.reset()
    spec = TextCollectionSpec(name="bench_docs", analyzer=analyzer)
    t0 = time.perf_counter()
    a.create_text_collection(spec)
    for chunk in batched(ds.docs, 500):
        a.insert_docs(spec, chunk)
    load_s = time.perf_counter() - t0
    a.finish_text_load(spec)
    # Index lag: how long until a query for the last document's unique title finds it.
    last = ds.docs[-1]
    lag_s = wait_until(lambda: last.doc_id in a.text_search(spec, last.title, 50), timeout=settle_limit(ctx))
    ctx.rec.measure(
        f"{analyzer} load",
        {"load_s": round(load_s, 4), "time_until_queryable_s": round(time.perf_counter() - t0, 4), "index_lag_s": round(lag_s, 4)},
        support=ctx.support("text.bm25"),
        scoring=getattr(a, "text_scoring", "BM25"),
    )
    for _, qtext, _ in ds.queries[: ctx.params["warmup"]]:
        a.text_search(spec, qtext, K)
    lat, ndcg, mrr = [], [], []
    t0 = time.perf_counter()
    for qid, qtext, _ in ds.queries:
        got, ms = timed(lambda qtext=qtext: a.text_search(spec, qtext, K))
        lat.append(ms)
        ndcg.append(ndcg_at_k(got, ds.qrels[qid], K))
        mrr.append(mrr_at_k(got, ds.qrels[qid], K))
    wall = time.perf_counter() - t0
    score = sum(ndcg) / len(ndcg)
    ctx.rec.measure(
        f"{analyzer} analyzer",
        {"ndcg_at_10": round(score, 5), "mrr_at_10": round(sum(mrr) / len(mrr), 5), "qps": round(len(lat) / wall, 2), **latency_summary(lat)},
        support=ctx.support("text.bm25"),
        scoring=getattr(a, "text_scoring", "BM25"),
        latencies_ms=[round(x, 3) for x in lat],
    )
    ctx.rec.check(f"{analyzer} analyzer", score > 0.0, f"nDCG@10 {score:.4f}")
