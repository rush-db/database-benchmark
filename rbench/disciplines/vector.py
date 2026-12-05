"""Area 1: vector search. Recall@10 against QPS over each system's search-breadth
sweep, per index type, with exact search as its own series. With RBENCH_COLD=1,
the first ANN series also gets a cold-start series (CHARTER §5). See spec.md."""

from __future__ import annotations

import os
import time

from ..adapters.base import NotSupported, VectorCollectionSpec, batched
from ..datasets import load_vectors
from ..metrics import latency_summary, recall_at_k
from ..oracle import exact_knn
from .common import Ctx, guarded, settle_limit, timed

K = 10


def run(ctx: Ctx) -> None:
    p = ctx.params
    vs = load_vectors(ctx)
    truth = exact_knn(vs.items, vs.queries, K, vs.metric)
    series_list = ctx.adapter.vector_series(p["ef_sweep"])
    first_ann = next((s for s in series_list if not s.exact), None)
    if os.environ.get("RBENCH_COLD") == "only":
        # The cold pass: only the first ANN series (warm sweep, then cold start).
        series_list = [first_ann] if first_ann else []
    # Series that need server settings run last, each on its own new stack;
    # the default stack is brought back after them.
    series_list = sorted(series_list, key=lambda s: bool(s.server_env))
    current: dict[str, str] = {}
    try:
        for series in series_list:
            def one(s=series):
                nonlocal current
                if s.server_env != current:
                    _restack(ctx, s.server_env)
                    current = s.server_env
                _run_series(ctx, vs, truth, s, cold=s is first_ann and os.environ.get("RBENCH_COLD") in ("1", "only"))
            guarded(ctx, series.label, one)
    finally:
        if current:
            _restack(ctx, {})


def _restack(ctx: Ctx, server_env: dict[str, str]) -> None:
    if ctx.restack is None:
        raise NotSupported(f"server settings {server_env} need a server stack the harness can restart")
    ctx.adapter.close()
    ctx.restack(server_env)
    ctx.adapter.connect()


def _run_series(ctx: Ctx, vs, truth, series, cold: bool = False) -> None:
    a = ctx.adapter
    a.reset()
    spec = VectorCollectionSpec(
        name="bench_vectors",
        dims=vs.dims,
        metric=vs.metric,
        index=series.index,
        index_params=series.build,
        payload_fields=vs.payload_fields,
    )
    batch = ctx.params.get("vector_batch", 500)
    with ctx.sample() as load_usage:
        t0 = time.perf_counter()
        a.create_vector_collection(spec)
        for chunk in batched(vs.items, batch):
            a.insert_vectors(spec, chunk)
        load_s = time.perf_counter() - t0
        a.finish_vector_load(spec)
        queryable_s = time.perf_counter() - t0
    build_info = getattr(a, "vector_build_info", lambda spec: {})(spec)
    ctx.rec.measure(
        f"{series.label} load",
        {"load_s": round(load_s, 4), "time_until_queryable_s": round(queryable_s, 4), "vectors": len(vs.items), **load_usage.as_metrics(records=len(vs.items))},
        support=series.support.value,
        quantization=series.quantization,
        **({"server_env": series.server_env} if series.server_env else {}),
        **({"build_info": build_info} if build_info else {}),
    )
    for params in series.sweep:
        label = series.label + "".join(f" {k}={v}" for k, v in params.items())
        for q in vs.queries[: ctx.params["warmup"]]:
            a.vector_search(spec, q.tolist(), K, exact=series.exact, params=params)
        lat, recalls = [], []
        with ctx.sample() as usage:
            t0 = time.perf_counter()
            for qi, q in enumerate(vs.queries):
                got, ms = timed(lambda q=q: a.vector_search(spec, q.tolist(), K, exact=series.exact, params=params))
                lat.append(ms)
                recalls.append(recall_at_k(got, truth[qi], K))
            wall = time.perf_counter() - t0
        recall = sum(recalls) / len(recalls)
        ctx.rec.measure(
            label,
            {"recall_at_10": round(recall, 5), "qps": round(len(lat) / wall, 2), **latency_summary(lat), **usage.as_metrics(ops=len(lat))},
            support=series.support.value,
            params=params,
            quantization=series.quantization,
            latencies_ms=[round(x, 3) for x in lat],
            **({"server_env": series.server_env} if series.server_env else {}),
        )
        if series.exact:
            ctx.rec.check(label, recall >= 0.99, f"exact search recall {recall:.4f}")
        else:
            ctx.rec.check(label, recall > 0.0, f"recall {recall:.4f}")
    if cold and ctx.restart is not None:
        guarded(ctx, f"{series.label} cold start", lambda: _cold(ctx, vs, truth, series, spec))


COLD_QUERIES = 100


def _cold(ctx: Ctx, vs, truth, series, spec) -> None:
    """Cold start: restart the database process with its data, then query with
    no warm-up. Measures the restart until ready, the time until the first
    query is answered (retrying while the system is still loading), and the
    latency and recall of the first COLD_QUERIES queries. The OS page cache is
    not dropped (that needs root on the host), so this is a cold process, not
    a cold disk; the label says so. The sweep's middle point is used for every
    system."""
    a = ctx.adapter
    params = series.sweep[len(series.sweep) // 2]
    label = series.label + "".join(f" {k}={v}" for k, v in params.items()) + " | cold start (process restart, no warm-up, OS page cache kept)"
    a.close()
    restart_s = ctx.restart()
    a.connect()
    q0 = vs.queries[0].tolist()
    t0 = time.perf_counter()
    deadline = t0 + settle_limit(ctx)
    while True:
        try:
            a.vector_search(spec, q0, K, exact=series.exact, params=params)
            break
        except Exception:  # noqa: BLE001 - still loading; anything else fails at the deadline
            if time.perf_counter() > deadline:
                raise
            time.sleep(0.05)
    first_s = time.perf_counter() - t0
    lat, recalls = [], []
    for qi, q in enumerate(vs.queries[1 : COLD_QUERIES + 1], start=1):
        got, ms = timed(lambda q=q: a.vector_search(spec, q.tolist(), K, exact=series.exact, params=params))
        lat.append(ms)
        recalls.append(recall_at_k(got, truth[qi], K))
    recall = sum(recalls) / len(recalls)
    ctx.rec.measure(
        label,
        {"restart_s": round(restart_s, 3), "first_query_s": round(first_s, 4), "recall_at_10": round(recall, 5), **latency_summary(lat)},
        support=series.support.value,
        params=params,
        quantization=series.quantization,
        latencies_ms=[round(x, 3) for x in lat],
    )
    ctx.rec.check(label, recall > 0.0, f"recall {recall:.4f}")
