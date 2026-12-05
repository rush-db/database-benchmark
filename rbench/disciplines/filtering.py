"""Area 2: metadata filtering. Recall under a filter at fixed selectivities,
with filters that agree with the vectors (category follows the cluster) and
filters that don't (tenant is uniform), plus pure filter reads with and
without payload indexes. Filtered ANN runs over the whole search-breadth
sweep. See spec.md."""

from __future__ import annotations

import os
import time

from ..adapters.base import VectorCollectionSpec, batched, matches
from ..datasets import load_vectors
from ..metrics import latency_summary, recall_at_k
from ..oracle import exact_knn
from .common import Ctx, guarded, timed

K = 10


def filters(n_tenants: int = 1000) -> dict[str, tuple]:
    return {
        "tenant 0.1% (uncorrelated)": ("in", "tenant", list(range(max(1, n_tenants // 1000)))),
        "tenant 1% (uncorrelated)": ("in", "tenant", list(range(n_tenants // 100))),
        "tenant 10% (uncorrelated)": ("in", "tenant", list(range(n_tenants // 10))),
        "tenant 50% (uncorrelated)": ("in", "tenant", list(range(n_tenants // 2))),
        "category 10% (correlated)": ("eq", "category", "books"),
        "price range ~5%": ("range", "price", 1.0, 1.4),
        "combined": ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0)),
    }


def run(ctx: Ctx) -> None:
    vs = load_vectors(ctx)
    anns = [s for s in ctx.adapter.vector_series(ctx.params["ef_sweep"]) if not s.exact]
    if os.environ.get("RBENCH_FILTER_ROUTES_ONLY"):
        # Measure only the adapter's `filter_routes` (indexed collection), into
        # their own output directory, without re-running the main series.
        guarded(ctx, "setup (indexed)", lambda: _run(ctx, vs, anns, True, "indexed", routes_only=True))
        return
    for indexed in (True, False):
        tag = "indexed" if indexed else "no payload index"
        guarded(ctx, f"setup ({tag})", lambda indexed=indexed, tag=tag: _run(ctx, vs, anns, indexed, tag))


def _run(ctx: Ctx, vs, anns, indexed: bool, tag: str, routes_only: bool = False) -> None:
    ann = anns[0] if anns else None
    a = ctx.adapter
    a.reset()
    build = ann.build if ann else {}
    spec = VectorCollectionSpec(
        name="bench_filter",
        dims=vs.dims,
        metric=vs.metric,
        index=ann.index if ann else "flat",
        index_params=build,
        payload_fields=vs.payload_fields,
        indexed_payload_fields=tuple(vs.payload_fields) if indexed else (),
    )
    t0 = time.perf_counter()
    a.create_vector_collection(spec)
    for chunk in batched(vs.items, 500):
        a.insert_vectors(spec, chunk)
    a.finish_vector_load(spec)
    ctx.rec.measure(f"load ({tag})", {"time_until_queryable_s": round(time.perf_counter() - t0, 4)})
    for fname, f in filters().items():
        selectivity = sum(matches(f, p) for p in vs.items.payloads) / len(vs.items)
        truth = exact_knn(vs.items, vs.queries, K, vs.metric, filter=f)
        modes = [] if routes_only else [("exact", True, {})]
        for series in [] if routes_only else anns:
            # Every point of the ANN series' search-breadth sweep, so filtered
            # recall is a curve against latency like unfiltered recall
            # (CHARTER §6). The build follows the collection's index, so only
            # series sharing it are measured here. An adapter may give the
            # points it documents for filtered queries (`filter_sweep`).
            if series.index == spec.index and series.build == spec.index_params:
                sweep = getattr(a, "filter_sweep", lambda s: s.sweep)(series)
                modes += [(f"{series.label} {_fmt(p)}", False, p) for p in sweep]
        if indexed:
            # Alternative routes the vendor documents for filtered ANN (an
            # adapter's `filter_routes`), each measured as its own labelled series.
            for route_label, route_params, route_support in getattr(a, "filter_routes", lambda: [])():
                modes.append((route_label, False, {**route_params, "_support": route_support}))
        for mode, exact, params in modes:
            label = f"{fname} | {mode} ({tag})"
            guarded(ctx, label, lambda: _filtered_search(ctx, spec, vs, truth, f, exact, params, label, selectivity))
        if not routes_only:
            label = f"{fname} | filter only ({tag})"
            guarded(ctx, label, lambda: _filter_only(ctx, spec, vs, f, label, selectivity))
        if indexed:
            # Filter-only routes the vendor documents (an adapter's
            # `filter_only_routes`, e.g. an index hint), each its own series.
            for route_label, route_params in getattr(a, "filter_only_routes", lambda: [])():
                label = f"{fname} | filter only, {route_label} ({tag})"
                guarded(ctx, label, lambda p=route_params, label=label: _filter_only(ctx, spec, vs, f, label, selectivity, p))


def _fmt(params: dict) -> str:
    return " ".join(f"{k}={v}" for k, v in params.items())


def _filtered_search(ctx: Ctx, spec, vs, truth, f, exact, params, label, selectivity) -> None:
    a = ctx.adapter
    params = dict(params)
    support = params.pop("_support", None) or ctx.support("filter.vector")
    for q in vs.queries[: ctx.params["warmup"]]:
        a.vector_search(spec, q.tolist(), K, filter=f, exact=exact, params=params)
    lat, recalls = [], []
    t0 = time.perf_counter()
    for qi, q in enumerate(vs.queries):
        got, ms = timed(lambda q=q: a.vector_search(spec, q.tolist(), K, filter=f, exact=exact, params=params))
        lat.append(ms)
        recalls.append(recall_at_k(got, truth[qi], K))
        bad = [d for d in got if not matches(f, vs.items.payloads[d])]
        if bad:
            ctx.rec.check(label, False, f"returned {len(bad)} records outside the filter")
            return
    wall = time.perf_counter() - t0
    recall = sum(recalls) / len(recalls)
    ctx.rec.measure(
        label,
        {"selectivity": round(selectivity, 5), "recall_at_10": round(recall, 5), "qps": round(len(lat) / wall, 2), **latency_summary(lat)},
        support=support,
        params=params,
        strategy=getattr(a, "filter_strategy", "unspecified"),
    )
    if exact:
        ctx.rec.check(label, recall >= 0.99, f"exact filtered recall {recall:.4f}")


def _filter_only(ctx: Ctx, spec, vs, f, label, selectivity, params=None) -> None:
    a = ctx.adapter
    want = {i for i, p in enumerate(vs.items.payloads) if matches(f, p)}
    query = (lambda: a.filter_query(spec, f, limit=len(vs.items), params=params)) if params else (lambda: a.filter_query(spec, f, limit=len(vs.items)))
    if params:
        query()  # a route may prepare per filter (e.g. pick the hinted index) before timing
    lat = []
    got: set[int] = set()
    for _ in range(max(3, ctx.params["warmup"])):
        out, ms = timed(query)
        lat.append(ms)
        got = set(out)
    ctx.rec.measure(label, {"selectivity": round(selectivity, 5), "matches": len(want), **latency_summary(lat)}, support=ctx.support("filter.only"))
    ctx.rec.check(label, got == want, f"{len(got ^ want)} ids differ from the oracle")
