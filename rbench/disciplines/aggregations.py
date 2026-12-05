"""Area 7: aggregations over taxi-trip rows. Group-by, count, sum, average,
min/max, distinct and filtered aggregates; latency and exactness against the
oracle. A wrong answer is marked wrong whatever its speed. See spec.md."""

from __future__ import annotations

from ..adapters.base import AggQuery, batched
from ..datasets import synthetic
from ..metrics import latency_summary
from ..oracle import aggregate_rows, compare_agg
from .common import Ctx, guarded, settle_limit, timed, wait_until

TABLE = "trips"

QUERIES: dict[str, AggQuery] = {
    "count(*)": AggQuery(TABLE, (), {"n": ("count", None)}),
    "group by payment: count, sum(fare)": AggQuery(TABLE, ("payment",), {"n": ("count", None), "fare": ("sum", "fare")}),
    "group by vendor: avg(distance), max(fare)": AggQuery(TABLE, ("vendor",), {"dist": ("avg", "distance_km"), "max_fare": ("max", "fare")}),
    "group by pickup_hour: avg(tip)": AggQuery(TABLE, ("pickup_hour",), {"tip": ("avg", "tip")}),
    "group by pickup_zone (263 groups): count": AggQuery(TABLE, ("pickup_zone",), {"n": ("count", None)}),
    "count distinct dropoff_zone": AggQuery(TABLE, (), {"zones": ("count_distinct", "dropoff_zone")}),
    "filtered: card, passengers>=2, group by vendor": AggQuery(
        TABLE, ("vendor",), {"n": ("count", None), "fare": ("sum", "fare")}, filter=("and", ("eq", "payment", "card"), ("range", "passengers", 2, None))
    ),
    "two keys: vendor x payment": AggQuery(TABLE, ("vendor", "payment"), {"n": ("count", None), "min_fare": ("min", "fare")}),
}


def run(ctx: Ctx) -> None:
    rows = synthetic.trips(ctx.params["rows"])
    a = ctx.adapter
    a.reset()
    guarded(ctx, "load", lambda: _load(ctx, rows))
    for name, q in QUERIES.items():
        guarded(ctx, name, lambda name=name, q=q: _query(ctx, rows, name, q))


def _load(ctx: Ctx, rows) -> None:
    a = ctx.adapter
    a.create_table(TABLE, synthetic.TRIP_COLUMNS)
    for chunk in batched(rows, 1000):
        a.insert_rows(TABLE, chunk, batch_size=1000)
    wait_until(lambda: a.count(TABLE) >= len(rows), timeout=settle_limit(ctx))


def _query(ctx: Ctx, rows, name: str, q: AggQuery) -> None:
    a = ctx.adapter
    want = aggregate_rows(rows, q)
    got = []
    lat = []
    for _ in range(ctx.params["warmup"]):
        a.aggregate(q)
    for _ in range(max(5, ctx.params["warmup"])):
        got, ms = timed(lambda: a.aggregate(q))
        lat.append(ms)
    ok, detail = compare_agg(got, want, q, rel_tol=1e-6)
    ctx.rec.measure(name, {"groups": len(want), **latency_summary(lat)}, support=ctx.support("agg." + q.aggs[next(iter(q.aggs))][0], ctx.support("agg")))
    ctx.rec.check(name, ok, detail)
