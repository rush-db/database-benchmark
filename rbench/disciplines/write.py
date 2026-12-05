"""Area 6: write path. Nested JSON (however each system models it), flat CSV
through the system's own bulk route, schema-first rows from 1..N writers,
and single-record commits. Every load ends with "time until queryable": the
count must match before the clock stops. See spec.md."""

from __future__ import annotations

import os
import threading
import time

from ..adapters.base import batched
from ..datasets import data_dir, synthetic
from .common import Ctx, guarded, settle_limit, wait_until

ROOT = "Customer"
TABLE = "trips"


def run(ctx: Ctx) -> None:
    p = ctx.params
    customers = synthetic.nested_customers(p["customers"])
    rows = synthetic.trips(p["rows"] if ctx.scale == "smoke" else min(p["rows"], 1_000_000))
    for b in p["batch_sizes"]:
        guarded(ctx, f"nested JSON batch={b}", lambda b=b: _json(ctx, customers, b))
    csv_path = os.path.join(data_dir(), f"trips-{len(rows)}.csv")
    if not os.path.exists(csv_path):
        synthetic.write_csv(rows, csv_path)
    guarded(ctx, "CSV bulk", lambda: _csv(ctx, csv_path, len(rows)))
    # Further vendor-documented load routes, each its own labelled series
    # (adapter.write_routes(); TUNING.md cites the source of each).
    a = ctx.adapter
    for r in getattr(a, "write_routes", lambda: [])():
        a.write_route = r["route"]
        try:
            for b in r.get("json_batches", p["batch_sizes"]):
                name = f"nested JSON batch={b} | {r['label']}"
                guarded(ctx, name, lambda b=b, name=name: _json(ctx, customers, b, name))
            if r.get("csv", True):
                name = f"CSV bulk | {r['label']}"
                guarded(ctx, name, lambda name=name, r=r: _csv(ctx, csv_path, len(rows), name, r.get("ingest_csv")))
        finally:
            a.write_route = None
    for w in p["writers"]:
        guarded(ctx, f"schema-first rows writers={w}", lambda w=w: _rows(ctx, rows, w))
    guarded(ctx, "single-record commits", lambda: _single(ctx, rows[: p["single_commits"]]))


def _json(ctx: Ctx, docs, batch: int, series: str = "") -> None:
    series = series or f"nested JSON batch={batch}"
    a = ctx.adapter
    a.reset()
    with ctx.sample() as u:
        t0 = time.perf_counter()
        n = a.ingest_json(ROOT, docs, batch_size=batch)
        load_s = time.perf_counter() - t0
        settle = wait_until(lambda: a.count(ROOT) >= len(docs), timeout=settle_limit(ctx))
    ctx.rec.measure(
        series,
        {"docs_per_s": round(n / load_s, 2), "load_s": round(load_s, 4), "time_until_queryable_s": round(load_s + settle, 4), **u.as_metrics(records=len(docs))},
        support=ctx.support("write.json"),
        modelling=getattr(a, "json_modelling", ""),
        durability=a.durability,
    )
    ctx.rec.check(series, a.count(ROOT) == len(docs), f"count {a.count(ROOT)}, expected {len(docs)}")


def _csv(ctx: Ctx, path: str, expected: int, series: str = "CSV bulk", ingest=None) -> None:
    a = ctx.adapter
    a.reset()
    with ctx.sample() as u:
        t0 = time.perf_counter()
        n = (ingest or a.ingest_csv)(TABLE, path, synthetic.TRIP_COLUMNS)
        load_s = time.perf_counter() - t0
        settle = wait_until(lambda: a.count(TABLE) >= expected, timeout=settle_limit(ctx))
    ctx.rec.measure(
        series,
        {"rows_per_s": round(n / load_s, 2), "load_s": round(load_s, 4), "time_until_queryable_s": round(load_s + settle, 4), **u.as_metrics(records=expected)},
        support=ctx.support("write.csv"),
        route=getattr(a, "write_route", None) or getattr(a, "csv_route", ""),
        durability=a.durability,
    )
    ctx.rec.check(series, a.count(TABLE) == expected, f"count {a.count(TABLE)}, expected {expected}")


def _rows(ctx: Ctx, rows, writers: int) -> None:
    a = ctx.adapter
    a.reset()
    a.create_table(TABLE, synthetic.TRIP_COLUMNS)
    shards = [rows[i::writers] for i in range(writers)]
    errors: list[BaseException] = []

    def work(shard):
        w = ctx.make_adapter() if (writers > 1 and ctx.make_adapter) else a
        try:
            if w is not a:
                w.connect()
            for chunk in batched(shard, 500):
                w.insert_rows(TABLE, chunk, batch_size=500)
        except BaseException as e:  # noqa: BLE001
            errors.append(e)
        finally:
            if w is not a:
                w.close()

    with ctx.sample() as u:
        t0 = time.perf_counter()
        threads = [threading.Thread(target=work, args=(s,)) for s in shards]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        load_s = time.perf_counter() - t0
        if errors:
            raise errors[0]
        settle = wait_until(lambda: a.count(TABLE) >= len(rows), timeout=settle_limit(ctx))
    ctx.rec.measure(
        f"schema-first rows writers={writers}",
        {"rows_per_s": round(len(rows) / load_s, 2), "load_s": round(load_s, 4), "time_until_queryable_s": round(load_s + settle, 4), **u.as_metrics(records=len(rows))},
        support=ctx.support("write.rows"),
        durability=a.durability,
    )
    ctx.rec.check(f"schema-first rows writers={writers}", a.count(TABLE) == len(rows), f"count {a.count(TABLE)}, expected {len(rows)}")


def _single(ctx: Ctx, rows) -> None:
    a = ctx.adapter
    a.reset()
    a.create_table(TABLE, synthetic.TRIP_COLUMNS)
    lat = []
    with ctx.sample() as u:
        t0 = time.perf_counter()
        for r in rows:
            t1 = time.perf_counter()
            a.insert_rows(TABLE, [r], batch_size=1)
            lat.append((time.perf_counter() - t1) * 1000)
        wall = time.perf_counter() - t0
    from ..metrics import latency_summary

    ctx.rec.measure(
        "single-record commits",
        {"commits_per_s": round(len(rows) / wall, 2), **latency_summary(lat), **u.as_metrics(ops=len(rows), records=len(rows))},
        support=ctx.support("write.rows"),
        durability=a.durability,
    )
    ctx.rec.check("single-record commits", a.count(TABLE) == len(rows), f"count {a.count(TABLE)}, expected {len(rows)}")
