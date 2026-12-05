"""Probe: HelixDB aggregations, Cypher against the native aggregate operations.

Every aggregation over 1M trip rows took seconds through Cypher (`MATCH (n:trips) WHERE ... RETURN keys, count(*), sum() ...`),
all correct, count(*) alone included. HelixDB's operation tree has aggregate
terminals that run inside the transaction (projections guide: "Aggregates:
count, sum, min, max, mean, groupCount"; AST in crates/ast/src/traversal.rs at
v3.5.1: `count`, `group_count {property}`, `aggregate_by {function, property}`
with function count|sum|min|max|mean). They aggregate one stream; there is no
multi-key or multi-function group-by terminal.

Routes per AggQuery of rbench.disciplines.aggregations.QUERIES:

  current           adapter.aggregate (Cypher)
  native            one stream per output cell, all in one /v2/query request:
                    count(*) -> count; count(f) / sum / avg / min / max ->
                    aggregate_by; count distinct -> number of group_count rows.
                    Group-bys: group_count(key) on the filtered stream gives the
                    groups and their count(*) (one request; the second key is a
                    group_count per first-key value); other functions are one
                    aggregate_by per group over nodes_where(... AND key = value)
                    (a second request). Group keys come from the database, not
                    from the harness.
  native + indexes  the same after node_equality indexes on the group and
                    filter keys (node_range on passengers), so per-group streams
                    are index lookups. The aggregation area creates no indexes
                    for any system, so this row is information, not a candidate
                    series, unless the area adds indexes for every system.

Results are checked with rbench.oracle.compare_agg against aggregate_rows over
the same synthetic rows (rel_tol 1e-6), as the area does.

Run (after the RushDB pass: the stack takes DB_CPUSET 0-7 like the main run):

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up helixdb
    taskset -c 8-11 .venv/bin/python probes/helixdb-aggregations.py            # 1M rows, as the dev scale
    taskset -c 8-11 .venv/bin/python probes/helixdb-aggregations.py --rows 100000   # quick look
    .venv/bin/rbench down helixdb

Each request must finish inside the server's 30 s query deadline; per-group
entries are sent in chunks (--chunk) so one request does not carry every scan.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from typing import Any, Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rbench.adapters.base import AggQuery, batched  # noqa: E402
from rbench.adapters.helixdb import nodes_where  # noqa: E402
from rbench.datasets import synthetic  # noqa: E402
from rbench.disciplines.aggregations import QUERIES, TABLE  # noqa: E402
from rbench.harness.systems import load_system  # noqa: E402
from rbench.metrics import latency_summary  # noqa: E402
from rbench.oracle import aggregate_rows, compare_agg  # noqa: E402

FN = {"sum": "sum", "avg": "mean", "min": "min", "max": "max", "count": "count"}


def _and(*fs) -> Optional[tuple]:
    parts = [f for f in fs if f is not None]
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else ("and", *parts)


def _scalar(v: Any) -> Any:
    """count -> a number; aggregate_by -> [{"<prop>_<Fn>": x}] (production_contracts.rs)."""
    while isinstance(v, list):
        if not v:
            return None
        v = v[0]
    if isinstance(v, dict):
        return next(iter(v.values()), None)
    return v


def _cell(f: Optional[tuple], fn: str, field: Optional[str]) -> dict:
    src = nodes_where(TABLE, f)
    if fn == "count" and field is None:
        return {"count": {"input": src}}
    return {"aggregate_by": {"input": src, "function": FN[fn], "property": field}}


def read(a, entries: list[tuple[str, dict]], chunk: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for part in batched(entries, chunk):
        out.update(a.query("read", part, [n for n, _ in part]))
    return out


def group_counts(a, f: Optional[tuple], key: str) -> list[tuple[Any, int]]:
    rows = a.query("read", [("g", {"group_count": {"input": nodes_where(TABLE, f), "property": key}})], ["g"])["g"]
    return [(r[key], int(r["count"])) for r in rows]


def native_aggregate(a, q: AggQuery, chunk: int) -> list[dict[str, Any]]:
    if not q.group_by:
        entries = []
        for name, (fn, field) in q.aggs.items():
            if fn == "count_distinct":
                entries.append((name, {"group_count": {"input": nodes_where(TABLE, q.filter), "property": field}}))
            else:
                entries.append((name, _cell(q.filter, fn, field)))
        res = read(a, entries, chunk)
        row = {}
        for name, (fn, _) in q.aggs.items():
            row[name] = len(res[name]) if fn == "count_distinct" else _scalar(res[name])
        return [row]

    # groups and their sizes from group_count (one or two levels)
    groups: list[tuple[dict[str, Any], int]] = []
    k0 = q.group_by[0]
    for v0, n0 in group_counts(a, q.filter, k0):
        if len(q.group_by) == 1:
            groups.append(({k0: v0}, n0))
            continue
        if len(q.group_by) > 2:
            raise NotImplementedError("more than two group keys")
        k1 = q.group_by[1]
        for v1, n1 in group_counts(a, _and(q.filter, ("eq", k0, v0)), k1):
            groups.append(({k0: v0, k1: v1}, n1))

    entries = []
    for gi, (keys, _) in enumerate(groups):
        gf = _and(q.filter, *[("eq", k, v) for k, v in keys.items()])
        for name, (fn, field) in q.aggs.items():
            if fn == "count" and field is None:
                continue  # already known from group_count
            if fn == "count_distinct":
                entries.append((f"g{gi}_{name}", {"group_count": {"input": nodes_where(TABLE, gf), "property": field}}))
            else:
                entries.append((f"g{gi}_{name}", _cell(gf, fn, field)))
    res = read(a, entries, chunk) if entries else {}
    out = []
    for gi, (keys, n) in enumerate(groups):
        row = dict(keys)
        for name, (fn, field) in q.aggs.items():
            if fn == "count" and field is None:
                row[name] = n
            elif fn == "count_distinct":
                row[name] = len(res[f"g{gi}_{name}"])
            else:
                row[name] = _scalar(res[f"g{gi}_{name}"])
        out.append(row)
    return out


def measure(fn, reps: int, warmup: int):
    for _ in range(warmup):
        fn()
    lat, got = [], None
    for _ in range(reps):
        t0 = time.perf_counter()
        got = fn()
        lat.append((time.perf_counter() - t0) * 1000)
    return got, latency_summary(lat)


def run_routes(a, rows, tag: str, reps: int, warmup: int, chunk: int) -> None:
    print(f"\n## {tag}\n{'query':<48} {'route':<8} {'p50 ms':>10} {'p95 ms':>10}  check")
    for qname, q in QUERIES.items():
        want = aggregate_rows(rows, q)
        for rname, fn in (("current", lambda q=q: a.aggregate(q)), ("native", lambda q=q: native_aggregate(a, q, chunk))):
            try:
                got, s = measure(fn, reps, warmup)
            except Exception as e:  # noqa: BLE001 - a deadline or refusal is a result too
                print(f"{qname:<48} {rname:<8} error: {str(e)[:120]}")
                continue
            ok, detail = compare_agg(got, want, q, rel_tol=1e-6)
            print(f"{qname:<48} {rname:<8} {s['p50_ms']:10.1f} {s['p95_ms']:10.1f}  {detail}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--rows", type=int, default=1_000_000, help="trip rows (dev scale: 1,000,000)")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--chunk", type=int, default=8, help="per-group entries per /v2/query request")
    ap.add_argument("--no-index-phase", action="store_true", help="skip the information-only indexed phase")
    args = ap.parse_args()

    rows = synthetic.trips(args.rows)
    a = load_system("helixdb").make_adapter()
    a.connect()
    try:
        t0 = time.perf_counter()
        a.create_table(TABLE, synthetic.TRIP_COLUMNS)
        for chunk in batched(rows, 1000):
            a.insert_rows(TABLE, chunk, batch_size=1000)
        print(f"helixdb {a.server_version()}: {a.count(TABLE):,} rows loaded in {time.perf_counter() - t0:.1f} s", flush=True)

        run_routes(a, rows, "no index (as the aggregation area runs)", args.reps, args.warmup, args.chunk)
        if not args.no_index_phase:
            keys = {k for q in QUERIES.values() for k in q.group_by} | {"payment"}
            for k in sorted(keys):
                a._create_index({"node_equality": {"label": TABLE, "property": k}})
            a._create_index({"node_range": {"label": TABLE, "property": "passengers"}})
            run_routes(a, rows, f"indexes on {', '.join(sorted(keys))}, range on passengers (information only)", args.reps, args.warmup, args.chunk)
    finally:
        a.close()


if __name__ == "__main__":
    main()
