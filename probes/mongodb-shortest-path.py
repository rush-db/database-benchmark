"""Probe: MongoDB shortest path, one full-depth $graphLookup against depth-bounded routes.

Shortest path (emulated) took seconds per pair, all 200 lengths correct, and
most of an hour per repetition. The adapter runs one $graphLookup with
maxDepth 5 (6 hops) and takes the smallest depthField of the target.
$graphLookup has no early stop, so every pair expands the whole 6-hop ball
even when the target is 2 hops away. MongoDB documents $graphLookup (maxDepth,
depthField, restrictSearchWithMatch) as its graph route; it has no
shortest-path operator.

Routes (all server-side, same documents and adjacency arrays as the adapter):

  current         adapter.shortest_path_len: one $graphLookup, maxDepth 5
  deepening       maxDepth 0, 1, 2, ... until the target appears (AGE's
                  emulation widens depth the same way); a pair at distance d
                  costs d lookups of radius <= d, an unreachable pair 6
  bidirectional   for L = 1..6: is ball(a, ceil(L/2)) ∩ ball(b, floor(L/2))
                  non-empty? Each ball is a $graphLookup -> $unwind -> $group
                  of ids (no 16 MB document), the second one inside $lookup,
                  intersected with $setIntersection in the same pipeline. The
                  first L that intersects is the distance. Balls never exceed
                  radius 3 at max_hops 6.

Pairs are the same 200 as rbench.disciplines.traversals (random.Random(17),
the dev-scale graph) and every length is checked against the BFS oracle
(rbench.oracle.shortest_path_len). The current route takes seconds per pair, so
by default it runs on the first 20 pairs only (--current-pairs).

Run (after the RushDB pass: the stack takes DB_CPUSET 0-7 like the main run):

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up mongodb
    taskset -c 8-11 .venv/bin/python probes/mongodb-shortest-path.py
    .venv/bin/rbench down mongodb

The probe calls adapter.reset() (drops the rbench database) before loading.
"""

from __future__ import annotations

import argparse
import collections
import os
import random
import sys
import time
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rbench.adapters.base import GraphSpec  # noqa: E402
from rbench.datasets import load_graph  # noqa: E402
from rbench.disciplines.common import SCALES  # noqa: E402
from rbench.harness.systems import load_system  # noqa: E402
from rbench.metrics import latency_summary  # noqa: E402
from rbench.oracle import adjacency, shortest_path_len  # noqa: E402


def lookup(coll: str, max_depth: int) -> dict:
    return {"$graphLookup": {"from": coll, "startWith": "$knows", "connectFromField": "knows", "connectToField": "_id", "maxDepth": max_depth, "as": "reach"}}


def deepening(db, spec: GraphSpec, a: int, b: int, max_hops: int):
    if a == b:
        return 0
    coll = spec.node_label
    for d in range(1, max_hops + 1):
        pipe = [{"$match": {"_id": a}}, lookup(coll, d - 1), {"$unwind": "$reach"}, {"$match": {"reach._id": b}}, {"$limit": 1}, {"$project": {"_id": 1}}]
        if list(db[coll].aggregate(pipe, allowDiskUse=True)):
            return d
    return None


def ball(coll: str, x: int, r: int) -> list[dict]:
    """One document {ids: [...]} with every node within r hops of x, x excluded."""
    if r == 0:
        return [{"$match": {"_id": x}}, {"$project": {"_id": 0, "ids": {"$literal": []}}}]
    return [{"$match": {"_id": x}}, lookup(coll, r - 1), {"$unwind": "$reach"}, {"$group": {"_id": None, "ids": {"$addToSet": "$reach._id"}}}]


def bidirectional(db, spec: GraphSpec, a: int, b: int, max_hops: int):
    if a == b:
        return 0
    coll = spec.node_label
    for length in range(1, max_hops + 1):
        ra, rb = (length + 1) // 2, length // 2
        pipe = ball(coll, a, ra) + [
            {"$lookup": {"from": coll, "pipeline": ball(coll, b, rb), "as": "other"}},
            {"$project": {"hit": {"$gt": [{"$size": {"$setIntersection": [
                {"$concatArrays": ["$ids", [a]]},
                {"$concatArrays": [{"$ifNull": [{"$first": "$other.ids"}, []]}, [b]]},
            ]}}, 0]}}},
        ]
        rows = list(db[coll].aggregate(pipe, allowDiskUse=True))
        if rows and rows[0]["hit"]:
            return length
    return None


def run_route(name: str, fn, pairs, adj, max_hops: int) -> None:
    lat, wrong = [], 0
    for x, y in pairs:
        t0 = time.perf_counter()
        got = fn(x, y)
        lat.append((time.perf_counter() - t0) * 1000)
        if got != shortest_path_len(adj, x, y, max_hops):
            wrong += 1
    s = latency_summary(lat)
    print(f"{name:<16} {len(pairs):>5} {s['p50_ms']:11.1f} {s['p95_ms']:11.1f} {s['max_ms']:11.1f} {sum(lat) / 1000:9.1f}  {wrong}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pairs", type=int, default=200)
    ap.add_argument("--current-pairs", type=int, default=20, help="pairs for the slow current route (0 skips it)")
    args = ap.parse_args()

    ctx = SimpleNamespace(scale="dev", params=SCALES["dev"], datasets={})
    nodes, edges = load_graph(ctx)
    spec = GraphSpec(name="bench_graph")
    adj = adjacency(edges)
    # same draw as rbench.disciplines.traversals.run
    rng = random.Random(17)
    starts = rng.sample([n["node_id"] for n in nodes], ctx.params["graph_starts"])
    pairs = [(rng.choice(starts), rng.choice(starts)) for _ in range(ctx.params["graph_starts"])][: args.pairs]
    dist = collections.Counter(shortest_path_len(adj, x, y, 6) for x, y in pairs)
    print("BFS distances:", ", ".join(f"{k}: {v}" for k, v in sorted(dist.items(), key=lambda kv: (kv[0] is None, kv[0] or 0))))

    a = load_system("mongodb").make_adapter()
    a.connect()
    try:
        a.reset()
        t0 = time.perf_counter()
        a.load_graph(spec, nodes, edges)
        print(f"mongodb {a.server_version()}: {len(nodes):,} nodes, {len(edges):,} edges loaded in {time.perf_counter() - t0:.1f} s\n")
        print(f"{'route':<16} {'pairs':>5} {'p50 ms':>11} {'p95 ms':>11} {'max ms':>11} {'total s':>9}  wrong")
        run_route("deepening", lambda x, y: deepening(a.db, spec, x, y, 6), pairs, adj, 6)
        run_route("bidirectional", lambda x, y: bidirectional(a.db, spec, x, y, 6), pairs, adj, 6)
        if args.current_pairs:
            sub = pairs[: args.current_pairs]
            run_route("current", lambda x, y: a.shortest_path_len(spec, x, y, 6), sub, adj, 6)
            run_route("deepening (same)", lambda x, y: deepening(a.db, spec, x, y, 6), sub, adj, 6)
    finally:
        a.reset()
        a.close()


if __name__ == "__main__":
    main()
