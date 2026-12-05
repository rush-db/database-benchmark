"""Probe: FalkorDB 6.0 undirected shortestPath() against allShortestPaths() LIMIT 1.

On 4.x the adapter used allShortestPaths((s)-[:KNOWS*1..6]-(t)) ... LIMIT 1,
because shortestPath() rejected undirected patterns. The 6.0 engine evaluates
shortestPath() with a bidirectional breadth-first search and follows both
edge directions for an undirected pattern (graph/src/runtime/eval.rs,
eval_shortest_path, at tag v6.0.4); the path-functions page puts no direction
restriction on the pattern (https://docs.falkordb.com/cypher/functions).

Routes (same graph and range index as the adapter's load_graph):

  allShortestPaths   MATCH (s), (t) WITH s, t MATCH p = allShortestPaths((s)-[:KNOWS*1..6]-(t)) RETURN length(p) LIMIT 1
  shortestPath       MATCH (s), (t) WITH s, t, shortestPath((s)-[:KNOWS*1..6]-(t)) AS p RETURN length(p)

Pairs are the same 200 as rbench.disciplines.traversals (random.Random(17),
the dev-scale graph); every length is checked against the BFS oracle.

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up falkordb
    taskset -c 8-11 .venv/bin/python probes/falkordb-shortest-path.py
    .venv/bin/rbench down falkordb

The probe calls adapter.reset() (deletes the rbench graph) before loading.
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


def route(a, spec: GraphSpec, shape: str, x: int, y: int, max_hops: int):
    if x == y:
        return 0
    lbl, rel = spec.node_label, spec.edge_type
    pat = f"(s)-[:{rel}*1..{max_hops}]-(t)"
    head = f"MATCH (s:{lbl} {{node_id: $a}}), (t:{lbl} {{node_id: $b}}) "
    if shape == "allShortestPaths":
        q = head + f"WITH s, t MATCH p = allShortestPaths({pat}) RETURN length(p) AS d LIMIT 1"
    else:
        q = head + f"WITH s, t, shortestPath({pat}) AS p RETURN length(p) AS d"
    rows = a._run(q, {"a": int(x), "b": int(y)})
    return int(rows[0]["d"]) if rows and rows[0]["d"] is not None else None


def run_route(name: str, fn, pairs, adj, max_hops: int) -> None:
    lat, wrong = [], 0
    for x, y in pairs:
        t0 = time.perf_counter()
        got = fn(x, y)
        lat.append((time.perf_counter() - t0) * 1000)
        if got != shortest_path_len(adj, x, y, max_hops):
            wrong += 1
    s = latency_summary(lat)
    print(f"{name:<18} {len(pairs):>5} {s['p50_ms']:11.1f} {s['p95_ms']:11.1f} {s['max_ms']:11.1f} {sum(lat) / 1000:9.1f}  {wrong}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pairs", type=int, default=200)
    ap.add_argument("--scale", default="dev", choices=["smoke", "dev"])
    args = ap.parse_args()

    ctx = SimpleNamespace(scale=args.scale, params=SCALES[args.scale], datasets={})
    nodes, edges = load_graph(ctx)
    spec = GraphSpec(name="bench_graph")
    adj = adjacency(edges)
    rng = random.Random(17)  # same draw as rbench.disciplines.traversals.run
    starts = rng.sample([n["node_id"] for n in nodes], ctx.params["graph_starts"])
    pairs = [(rng.choice(starts), rng.choice(starts)) for _ in range(ctx.params["graph_starts"])][: args.pairs]
    dist = collections.Counter(shortest_path_len(adj, x, y, 6) for x, y in pairs)
    print("BFS distances:", ", ".join(f"{k}: {v}" for k, v in sorted(dist.items(), key=lambda kv: (kv[0] is None, kv[0] or 0))))

    a = load_system("falkordb").make_adapter()
    a.connect()
    try:
        a.reset()
        t0 = time.perf_counter()
        a.load_graph(spec, nodes, edges)
        print(f"falkordb {a.server_version()}: {len(nodes):,} nodes, {len(edges):,} edges loaded in {time.perf_counter() - t0:.1f} s\n")
        print(f"{'route':<18} {'pairs':>5} {'p50 ms':>11} {'p95 ms':>11} {'max ms':>11} {'total s':>9}  wrong")
        for shape in ("allShortestPaths", "shortestPath", "allShortestPaths", "shortestPath"):
            run_route(shape, lambda x, y, shape=shape: route(a, spec, shape, x, y, 6), pairs, adj, 6)
    finally:
        a.reset()
        a.close()


if __name__ == "__main__":
    main()
