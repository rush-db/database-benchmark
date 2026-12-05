"""Probe: HelixDB filter-only reads, Cypher `MATCH ... WHERE` against the native operation tree.

With payload indexes, filter-only reads on ranges and combined filters were
much slower than on equality filters. The adapter's filter_query sends Cypher
(`MATCH (n:L) WHERE ... RETURN n.doc_id LIMIT n`). HelixDB's filtering guide
says a source predicate (`nodes_where`) "is eligible for index push-down, so
filter here whenever you can", and the adapter already uses `nodes_where` as
the candidate source for prefiltered vector search.

Routes, on one collection loaded with the adapter (dev dataset, 100K x 1536
vectors stored on the nodes, as in the filtering area):

  current          adapter.filter_query (Cypher, POST /v2/cypher)
  native values    values(nodes_where($label = L AND pred), ["doc_id"])   (POST /v2/query)
  native where     values(where(nodes_where($label = L), pred), ["doc_id"])
                   (the guide's "filter a stream" form; expected slower, shows
                   whether push-down happens in the source predicate)

Phases: first without payload indexes, then the same nodes after creating the
adapter's payload indexes (node_equality, node_range for floats), which
backfill existing nodes. The vector index is not built: no route reads it.
Ids are checked against the oracle of rbench.disciplines.filtering._filter_only.

Run (after the RushDB pass: the stack takes DB_CPUSET 0-7 like the main run):

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up helixdb
    taskset -c 8-11 .venv/bin/python probes/helixdb-filter-only.py
    .venv/bin/rbench down helixdb     # down removes the volume: the next probe starts empty

Loading 100K x 1536 takes minutes. Use a fresh stack: the adapter's reset
deletes in batches and a reloaded store is several times slower to load.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rbench.adapters.base import VectorCollectionSpec, batched, matches  # noqa: E402
from rbench.adapters.helixdb import label_predicate, native_predicate, nodes_where  # noqa: E402
from rbench.datasets import load_vectors  # noqa: E402
from rbench.disciplines.common import SCALES  # noqa: E402
from rbench.disciplines.filtering import filters  # noqa: E402
from rbench.harness.systems import load_system  # noqa: E402
from rbench.metrics import latency_summary  # noqa: E402


def native_values(a, label: str, f) -> list[int]:
    rows = a.query("read", [("r", {"values": {"input": nodes_where(label, f), "properties": ["doc_id"]}})], ["r"])["r"]
    return [int(r["doc_id"]) for r in rows]


def native_where(a, label: str, f) -> list[int]:
    src = {"where": {"input": {"nodes_where": {"predicate": label_predicate(label)}}, "predicate": native_predicate(f)}}
    rows = a.query("read", [("r", {"values": {"input": src, "properties": ["doc_id"]}})], ["r"])["r"]
    return [int(r["doc_id"]) for r in rows]


def measure(fn, reps: int, warmup: int):
    for _ in range(warmup):
        fn()
    lat, got = [], None
    for _ in range(reps):
        t0 = time.perf_counter()
        got = fn()
        lat.append((time.perf_counter() - t0) * 1000)
    return got, latency_summary(lat)


def run_routes(a, spec, vs, tag: str, reps: int, warmup: int) -> None:
    print(f"\n## {tag}\n{'filter':<28} {'route':<16} {'matches':>8} {'p50 ms':>9} {'p95 ms':>9}  ok")
    for fname, f in filters().items():
        want = {i for i, p in enumerate(vs.items.payloads) if matches(f, p)}
        routes = {
            "current cypher": lambda f=f: a.filter_query(spec, f, limit=len(vs.items)),
            "native values": lambda f=f: native_values(a, spec.name, f),
            "native where": lambda f=f: native_where(a, spec.name, f),
        }
        for rname, fn in routes.items():
            try:
                got, s = measure(fn, reps, warmup)
            except Exception as e:  # noqa: BLE001 - a deadline or refusal is a result too
                print(f"{fname:<28} {rname:<16} {len(want):>8} error: {str(e)[:120]}")
                continue
            ok = set(got) == want and len(got) == len(want)
            print(f"{fname:<28} {rname:<16} {len(want):>8} {s['p50_ms']:9.2f} {s['p95_ms']:9.2f}  {'yes' if ok else f'NO ({len(set(got) ^ want)} differ, {len(got)} rows)'}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--reps", type=int, default=20)
    ap.add_argument("--warmup", type=int, default=3)
    args = ap.parse_args()

    ctx = SimpleNamespace(scale="dev", params=SCALES["dev"], datasets={})
    vs = load_vectors(ctx)
    a = load_system("helixdb").make_adapter()
    a.connect()
    spec = VectorCollectionSpec(name="probe_filter", dims=vs.dims, metric=vs.metric, index="hnsw", payload_fields=vs.payload_fields)
    try:
        t0 = time.perf_counter()
        a.create_vector_collection(spec)
        for chunk in batched(vs.items, 500):
            a.insert_vectors(spec, chunk)
        print(f"helixdb {a.server_version()}: loaded {len(vs.items):,} x {vs.dims} in {time.perf_counter() - t0:.1f} s", flush=True)

        run_routes(a, spec, vs, "no payload index", args.reps, args.warmup)

        t0 = time.perf_counter()
        for field, t in vs.payload_fields.items():  # same index kinds as HelixDBAdapter.finish_vector_load
            a._create_index({"node_range" if t == "float" else "node_equality": {"label": spec.name, "property": field}})
        print(f"\npayload indexes built in {time.perf_counter() - t0:.1f} s")
        run_routes(a, spec, vs, "indexed", args.reps, args.warmup)
    finally:
        a.close()


if __name__ == "__main__":
    main()
