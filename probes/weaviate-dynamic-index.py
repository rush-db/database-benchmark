"""Probe: Weaviate vector routes at 100K, hnsw (as run) against dynamic and the vendor defaults.

The adapter's series is `hnsw` (maxConnections 16, efConstruction 128, ef swept)
with ASYNC_INDEXING at its default (false); the `dynamic` series (flat until
10,000 objects, then HNSW) was not supported because Weaviate creates a dynamic
index only with ASYNC_INDEXING=true. This probe loads the same 100K x 1536
vectors through the adapter for each series and reports load time, time until
queryable (the adapter waits for vectorQueueLength 0 and READY), recall@10 and
latency per ef, so it answers two questions on one stack setting:

  1. dynamic vs hnsw: does the dynamic route (which is HNSW past 10,000
     objects) differ from hnsw at 100K in recall, latency or build time?
  2. ASYNC_INDEXING=true vs false: run the probe once per setting and compare
     the hnsw rows (import decoupled from indexing, per the vector-index docs).

Series:

  hnsw              the run's config (M 16, efConstruction 128), ef swept
  dynamic           same HNSW config, threshold 10,000 (needs ASYNC_INDEXING=true)
  hnsw defaults     Weaviate's own defaults (maxConnections 32, efConstruction
                    128, ef -1 = dynamic ef), one point; the adapter's
                    RBENCH_PROFILE=defaults series

Recall is computed against rbench.oracle.exact_knn, as in rbench.disciplines.vector.

Run twice (after the RushDB pass: the stack takes DB_CPUSET 0-7 like the main run):

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up weaviate
    taskset -c 8-11 .venv/bin/python probes/weaviate-dynamic-index.py      # dynamic reports "not supported"
    .venv/bin/rbench down weaviate
    WEAVIATE_ASYNC_INDEXING=true .venv/bin/rbench up weaviate
    taskset -c 8-11 .venv/bin/python probes/weaviate-dynamic-index.py
    .venv/bin/rbench down weaviate

The probe calls adapter.reset() (deletes every collection) before each series.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rbench.adapters.base import NotSupported, VectorCollectionSpec, batched  # noqa: E402
from rbench.adapters.weaviate import DYNAMIC_THRESHOLD, HNSW_EF_CONSTRUCTION, HNSW_M  # noqa: E402
from rbench.datasets import load_vectors  # noqa: E402
from rbench.disciplines.common import SCALES  # noqa: E402
from rbench.harness.systems import load_system  # noqa: E402
from rbench.metrics import latency_summary, recall_at_k  # noqa: E402
from rbench.oracle import exact_knn  # noqa: E402

K = 10


def run_series(a, vs, truth, label: str, index: str, build: dict, sweep: list[dict], warmup: int) -> None:
    a.reset()
    spec = VectorCollectionSpec(name="probe_vectors", dims=vs.dims, metric=vs.metric, index=index, index_params=build, payload_fields=vs.payload_fields)
    t0 = time.perf_counter()
    try:
        a.create_vector_collection(spec)
    except NotSupported as e:
        print(f"{label:<16} not supported: {e}")
        return
    for chunk in batched(vs.items, 500):
        a.insert_vectors(spec, chunk)
    load_s = time.perf_counter() - t0
    a.finish_vector_load(spec)
    queryable_s = time.perf_counter() - t0
    # Shard state after the wait: a dynamic index still answering from flat
    # would show recall 1.0 at flat-scan latency in the rows below.
    nodes = a.http.get("/v1/nodes", params={"output": "verbose", "collection": "Probe_vectors"}).json().get("nodes", [])
    for sh in (s for n in nodes for s in (n.get("shards") or [])):
        print(f"{label:<16} shard {sh.get('name')}: objects {sh.get('objectCount')}, {sh.get('vectorIndexingStatus')}, queue {sh.get('vectorQueueLength')}, compressed {sh.get('compressed')}")
    for params in sweep:
        for q in vs.queries[:warmup]:
            a.vector_search(spec, q.tolist(), K, params=params)
        lat, recalls = [], []
        t1 = time.perf_counter()
        for qi, q in enumerate(vs.queries):
            s0 = time.perf_counter()
            got = a.vector_search(spec, q.tolist(), K, params=params)
            lat.append((time.perf_counter() - s0) * 1000)
            recalls.append(recall_at_k(got, truth[qi], K))
        wall = time.perf_counter() - t1
        s = latency_summary(lat)
        pt = " ".join(f"{k}={v}" for k, v in params.items()) or "ef=-1 (dynamic)"
        print(f"{label:<16} {pt:<16} {load_s:8.1f} {queryable_s:11.1f} {sum(recalls) / len(recalls):8.4f} {s['p50_ms']:8.2f} {s['p99_ms']:8.2f} {len(lat) / wall:8.1f}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ef", type=int, nargs="+", default=[64, 128, 256])
    ap.add_argument("--warmup", type=int, default=50)
    args = ap.parse_args()

    ctx = SimpleNamespace(scale="dev", params=SCALES["dev"], datasets={})
    vs = load_vectors(ctx)
    truth = exact_knn(vs.items, vs.queries, K, vs.metric)
    a = load_system("weaviate").make_adapter()
    a.connect()
    build = {"max_connections": HNSW_M, "ef_construction": HNSW_EF_CONSTRUCTION}
    sweep = [{"ef": ef} for ef in args.ef]
    print(f"weaviate {a.server_version()}, {len(vs.items):,} x {vs.dims}, {len(vs.queries)} queries; ASYNC_INDEXING as set on the stack\n")
    print(f"{'series':<16} {'point':<16} {'load s':>8} {'queryable s':>11} {'recall':>8} {'p50 ms':>8} {'p99 ms':>8} {'QPS':>8}")
    try:
        run_series(a, vs, truth, "hnsw", "hnsw", build, sweep, args.warmup)
        run_series(a, vs, truth, "dynamic", "dynamic", {**build, "threshold": DYNAMIC_THRESHOLD}, sweep, args.warmup)
        run_series(a, vs, truth, "hnsw defaults", "hnsw", {}, [{}], args.warmup)
    finally:
        a.reset()
        a.close()


if __name__ == "__main__":
    main()
