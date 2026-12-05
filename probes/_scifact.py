"""Shared pieces of the route probes: connect to a stack that is already up,
load BEIR SciFact the way the text and hybrid areas do, and score a route
(nDCG@10 and p50 latency over the 300 test queries, after a warm-up).

Probes never start or stop a stack; see probes/README.md for the commands.
"""

from __future__ import annotations

import os
import sys
import time
from typing import Callable, Optional, Sequence

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from rbench.adapters.base import Adapter, batched  # noqa: E402
from rbench.cli import _pin_loadgen  # noqa: E402
from rbench.datasets import _beir  # noqa: E402
from rbench.datasets.synthetic import DocSet  # noqa: E402
from rbench.harness.systems import load_system  # noqa: E402
from rbench.metrics import ndcg_at_k, percentile, recall_at_k  # noqa: E402

K = 10
WARMUP = 50  # as the dev scale
DB_CPUS = set(range(8))  # the databases' cores (DB_CPUSET 0-7 in profiles/workstation-12g.env)

Route = Callable[[str, Optional[Sequence[float]]], list[int]]


def setup(system: str) -> Adapter:
    """Pin to the load-generator cores, then connect to the running stack."""
    _pin_loadgen()  # LOADGEN_CPUSET, as the CLI does; `taskset -c 8-11` works too
    if os.sched_getaffinity(0) & DB_CPUS:
        print(f"warning: running on CPUs {sorted(os.sched_getaffinity(0))}, which overlap the database's 0-7; launch with taskset -c 8-11", file=sys.stderr)
    a = load_system(system).make_adapter()
    a.connect()
    print(f"{system}: {a.server_version()}")
    return a


def scifact(with_vectors: bool) -> DocSet:
    ds = _beir("scifact", with_vectors)
    print(f"BEIR SciFact: {len(ds.docs)} documents, {len(ds.queries)} queries" + (f", {ds.dims}-d vectors" if with_vectors else ""))
    return ds


def load(a: Adapter, spec, ds: DocSet) -> float:
    """Create, fill and index a text collection exactly as the text/hybrid areas do."""
    t0 = time.perf_counter()
    a.create_text_collection(spec)
    for chunk in batched(ds.docs, 500):
        a.insert_docs(spec, chunk)
    a.finish_text_load(spec)
    return time.perf_counter() - t0


HEADER = f"{'route':<64} {'nDCG@10':>8} {'p50 ms':>8}"


def score(name: str, fn: Route, ds: DocSet, truth: Optional[dict[int, list[int]]] = None) -> list[float]:
    """Run one route over every query; print nDCG@10, p50 latency (and recall@10
    against `truth` when given). Returns the per-query nDCG@10 in query order."""
    for _, qt, qv in ds.queries[:WARMUP]:
        fn(qt, qv)
    lat, nd, rec = [], [], []
    for qid, qt, qv in ds.queries:
        t0 = time.perf_counter()
        got = fn(qt, qv)
        lat.append((time.perf_counter() - t0) * 1000.0)
        nd.append(ndcg_at_k(got, ds.qrels[qid], K))
        if truth is not None:
            rec.append(recall_at_k(got, truth[qid], K))
    line = f"{name:<64} {sum(nd) / len(nd):>8.4f} {percentile(lat, 50):>8.2f}"
    if rec:
        line += f"   recall@10 vs exact {sum(rec) / len(rec):.4f}"
    print(line, flush=True)
    return nd


def guarded(name: str, fn: Callable[[], object]) -> object:
    """Run one route; a failing route is reported and the probe goes on."""
    try:
        return fn()
    except Exception as e:  # noqa: BLE001
        print(f"{name:<64} FAILED: {type(e).__name__}: {str(e).splitlines()[0][:160]}", flush=True)
        return None
