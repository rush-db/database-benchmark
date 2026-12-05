"""Probe: why Milvus filter-only reads had a near-constant latency at every selectivity.

Filter-only reads cost about the same from 0.1% to 50% selectivity, indexed or
not, and far more than filtered searches on the same collection.
The adapter reads with `query_iterator`. pymilvus 3.0.2 builds the iterator
with an extra `query` (limit 1) that fixes an MVCC timestamp, then sends every
page with that timestamp as `guarantee_timestamp` (QueryIterator.__setup_ts_by_request
and next() in pymilvus/client/iterator/query_iterator.py). A query that must
see "now" waits until the query node's service time passes it (Milvus
consistency doc), which would cost a roughly constant wait whatever the work.

Routes measured on one collection (dev dataset, 100K x 1536, adapter load path):

  current            adapter.filter_query (query_iterator, collection default)
  iter Bounded       query_iterator(..., consistency_level=Bounded)
  iter Eventually    query_iterator(..., consistency_level=Eventually)
  query Bounded      plain query(filter, output_fields=["id"]), no limit
  query Strong       the same with Strong (diagnostic: isolates the wait)
  query limit=16384  plain query with limit 16384, Bounded, only where the
                     filter matches <= 16,384 rows (Milvus's topk/limit cap)
  limit-1 Strong / limit-1 Eventually
                     query(limit=1): no work, so p50 is the wait itself

Every route's ids are checked against the same oracle as
rbench.disciplines.filtering._filter_only (the Python `matches` over the payloads).

Run (after the RushDB pass: the stack takes DB_CPUSET 0-7 like the main run):

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up milvus
    taskset -c 8-11 .venv/bin/python probes/milvus-filter-only.py            # both phases
    taskset -c 8-11 .venv/bin/python probes/milvus-filter-only.py --indexed  # indexed only
    .venv/bin/rbench down milvus

The probe calls adapter.reset() (drops every collection): never point it at a
stack another run is using.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rbench.adapters.base import VectorCollectionSpec, batched, matches  # noqa: E402
from rbench.datasets import load_vectors  # noqa: E402
from rbench.disciplines.common import SCALES  # noqa: E402
from rbench.disciplines.filtering import filters  # noqa: E402
from rbench.harness.systems import load_system  # noqa: E402
from rbench.metrics import latency_summary  # noqa: E402

BOUNDED, EVENTUALLY = 2, 3  # pymilvus.client.types.ConsistencyLevel; the iterator path passes the level through unconverted
MAX_LIMIT = 16_384  # Milvus topk/limit cap (https://milvus.io/docs/limitations.md)


def iterate(client, name: str, expr: str, limit: int, **kw) -> list[int]:
    it = client.query_iterator(name, batch_size=10_000, limit=limit, filter=expr, output_fields=["id"], **kw)
    out: list[int] = []
    try:
        while True:
            page = it.next()
            if not page:
                break
            out += [int(r["id"]) for r in page]
    finally:
        it.close()
    return out


def routes(a, spec, f, n: int, n_match: int) -> dict:
    c, name, expr = a.client, spec.name, a.native_filter(f)
    r = {
        "current (query_iterator, default level)": lambda: a.filter_query(spec, f, limit=n),
        "iter Bounded": lambda: iterate(c, name, expr, n, consistency_level=BOUNDED),
        "iter Eventually": lambda: iterate(c, name, expr, n, consistency_level=EVENTUALLY),
        "query Bounded (no limit)": lambda: [int(x["id"]) for x in c.query(name, filter=expr, output_fields=["id"], consistency_level="Bounded")],
        "query Strong (no limit)": lambda: [int(x["id"]) for x in c.query(name, filter=expr, output_fields=["id"], consistency_level="Strong")],
    }
    if n_match <= MAX_LIMIT:
        r[f"query Bounded limit={MAX_LIMIT}"] = lambda: [int(x["id"]) for x in c.query(name, filter=expr, output_fields=["id"], limit=MAX_LIMIT, consistency_level="Bounded")]
    return r


def measure(fn, reps: int, warmup: int):
    for _ in range(warmup):
        fn()
    lat, got = [], None
    for _ in range(reps):
        t0 = time.perf_counter()
        got = fn()
        lat.append((time.perf_counter() - t0) * 1000)
    return got, latency_summary(lat)


def run_phase(a, vs, indexed: bool, reps: int, warmup: int) -> None:
    ann = a.vector_series(SCALES["dev"]["ef_sweep"])[1]  # the HNSW series the filtering area builds
    spec = VectorCollectionSpec(
        name="probe_filter", dims=vs.dims, metric=vs.metric, index=ann.index, index_params=ann.build,
        payload_fields=vs.payload_fields, indexed_payload_fields=tuple(vs.payload_fields) if indexed else (),
    )
    a.reset()
    t0 = time.perf_counter()
    a.create_vector_collection(spec)
    for chunk in batched(vs.items, 500):
        a.insert_vectors(spec, chunk)
    a.finish_vector_load(spec)
    tag = "indexed" if indexed else "no payload index"
    print(f"\n## {tag}: loaded {len(vs.items):,} in {time.perf_counter() - t0:.1f} s", flush=True)

    c = a.client
    for label, kw in (("limit-1 Strong", "Strong"), ("limit-1 Eventually", "Eventually")):
        _, s = measure(lambda kw=kw: c.query(spec.name, filter="id >= 0", output_fields=["id"], limit=1, consistency_level=kw), reps, warmup)
        print(f"{label:<45} p50 {s['p50_ms']:8.2f} ms  p95 {s['p95_ms']:8.2f}")

    print(f"\n{'filter':<28} {'route':<45} {'matches':>8} {'p50 ms':>9} {'p95 ms':>9}  ok")
    for fname, f in filters().items():
        want = {i for i, p in enumerate(vs.items.payloads) if matches(f, p)}
        for rname, fn in routes(a, spec, f, len(vs.items), len(want)).items():
            try:
                got, s = measure(fn, reps, warmup)
            except Exception as e:  # noqa: BLE001 - a route the server refuses is a result too
                print(f"{fname:<28} {rname:<45} {'':>8} error: {str(e)[:120]}")
                continue
            ok = set(got) == want
            print(f"{fname:<28} {rname:<45} {len(want):>8} {s['p50_ms']:9.2f} {s['p95_ms']:9.2f}  {'yes' if ok else f'NO ({len(set(got) ^ want)} differ)'}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--indexed", action="store_true", help="only the indexed phase")
    ap.add_argument("--reps", type=int, default=20)
    ap.add_argument("--warmup", type=int, default=3)
    args = ap.parse_args()

    ctx = SimpleNamespace(scale="dev", params=SCALES["dev"], datasets={})
    vs = load_vectors(ctx)
    a = load_system("milvus").make_adapter()
    a.connect()
    print(f"milvus {a.server_version()}, {len(vs.items):,} x {vs.dims}")
    try:
        for indexed in (True,) if args.indexed else (True, False):
            run_phase(a, vs, indexed, args.reps, args.warmup)
    finally:
        a.reset()
        a.close()


if __name__ == "__main__":
    main()
