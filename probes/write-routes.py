"""Write area: an adapter's default route next to the vendor routes it lists in
`write_routes()` (Memgraph IN_MEMORY_ANALYTICAL import, Neo4j IN CONCURRENT
TRANSACTIONS, Qdrant upload_points with parallel streams).

Each route loads the same CSV and the same nested customers the write area
uses, times the load and the settle until the count matches, and checks the
count. The write area itself measures these routes once its `write_routes`
hook is in place; until then this probe is how they are exercised.

Run only on a probe stack (this resets the system's data):

    set -a; . profiles/workstation-12g.env; set +a
    .venv/bin/rbench up <system>
    taskset -c 8-11 .venv/bin/python probes/write-routes.py <system> [rows] [customers]
    .venv/bin/rbench down <system>
"""

from __future__ import annotations

import os
import sys
import time

from rbench.datasets import data_dir, synthetic
from rbench.disciplines.common import wait_until
from rbench.harness.systems import load_system


def main() -> None:
    system = load_system(sys.argv[1])
    n_rows = int(sys.argv[2]) if len(sys.argv) > 2 else 2_000
    n_customers = int(sys.argv[3]) if len(sys.argv) > 3 else 200
    a = system.make_adapter()
    a.connect()
    rows = synthetic.trips(n_rows)
    customers = synthetic.nested_customers(n_customers)
    path = os.path.join(data_dir(), f"trips-{len(rows)}.csv")
    if not os.path.exists(path):
        synthetic.write_csv(rows, path)
    print(f"{system.name} {a.server_version()}: {len(rows)} rows, {len(customers)} customers")
    routes = [{"label": "default", "route": None, "json_batches": [500], "csv": True}, *a.write_routes()]
    for r in routes:
        a.write_route = r["route"]
        try:
            if r.get("csv", True):
                a.reset()
                t0 = time.perf_counter()
                n = a.ingest_csv("trips", path, synthetic.TRIP_COLUMNS)
                load = time.perf_counter() - t0
                settle = wait_until(lambda: a.count("trips") >= len(rows), timeout=600)
                print(f"  CSV bulk | {r['label']}: load {load:.3f}s, queryable {load + settle:.3f}s, {len(rows) / (load + settle):,.0f} rows/s, count ok {a.count('trips') == len(rows)} (returned {n})")
            for b in r.get("json_batches", [500]):
                a.reset()
                t0 = time.perf_counter()
                a.ingest_json("Customer", customers, batch_size=b)
                load = time.perf_counter() - t0
                settle = wait_until(lambda: a.count("Customer") >= len(customers), timeout=600)
                print(f"  nested JSON batch={b} | {r['label']}: load {load:.3f}s, queryable {load + settle:.3f}s, count ok {a.count('Customer') == len(customers)}")
        finally:
            a.write_route = None
    a.reset()
    a.close()


if __name__ == "__main__":
    main()
