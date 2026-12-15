"""Shared pieces of every discipline: scales, the run context and timing."""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, Optional

from ..adapters.base import Adapter, NotSupported, settle_s
from ..harness.results import Recorder
from ..harness.sampler import Sampler, Usage
from ..metrics import latency_summary

# Scale presets. "smoke" proves every adapter works end to end in minutes and
# is what CI runs; numbers from it are never published. "dev" and "full" are
# both publishable when every result states its scale and host profile
# (CHARTER §2); full scale on a dedicated host is a future series. Datasets are
# in disciplines/*/spec.md.
SCALES: dict[str, dict[str, Any]] = {
    "smoke": {
        "vectors": 2_000, "dims": 32, "vector_queries": 20,
        "docs": 300, "doc_queries": 20, "doc_dims": 32,
        "customers": 200, "drift_customers": 200,
        "rows": 2_000, "single_commits": 50,
        "enforce_rows": 200, "enforce_bad": 20, "commerce_rows": 1_000, "populated_rows": 2_000, "wide_per_label": 40,
        "graph_nodes": 500, "graph_starts": 10,
        "ef_sweep": [16, 64], "writers": [1, 4], "batch_sizes": [100, 500],
        "warmup": 3,
        "settle_s": 600,
    },
    # Real datasets cut to fit a shared 32 GB workstation (rbench.datasets.SCALE_DATASETS):
    # dbpedia 100K x 1536, BEIR SciDocs, the LDBC SNB SF10 Person-KNOWS graph, 1M rows.
    # Publishable with its scale and host profile stated (CHARTER §2).
    "dev": {
        "vectors": 100_000, "dims": 1536, "vector_queries": 1_000,
        "docs": 0, "doc_queries": 0, "doc_dims": 384,
        "customers": 20_000, "drift_customers": 10_000,
        "rows": 1_000_000, "single_commits": 1_000,
        "enforce_rows": 1_000, "enforce_bad": 200, "commerce_rows": 10_000, "populated_rows": 1_000_000, "wide_per_label": 2_000,
        "graph_nodes": 0, "graph_starts": 200,
        "ef_sweep": [16, 32, 64, 128, 256, 512], "writers": [1, 8, 32], "batch_sizes": [100, 500, 5_000],
        "warmup": 50,
        "settle_s": 600,
    },
    "full": {
        "vectors": 1_000_000, "dims": 1536, "vector_queries": 1_000,
        "docs": 0, "doc_queries": 0, "doc_dims": 384,  # docs come from BEIR
        "customers": 100_000, "drift_customers": 50_000,
        "rows": 10_000_000, "single_commits": 2_000,
        "enforce_rows": 10_000, "enforce_bad": 1_000, "commerce_rows": 100_000, "populated_rows": 10_000_000, "wide_per_label": 20_000,
        "graph_nodes": 0, "graph_starts": 200,  # graph: LDBC SNB SF100 Person-KNOWS
        "ef_sweep": [16, 32, 64, 128, 256, 512], "writers": [1, 8, 32], "batch_sizes": [100, 500, 5_000],
        "warmup": 50,
        "settle_s": 7_200,  # documented index builds at 1M vectors and 10M rows can take over 600 s
    },
}


@dataclass
class Ctx:
    adapter: Adapter
    rec: Recorder
    scale: str
    params: dict[str, Any]
    container_ids: list[str] = field(default_factory=list)
    make_adapter: Optional[Callable[[], Adapter]] = None  # fresh connection, for concurrent writers
    restart: Optional[Callable[[], float]] = None  # restart the database containers, keep their data; returns seconds until ready
    restack: Optional[Callable[[dict[str, str]], float]] = None  # a new, empty stack with these server settings ({} = default)
    datasets: dict[str, Any] = field(default_factory=dict)

    @contextmanager
    def sample(self) -> Iterator[Usage]:
        with Sampler(self.container_ids) as s:
            yield s.usage

    def support(self, feature: str, default: str = "built-in") -> str:
        s = self.adapter.support.get(feature)
        return s.value if s is not None else default


# The request timeout every system gets (METHOD.md §1): a measured request that
# takes longer is an error of its series (recorded, so the series is never
# placed), never a slow result. The value each run used is in env.json (limits).
REQUEST_TIMEOUT_S = float(os.environ.get("RBENCH_REQUEST_TIMEOUT_S", "60"))


class RequestTimeout(Exception):
    """A measured request ran past REQUEST_TIMEOUT_S."""


def timed(fn: Callable[[], Any]) -> tuple[Any, float]:
    t0 = time.perf_counter()
    out = fn()
    ms = (time.perf_counter() - t0) * 1000.0
    if ms > REQUEST_TIMEOUT_S * 1000.0:
        raise RequestTimeout(f"a request took {ms / 1000:.1f} s, over the {REQUEST_TIMEOUT_S:.0f} s request timeout")
    return out, ms


FLOOR_SERIES = "client round-trip floor (no-op)"


def client_floor(ctx: Ctx, warmup: int = 20, n: int = 200) -> None:
    """Time the adapter's no-op round trip on its own client and connection
    (CHARTER §12): the floor every latency in this area includes. Recorded at
    the start of every area and repetition, next to that area's latencies."""
    a = ctx.adapter
    try:
        for _ in range(warmup):
            a.noop()
    except NotSupported:
        return
    lat = [timed(a.noop)[1] for _ in range(n)]
    ctx.rec.measure(FLOOR_SERIES, latency_summary(lat), support="client", route=a.noop_route)


def guarded(ctx: Ctx, series: str, fn: Callable[[], None]) -> None:
    """Run one series; NotSupported and errors (a request timeout included) are
    recorded, never fatal."""
    try:
        fn()
    except NotSupported as e:
        ctx.rec.not_supported(series, str(e))
    except Exception as e:  # noqa: BLE001
        ctx.rec.error(series, e)
    finally:
        # The adapter's own route checks (Adapter.method_check) made while it ran.
        for ok, detail in getattr(ctx.adapter, "take_method_checks", lambda: [])():
            ctx.rec.check(series, ok, detail)


def settle_limit(ctx: Ctx) -> float:
    """Seconds a system gets after a load for its indexes to become usable and
    its data queryable (METHOD.md §1): per scale, recorded in env.json (limits).
    Running past it is an error of the series."""
    return float(ctx.params.get("settle_s", settle_s()))


def wait_until(pred: Callable[[], bool], timeout: float | None = None, interval: float = 0.05) -> float:
    """Poll until pred() is true, within the settle limit; returns the seconds
    it took (time until queryable)."""
    timeout = timeout or settle_s()
    t0 = time.perf_counter()
    last = ""
    while True:
        try:
            if pred():
                return time.perf_counter() - t0
        except NotSupported:
            raise
        except Exception as e:  # noqa: BLE001 - not queryable yet
            last = f" (last error: {type(e).__name__}: {str(e)[:200]})"
        if time.perf_counter() - t0 > timeout:
            raise TimeoutError(f"not queryable after {timeout}s{last}")
        time.sleep(interval)
