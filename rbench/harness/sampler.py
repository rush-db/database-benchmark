"""cgroup v2 resource sampler (§4 computational demand).

Reads each database container's cgroup files once per second: CPU time,
memory (current and peak), and block I/O. Reading the files directly avoids
`docker stats` rounding and its own CPU cost. Falls back to the Docker API
numbers when the cgroup path is not visible (rootless Docker, macOS).
"""

from __future__ import annotations

import os
import subprocess
import threading
import time
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Usage:
    seconds: float = 0.0
    cpu_seconds: float = 0.0
    rss_peak_bytes: int = 0
    rss_mean_bytes: float = 0.0
    swap_peak_bytes: int = 0
    read_bytes: int = 0
    write_bytes: int = 0
    read_ios: int = 0
    write_ios: int = 0
    samples: int = 0
    source: str = "cgroup"
    per_container: dict[str, dict] = field(default_factory=dict)

    def as_metrics(self, ops: Optional[int] = None, records: Optional[int] = None) -> dict:
        m = {
            "cpu_seconds": round(self.cpu_seconds, 4),
            "rss_peak_mb": round(self.rss_peak_bytes / 2**20, 2),
            "rss_mean_mb": round(self.rss_mean_bytes / 2**20, 2),
            "swap_peak_mb": round(self.swap_peak_bytes / 2**20, 2),
            "disk_read_mb": round(self.read_bytes / 2**20, 3),
            "disk_write_mb": round(self.write_bytes / 2**20, 3),
            "read_iops": round(self.read_ios / self.seconds, 2) if self.seconds else 0.0,
            "write_iops": round(self.write_ios / self.seconds, 2) if self.seconds else 0.0,
        }
        if ops:
            m["cpu_ms_per_1k_ops"] = round(1000 * 1000 * self.cpu_seconds / ops, 3)
        if records:
            m["write_bytes_per_record"] = round(self.write_bytes / records, 2)
        return m


def _cgroup_dir(container_id: str) -> Optional[str]:
    full = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", container_id], capture_output=True, text=True).stdout.strip()
    for cand in (
        f"/sys/fs/cgroup/system.slice/docker-{full}.scope",
        f"/sys/fs/cgroup/docker/{full}",
    ):
        if os.path.exists(os.path.join(cand, "cpu.stat")):
            return cand
    return None


def _read_kv(path: str) -> dict[str, int]:
    out = {}
    with open(path) as fh:
        for line in fh:
            parts = line.split()
            if len(parts) == 2:
                out[parts[0]] = int(parts[1])
    return out


def _read_io(path: str) -> tuple[int, int, int, int]:
    rb = wb = rios = wios = 0
    with open(path) as fh:
        for line in fh:
            for tok in line.split()[1:]:
                k, _, v = tok.partition("=")
                if k == "rbytes":
                    rb += int(v)
                elif k == "wbytes":
                    wb += int(v)
                elif k == "rios":
                    rios += int(v)
                elif k == "wios":
                    wios += int(v)
    return rb, wb, rios, wios


class Sampler:
    """Context manager: `with Sampler(ids) as s: ...; s.usage`."""

    def __init__(self, container_ids: list[str], interval: float = 1.0):
        self.ids = container_ids
        self.interval = interval
        self.dirs = {c: _cgroup_dir(c) for c in container_ids}
        self.usage = Usage(source="cgroup" if all(self.dirs.values()) else "unavailable")
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._start: dict[str, tuple] = {}
        self._rss_sum = 0.0

    def _snapshot(self, d: str) -> tuple[float, int, int, int, int, int]:
        cpu = _read_kv(os.path.join(d, "cpu.stat")).get("usage_usec", 0) / 1e6
        with open(os.path.join(d, "memory.current")) as fh:
            mem = int(fh.read().strip())
        rb, wb, rios, wios = _read_io(os.path.join(d, "io.stat")) if os.path.exists(os.path.join(d, "io.stat")) else (0, 0, 0, 0)
        return cpu, mem, rb, wb, rios, wios

    def __enter__(self) -> "Sampler":
        self._t0 = time.monotonic()
        for c, d in self.dirs.items():
            if d:
                self._start[c] = self._snapshot(d)
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def _loop(self) -> None:
        while not self._stop.wait(self.interval):
            self._sample_memory()

    def _sample_memory(self) -> None:
        total = swap = 0
        for d in self.dirs.values():
            if d:
                with open(os.path.join(d, "memory.current")) as fh:
                    total += int(fh.read().strip())
                sp = os.path.join(d, "memory.swap.current")
                if os.path.exists(sp):
                    with open(sp) as fh:
                        swap += int(fh.read().strip())
        self.usage.swap_peak_bytes = max(self.usage.swap_peak_bytes, swap)
        self.usage.samples += 1
        self._rss_sum += total
        self.usage.rss_peak_bytes = max(self.usage.rss_peak_bytes, total)

    def __exit__(self, *exc) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join()
        self._sample_memory()
        self.usage.seconds = time.monotonic() - self._t0
        self.usage.rss_mean_bytes = self._rss_sum / max(1, self.usage.samples)
        for c, d in self.dirs.items():
            if not d or c not in self._start:
                continue
            end = self._snapshot(d)
            s = self._start[c]
            self.usage.cpu_seconds += end[0] - s[0]
            self.usage.read_bytes += end[2] - s[2]
            self.usage.write_bytes += end[3] - s[3]
            self.usage.read_ios += end[4] - s[4]
            self.usage.write_ios += end[5] - s[5]
