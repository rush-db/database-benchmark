"""Operational demand (§4): startup, recovery after kill -9, idle memory; and
developer-experience counts that anyone can check from the repository."""

from __future__ import annotations

import os
import re
import subprocess
import time
from typing import Any

from ..adapters.base import NotSupported, settle_s
from ..datasets import synthetic
from .sampler import Sampler
from .systems import ROOT, System, container_ids, down, up, wait_ready

TABLE = "ops_rows"


def operational(system: System, rows: int = 2_000) -> dict[str, Any]:
    """Cold startup, idle memory, then write `rows` acknowledged rows, kill -9
    every container, restart, and check every acknowledged row survived."""
    out: dict[str, Any] = {"system": system.name}
    down(system)
    out["startup_s"] = round(up(system), 2)
    ids = container_ids(system)
    with Sampler(ids, interval=0.5) as s:
        time.sleep(5)
    out["idle_rss_mb"] = round(s.usage.rss_peak_bytes / 2**20, 1)
    a = system.make_adapter()
    a.connect()
    try:
        a.reset()
        a.create_table(TABLE, synthetic.TRIP_COLUMNS)
        data = synthetic.trips(rows)
        for i in range(0, rows, 500):
            a.insert_rows(TABLE, data[i : i + 500], batch_size=500)
        before = a.count(TABLE)
    except NotSupported as e:
        a.close()
        out["recovery"] = f"not supported: {e}"
        down(system)
        return out
    a.close()
    for c in ids:
        subprocess.run(["docker", "kill", "--signal", "KILL", c], capture_output=True)
    t0 = time.monotonic()
    subprocess.run(["docker", "start", *ids], capture_output=True)
    wait_ready(system, timeout=settle_s())
    a = system.make_adapter()
    a.connect()
    deadline = time.monotonic() + settle_s()
    after = -1
    while time.monotonic() < deadline:
        try:
            after = a.count(TABLE)
            break
        except Exception:  # noqa: BLE001 - still recovering
            time.sleep(0.5)
    out["recovery_s"] = round(time.monotonic() - t0, 2)
    out["rows_acknowledged"] = before
    out["rows_after_recovery"] = after
    out["data_intact"] = after == before
    a.close()
    down(system)
    return out


def dx_counts(system: System) -> dict[str, Any]:
    """Counts from the repository: adapter size, settings changed from the
    defaults (rows of TUNING.md's settings table), services to run."""
    mod = system.adapter.split(":")[0].replace(".", "/") + ".py"
    path = os.path.join(ROOT, mod)
    loc = 0
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            loc = sum(1 for l in fh if l.strip() and not l.strip().startswith("#"))
    tuning = os.path.join(system.dir, "TUNING.md")
    settings = 0
    if os.path.exists(tuning):
        text = open(tuning, encoding="utf-8").read()
        m = re.search(r"## Settings changed.*?\n(\|.*?)(\n\n|\Z)", text, re.S)
        if m:
            settings = max(0, len([l for l in m.group(1).splitlines() if l.startswith("|")]) - 2)
    compose = open(system.compose_file, encoding="utf-8").read()
    body = re.split(r"^\S.*:\s*$", compose.split("\nservices:", 1)[-1], maxsplit=1, flags=re.M)[0]
    services = len(re.findall(r"^ {2}[A-Za-z0-9_.-]+:\s*$", body, re.M))
    return {"system": system.name, "adapter_loc": loc, "settings_changed": settings, "services": services, "images": len(system.images)}
