"""env.json: everything needed to tell whether two runs are comparable (CHARTER §1)."""

from __future__ import annotations

import datetime
import json
import os
import platform
import re
import shutil
import subprocess
from importlib import metadata
from typing import Any

from .systems import ROOT, System, binary_pin, image_digests, on_registry, package_pin

CLIENT_PACKAGES = ["numpy", "duckdb", "httpx", "psycopg", "neo4j", "falkordb", "qdrant-client", "weaviate-client", "pymilvus", "chromadb-client", "pymongo", "elasticsearch", "clickhouse-connect", "redis", "lancedb", "rushdb", "ladybug"]


def _sh(*cmd: str) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:  # noqa: BLE001
        return ""


def _cpu_model() -> str:
    try:
        with open("/proc/cpuinfo") as fh:
            for line in fh:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor()


def _mem_total_gb() -> float:
    try:
        with open("/proc/meminfo") as fh:
            for line in fh:
                if line.startswith("MemTotal"):
                    return round(int(line.split()[1]) / 2**20, 1)
    except OSError:
        pass
    return 0.0


# Paths a run writes or that only report on runs; changes there do not make
# the harness dirty. Everything else (code, compose files, TUNING.md,
# profiles, datasets manifest) does (CHARTER §1).
NOT_HARNESS = ("results", "review")


def harness_commit() -> str:
    c = _sh("git", "-C", ROOT, "rev-parse", "--verify", "-q", "HEAD")
    return c if len(c) == 40 else "uncommitted"  # a repository without commits prints "HEAD"


def method_version() -> str | None:
    """The method version this tree implements (the "Version:" line of METHOD.md)."""
    try:
        with open(os.path.join(ROOT, "METHOD.md"), encoding="utf-8") as fh:
            m = re.search(r"\*\*Version: (method-v[0-9][0-9.]*)\*\*", fh.read())
    except OSError:
        return None
    return m.group(1) if m else None


def method_tag() -> str | None:
    """The method tag on the harness commit, if the run is from one (git tag method-v*)."""
    return _sh("git", "-C", ROOT, "describe", "--tags", "--exact-match", "--match", "method-v*", "HEAD") or None


def dirty_paths() -> list[str]:
    """Uncommitted or untracked harness files (git status, minus NOT_HARNESS)."""
    out = _sh("git", "-C", ROOT, "status", "--porcelain", "--", ".", *(f":(exclude){p}" for p in NOT_HARNESS))
    return [l.split(maxsplit=1)[1] for l in out.splitlines() if l.strip()]


def capture(systems: list[System], scale: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
    clients = {}
    for p in CLIENT_PACKAGES:
        try:
            clients[p] = metadata.version(p)
        except metadata.PackageNotFoundError:
            pass
    return {
        "scale": scale,
        "harness_commit": harness_commit(),
        "harness_dirty": bool(dirty_paths()),
        "method_version": method_version(),
        "method_tag": method_tag(),
        "host": {
            "kernel": platform.release(),
            "os": _sh("sh", "-c", ". /etc/os-release && echo $PRETTY_NAME"),
            "cpu": _cpu_model(),
            "cpus": os.cpu_count(),
            "mem_gb": _mem_total_gb(),
            "disk": _sh("sh", "-c", "lsblk -dno NAME,MODEL,ROTA,SIZE | head -5"),
            "docker": _sh("docker", "version", "--format", "{{.Server.Version}}"),
        },
        "disk_at_start": disk_at_start(),
        "limits": {**{k: os.environ.get(k) for k in ("DB_CPUSET", "DB_CPUS", "DB_MEM", "LOADGEN_CPUSET")}, **_timeouts(scale)},
        "profile": os.environ.get("RBENCH_HOST_PROFILE"),
        # A release gate (RBENCH_RELEASE_CHECK=1) compares builds; it is never published.
        "release_check": os.environ.get("RBENCH_RELEASE_CHECK") == "1",
        "overrides": {k: v for k, v in sorted(os.environ.items()) if k.startswith(_OVERRIDE_PREFIXES)},
        "python": platform.python_version(),
        "clients": clients,
        "systems": {s.name: _system_entry(s) for s in systems},
        **(extra or {}),
    }


def disk_at_start() -> dict[str, Any]:
    """Free space on the disk that holds Docker's data (the databases' volumes)
    when this env file is written: a system's own free-space threshold depends
    on it (for example RushDB's 10% default)."""
    root = _sh("docker", "info", "--format", "{{.DockerRootDir}}") or "/"
    path = root if os.path.isdir(root) else "/"
    u = shutil.disk_usage(path)
    return {"path": path, "free_gb": round(u.free / 1e9, 1), "total_gb": round(u.total / 1e9, 1), "free_percent": round(100 * u.free / u.total, 1)}


def _timeouts(scale: str) -> dict[str, Any]:
    from ..adapters.base import INFRA_LIMITS
    from ..disciplines.common import REQUEST_TIMEOUT_S, SCALES

    return {"request_timeout_s": REQUEST_TIMEOUT_S, "settle_s": (SCALES.get(scale) or {}).get("settle_s"), "infrastructure": dict(INFRA_LIMITS)}


def _system_entry(s: System) -> dict[str, Any]:
    common = {"deployment": s.deployment, "label": s.label, "licence": s.licence, "durability": s.durability, "vendor_reviewed": s.vendor_reviewed,
              "categories": s.categories, "primary_category": s.primary_category, "workload": s.workload}
    if s.embedded:
        return {"images": {}, "package": package_pin(s), "engine": _engine(s), **common}
    images = image_digests(s)
    binary = {"binary": binary_pin(s)} if s.binary else {}
    if s.prerelease:
        pre = {"prerelease": {**s.prerelease, "binary_reported": _binary_version(s)}}
    else:
        pre = {"binary_reported": _binary_version(s)} if s.binary_reports else {}
    return {"images": images, "on_registry": {img: on_registry(d) for img, d in images.items()}, **binary, **pre, **_release_age(s), **common}


def _release_age(s: System, today: datetime.date | None = None) -> dict[str, str]:
    """A pin published under two weeks before the run (METHOD: version
    selection): the run is recorded as not publishable until it is two weeks old."""
    if not s.published:
        return {}
    until = datetime.date.fromisoformat(s.published) + datetime.timedelta(days=14)
    return {"published": s.published, **({"not_publishable_until": until.isoformat()} if (today or datetime.date.today()) < until else {})}


def _binary_version(s: System) -> str:
    """The running binary's own version report, kept apart from the label. It
    must be the one its system.toml expects (a published image reports its tag;
    an RC reports the previous version until the bump at release); anything
    else is another image, and the run stops rather than record it."""
    a = s.make_adapter()
    try:
        a.connect()
        got = a.server_version()
    finally:
        a.close()
    want = s.prerelease.get("binary_reports") or s.binary_reports
    if got != want:
        what = "release candidate" if s.prerelease else "release"
        raise RuntimeError(f"{s.name}: the running binary reports {got!r}, the pin expects {want!r}: not the pinned {what}")
    return got


def _engine(s: System) -> str:
    """An embedded engine's own version report (library and extension hashes)."""
    a = s.make_adapter()
    try:
        a.connect()
        return a.server_version()
    except Exception as e:  # noqa: BLE001 - recorded, never fatal
        return f"unknown ({type(e).__name__}: {e})"
    finally:
        a.close()


_OVERRIDE_PREFIXES = ("RUSHDB_", "PG_", "NEO4J_", "MEMGRAPH_", "WEAVIATE_", "MILVUS_", "MONGOD_", "MONGOT_", "SURREAL_", "HELIX_", "LADYBUG_", "ES_", "CLICKHOUSE_", "REDIS_", "VALKEY_", "DUCKDB_", "LANCEDB_", "RBENCH_PROFILE", "RBENCH_VECTOR_WIRE", "RBENCH_COLD", "RBENCH_FRESH_STACK", "RBENCH_REQUEST_TIMEOUT_S")


def write(path: str, env: dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(env, fh, indent=2)
