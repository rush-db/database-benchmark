"""JSONL result records and the summary the website reads.

One line per measurement. Every line carries the run id, system, area,
series (a labelled configuration, e.g. "hnsw ef=64" or "exact"), repetition
and either a metric dict or an error / not-supported marker. Raw per-request
latencies are kept, so any percentile can be recomputed later.
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Optional

from ..metrics import median_min_max


class Recorder:
    def __init__(self, path: str, run_id: str, system: str, area: str, rep: int, scale: str):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.path = path
        self._fh = open(path, "a", encoding="utf-8")
        self.base = {"run": run_id, "system": system, "area": area, "rep": rep, "scale": scale}
        self.failures: list[str] = []
        self.last_series: Optional[str] = None
        self._lock = threading.Lock()  # the area watchdog writes from its own thread
        self.frozen = False  # set when the area timed out: later writes of the cut-off area are dropped

    def write(self, series: str, kind: str, *, force: bool = False, **fields: Any) -> None:
        if self.frozen and not force:
            return
        if series != "*":
            self.last_series = series
        line = {**self.base, "series": series, "kind": kind, "ts": time.time(), **fields}
        with self._lock:
            if self._fh.closed:
                return
            self._fh.write(json.dumps(line, default=_default) + "\n")
            self._fh.flush()

    def measure(self, series: str, metrics: dict[str, Any], support: str = "built-in", **extra: Any) -> None:
        self.write(series, "measure", support=support, metrics=metrics, **extra)

    def not_supported(self, series: str, reason: str) -> None:
        self.write(series, "not_supported", support="not supported", reason=reason)

    def check(self, series: str, ok: bool, detail: str = "") -> None:
        """An outcome check. A failed check marks every number of the series as wrong."""
        self.write(series, "check", ok=ok, detail=detail)
        if not ok:
            self.failures.append(f"{self.base['system']}/{self.base['area']}/{series}: {detail}")

    def error(self, series: str, exc: BaseException) -> None:
        self.write(series, "error", error=f"{type(exc).__name__}: {exc}")
        self.failures.append(f"{self.base['system']}/{self.base['area']}/{series}: {type(exc).__name__}: {exc}")

    def close(self) -> None:
        self._fh.close()


def _default(o: Any) -> Any:
    if isinstance(o, set):
        return sorted(o)
    if hasattr(o, "tolist"):
        return o.tolist()
    if hasattr(o, "value"):
        return o.value
    raise TypeError(type(o).__name__)


def load(path: str) -> list[dict[str, Any]]:
    with open(path, encoding="utf-8") as fh:
        return [json.loads(l) for l in fh if l.strip()]


def summarize(lines: list[dict[str, Any]]) -> dict[str, Any]:
    """Collapse repetitions: median, min and max of every numeric metric per
    (system, area, series). A series with a failed outcome check is flagged
    ``wrong`` so the page can show it as such (CHARTER §6)."""
    groups: dict[tuple[str, str, str], dict[str, Any]] = {}
    for l in lines:
        key = (l["system"], l["area"], l["series"])
        g = groups.setdefault(key, {"support": None, "metrics": {}, "checks": [], "errors": [], "reason": None})
        if l["kind"] == "measure":
            g["support"] = l.get("support")
            for m, v in (l.get("metrics") or {}).items():
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    g["metrics"].setdefault(m, []).append(v)
        elif l["kind"] == "not_supported":
            g["support"] = "not supported"
            g["reason"] = l.get("reason")
        elif l["kind"] == "out_of_scope":
            # Shown blank on the page, not as "not supported" (CHARTER §11).
            g["support"] = "out of scope"
            g["reason"] = l.get("reason")
        elif l["kind"] == "not_run":
            # Stopped by the run's budget cap (METHOD §8a) or after an area of the
            # system timed out: no place, never slow.
            g["support"] = f"not run ({l.get('cause', 'budget')})"
            g["reason"] = l.get("reason")
        elif l["kind"] == "timed_out":
            # Past its area limit: no place, never fast or missing.
            g["support"] = "timed out"
            g["reason"] = f"past the {l.get('limit_s', 0):.0f} s area limit; last series recorded: {l.get('last_series')}; {l.get('evidence', '')}"
        elif l["kind"] == "check":
            g["checks"].append(bool(l.get("ok")))
        elif l["kind"] == "error":
            g["errors"].append(l.get("error"))
    out: dict[str, Any] = {}
    for (system, area, series), g in sorted(groups.items()):
        out.setdefault(system, {}).setdefault(area, {})[series] = {
            "support": g["support"],
            "reason": g["reason"],
            "wrong": (not all(g["checks"])) if g["checks"] else False,
            "errors": g["errors"],
            "metrics": {m: median_min_max(vs) for m, vs in g["metrics"].items()},
            "reps": max((len(vs) for vs in g["metrics"].values()), default=0),
        }
    return out


def host_statement(env: dict[str, Any]) -> str:
    """One line stating scale and host, shown next to every published number
    (CHARTER §2): CPU, the cores and memory each database got, the host's total
    cores and memory, and the disk."""
    h, lim = env.get("host") or {}, env.get("limits") or {}
    disks = [" ".join(d.split()[1:-2]) or d.split()[0] for d in (h.get("disk") or "").splitlines() if d.split() and not d.startswith("zram")]
    scale = env.get("scale")
    return (f"{scale} scale{' (full scale is a future series)' if scale == 'dev' else ''}, host profile {env.get('profile')}: "
            f"{h.get('cpu')}; each database {lim.get('DB_CPUS')} threads (cpuset {lim.get('DB_CPUSET')}) and {lim.get('DB_MEM')}; "
            f"host {h.get('cpus')} threads, {h.get('mem_gb')} GB; disk {', '.join(disks) or 'unrecorded'}")


def provenance(results_dir: str) -> dict[str, Any]:
    """Where each system's rows come from, and whether the run may be published
    (CHARTER §1, §2, §9): dev or full scale with the host stated, one scale and
    host profile for every system, a committed harness, one harness commit and
    pinned image digests. The page refuses a summary with ``publishable: false``
    and shows ``host`` above every table."""
    systems: dict[str, Any] = {}
    envs: dict[str, Any] = {}
    for name in sorted(os.listdir(results_dir)):
        if name.startswith("env-") and name.endswith(".json"):
            with open(os.path.join(results_dir, name), encoding="utf-8") as fh:
                e = json.load(fh)
            envs[name[4:-5]] = e
            entry = {k: e.get(k) for k in ("scale", "harness_commit", "harness_dirty", "profile", "release_check", "method_version", "method_tag")}
            entry["request_timeout_s"] = (e.get("limits") or {}).get("request_timeout_s")
            entry["settle_s"] = (e.get("limits") or {}).get("settle_s")
            entry["host"] = host_statement(e)
            own = (e.get("systems") or {}).get(name[4:-5]) or {}
            entry["images"] = own.get("images") or {}
            entry["on_registry"] = own.get("on_registry") or {}
            entry["deployment"] = own.get("deployment") or "server"
            entry["label"] = own.get("label") or name[4:-5]
            entry["package"] = own.get("package")
            entry["binary"] = own.get("binary")
            entry["prerelease"] = own.get("prerelease")
            entry["not_publishable_until"] = own.get("not_publishable_until")
            entry["vendor_reviewed"] = "yes" if own.get("vendor_reviewed") else "no"
            # What the system is (the report's filters, never a ranking): as
            # recorded at the run, else this tree's system.toml for runs
            # recorded before the classification existed.
            for key in ("categories", "primary_category", "workload"):
                entry[key] = own[key] if key in own else _classification(name[4:-5], key)
            systems[name[4:-5]] = entry
    reasons = []
    if not systems:
        reasons.append("no env-<system>.json")
    if any(s["release_check"] for s in systems.values()):
        reasons.append("release check (RBENCH_RELEASE_CHECK), never published")
    if any(s["scale"] not in ("dev", "full") for s in systems.values()):
        reasons.append("smoke scale (or unrecorded scale)")
    if len({s["scale"] for s in systems.values()}) > 1:
        reasons.append("systems ran at different scales")
    if any(not s["profile"] or not (e.get("host") or {}).get("cpu") or not (e.get("limits") or {}).get("DB_MEM")
           for s, e in zip(systems.values(), envs.values())):
        reasons.append("host profile not recorded")
    if len({s["host"] for s in systems.values()}) > 1:
        reasons.append("systems ran on different hosts or host profiles")
    if any(s["harness_dirty"] or s["harness_commit"] in (None, "HEAD", "uncommitted") for s in systems.values()):
        reasons.append("uncommitted or unrecorded harness")
    if len({s["harness_commit"] for s in systems.values()}) > 1:
        reasons.append("systems ran on different harness commits")
    if any(not s["method_version"] for s in systems.values()):
        reasons.append("method version not recorded")
    elif len({s["method_version"] for s in systems.values()}) > 1:
        reasons.append("systems ran under different method versions")
    if len({s["request_timeout_s"] for s in systems.values()}) > 1:
        reasons.append("systems ran with different request timeouts")
    if len({s["settle_s"] for s in systems.values()}) > 1:
        reasons.append("systems ran with different settle limits")
    servers = [s for s in systems.values() if s["deployment"] != "embedded"]
    embedded = [s for s in systems.values() if s["deployment"] == "embedded"]
    # An embedded system is pinned by its package: the installed version is
    # the pinned one and PyPI serves it.
    if any(not (p := s["package"] or {}).get("on_pypi") or p.get("pinned", "").partition("==")[2] != p.get("installed") for s in embedded):
        reasons.append("embedded package not pinned, not installed at the pinned version, or not on PyPI")
    if any(not s["images"] or any("@sha256:" not in d for d in s["images"].values()) for s in servers):
        reasons.append("image not pinned by a registry digest")
    # A local build has a repo@sha256 RepoDigest too (containerd image store);
    # only a digest the registry resolved, recorded at run time, counts.
    elif any(not s["on_registry"].get(img) for s in servers for img in s["images"]):
        reasons.append("image digest not found on its registry (local build or unchecked)")
    # A vendor binary in a public base image is pinned by its SHA-256.
    if any(s["binary"] is not None and not s["binary"].get("matches") for s in servers):
        reasons.append("vendor binary missing or its sha256 differs from the pin")
    if any(s["prerelease"] for s in systems.values()):
        reasons.append("release candidate (unreleased local build): an RC evaluation, replaced by a re-run on the published release")
    for name, s in systems.items():
        if s["not_publishable_until"]:
            reasons.append(f"{s['label']} ({', '.join(s['images']) or s['package']}) under two weeks old at the run (METHOD: version selection): not publishable until {s['not_publishable_until']}")
    hosts = {s["host"] for s in systems.values()}
    return {"systems": systems, "host": hosts.pop() if len(hosts) == 1 else None,
            "publishable": not reasons, "not_publishable_because": reasons}


def _classification(name: str, key: str) -> list[str] | str:
    from .systems import load_system

    try:
        v = getattr(load_system(name), key)
    except (OSError, ValueError):
        return "" if key == "primary_category" else []
    return v if isinstance(v, str) else list(v)


def load_ops(results_dir: str) -> Optional[list[dict[str, Any]]]:
    """Operational-demand rows (`rbench ops`), or None when the run has none."""
    path = os.path.join(results_dir, "ops.json")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def write_summary(results_dir: str, run_id: Optional[str] = None) -> str:
    lines: list[dict[str, Any]] = []
    for name in sorted(os.listdir(results_dir)):
        if name.endswith(".jsonl"):
            lines += load(os.path.join(results_dir, name))
    summary = {"run": run_id or os.path.basename(results_dir.rstrip("/")), "results": summarize(lines)}
    env_path = os.path.join(results_dir, "env.json")
    if os.path.exists(env_path):
        with open(env_path, encoding="utf-8") as fh:
            summary["env"] = json.load(fh)
    ops = load_ops(results_dir)
    if ops is not None:
        summary["ops"] = ops
    # Notices a dataset requires next to every result of an area (LDBC data).
    notices = {(l["area"]): l["notice"] for l in lines if l.get("notice")}
    if notices:
        summary["notices"] = notices
    summary["provenance"] = provenance(results_dir)
    path = os.path.join(results_dir, "summary.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, default=_default)
    return path
