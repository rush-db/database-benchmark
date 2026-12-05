"""`rbench verify <results dir>`: check a published results directory without
Docker (METHOD.md §6).

- summary.json is recomputed from the raw JSONL, ops.json (operational demand)
  and env-<system>.json files and must equal the stored one (results, ops and
  provenance); every ops.json row needs its system's env file;
- every system's recorded pins must equal the pins in this tree: image
  digests (digests.lock), embedded package versions and vendor-binary SHA-256
  (system.toml);
- every env file must name the same harness commit and method version, and
  that commit must exist in this repository.

Returns the list of problems; an empty list means the directory verifies.
"""

from __future__ import annotations

import json
import os
import subprocess
from typing import Any

from .results import load, load_ops, provenance, summarize
from .systems import ROOT, load_system


def _locked(name: str) -> dict[str, str]:
    """image tag -> repo@sha256 from systems/<name>/digests.lock."""
    path = os.path.join(ROOT, "systems", name, "digests.lock")
    out: dict[str, str] = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) == 2:
                    out[parts[0]] = parts[1]
    return out


def _normalise(o: Any) -> Any:
    return json.loads(json.dumps(o, sort_keys=True, default=lambda x: sorted(x) if isinstance(x, set) else str(x)))


def check_summary(results_dir: str) -> list[str]:
    path = os.path.join(results_dir, "summary.json")
    if not os.path.exists(path):
        return ["no summary.json"]
    with open(path, encoding="utf-8") as fh:
        stored = json.load(fh)
    lines: list[dict[str, Any]] = []
    for name in sorted(os.listdir(results_dir)):
        if name.endswith(".jsonl"):
            lines += load(os.path.join(results_dir, name))
    problems = []
    if _normalise(summarize(lines)) != _normalise(stored.get("results")):
        problems.append("summary.json results differ from the ones recomputed from the JSONL")
    notices = {l["area"]: l["notice"] for l in lines if l.get("notice")}
    if notices != (stored.get("notices") or {}):
        problems.append("summary.json notices differ from the ones the JSONL rows carry")
    ops = load_ops(results_dir)
    if _normalise(ops) != _normalise(stored.get("ops")):
        problems.append("summary.json ops differ from ops.json")
    for row in ops or []:
        if not os.path.exists(os.path.join(results_dir, f"env-{row.get('system')}.json")):
            problems.append(f"ops.json row for {row.get('system')} has no env-{row.get('system')}.json")
    if _normalise(provenance(results_dir)) != _normalise(stored.get("provenance")):
        problems.append("summary.json provenance differs from the one recomputed from the env files")
    return problems


def check_pins(results_dir: str) -> list[str]:
    problems = []
    commits, methods = set(), set()
    envs = [n for n in sorted(os.listdir(results_dir)) if n.startswith("env-") and n.endswith(".json")]
    if not envs:
        return ["no env-<system>.json"]
    for name in envs:
        system = name[4:-5]
        with open(os.path.join(results_dir, name), encoding="utf-8") as fh:
            e = json.load(fh)
        commits.add(e.get("harness_commit"))
        methods.add(e.get("method_version"))
        own = (e.get("systems") or {}).get(system) or {}
        try:
            s = load_system(system)
        except Exception as exc:  # noqa: BLE001
            problems.append(f"{system}: not a system of this tree ({exc})")
            continue
        if s.embedded:
            pinned = (own.get("package") or {}).get("pinned")
            if pinned != s.package:
                problems.append(f"{system}: ran package {pinned}, this tree pins {s.package}")
            continue
        if s.prerelease:
            # The label is the pinned RC's, never the version its binary reports.
            label, pre = own.get("label") or "", own.get("prerelease") or {}
            if label != s.label or s.prerelease["binary_reports"] in label.replace(s.prerelease["version"], ""):
                problems.append(f"{system}: label {label!r} is not the release candidate's {s.label!r}")
            if pre.get("version") != s.prerelease["version"] or pre.get("binary_reported") != s.prerelease["binary_reports"]:
                problems.append(f"{system}: env.json prerelease {pre} differs from the pin {s.prerelease}")
        elif s.binary_reports:
            if own.get("label") != s.label:
                problems.append(f"{system}: label {own.get('label')!r} is not this tree's {s.label!r}")
            if own.get("binary_reported") != s.binary_reports:
                problems.append(f"{system}: the binary reported {own.get('binary_reported')!r}, the pin expects {s.binary_reports!r}")
        locked = _locked(system)
        for img in s.images:
            ran = (own.get("images") or {}).get(img)
            if img not in locked:
                problems.append(f"{system}: {img} has no digest in digests.lock")
            elif ran != locked[img]:
                problems.append(f"{system}: {img} ran as {ran}, digests.lock has {locked[img]}")
        if s.binary:
            ran = (own.get("binary") or {}).get("sha256")
            if ran != s.binary["sha256"]:
                problems.append(f"{system}: binary sha256 {ran} differs from the pin {s.binary['sha256']}")
    if len(commits) != 1 or None in commits:
        problems.append(f"env files name {len(commits)} harness commits: {sorted(map(str, commits))}")
    else:
        c = commits.pop()
        r = subprocess.run(["git", "-C", ROOT, "cat-file", "-e", f"{c}^{{commit}}"], capture_output=True)
        if r.returncode != 0:
            problems.append(f"harness commit {c} is not in this repository")
    if len(methods) != 1 or None in methods:
        problems.append(f"env files name {len(methods)} method versions: {sorted(map(str, methods))}")
    return problems


def verify(results_dir: str) -> list[str]:
    return check_summary(results_dir) + check_pins(results_dir)
