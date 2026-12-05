"""Combine results directories that ran one system (or a few) each on identical
hosts into one run (`rbench merge OUT SRC...`). The parallel-VM option of the
method-v1.1 draft (METHOD.md, CHANGELOG.md): the merged run is only as good as
the claim that the hosts were the same, so the merge refuses sources that
differ in scale, host profile, host, harness commit, method version or limits,
and a system that appears in more than one source. The summary of the merged
directory then goes through the usual provenance checks."""

from __future__ import annotations

import json
import os
import shutil
from typing import Any

from .results import host_statement, write_summary

# What every source must share (env-<system>.json).
SAME = ("scale", "profile", "harness_commit", "method_version", "method_tag")


def _envs(src: str) -> dict[str, dict[str, Any]]:
    out = {}
    for name in sorted(os.listdir(src)):
        if name.startswith("env-") and name.endswith(".json"):
            with open(os.path.join(src, name), encoding="utf-8") as fh:
                out[name[4:-5]] = json.load(fh)
    return out


def _key(env: dict[str, Any]) -> dict[str, Any]:
    k = {f: env.get(f) for f in SAME}
    k["limits"] = env.get("limits")
    k["host"] = host_statement(env)
    k["harness_dirty"] = env.get("harness_dirty")
    return k


def check(sources: list[str]) -> list[str]:
    """Reasons the sources cannot be merged (empty: they can)."""
    problems: list[str] = []
    seen: dict[str, str] = {}
    first: tuple[str, dict[str, Any]] | None = None
    for src in sources:
        envs = _envs(src)
        if not envs:
            problems.append(f"{src}: no env-<system>.json")
        for system, env in envs.items():
            if system in seen:
                problems.append(f"{system} is in both {seen[system]} and {src}")
            seen[system] = src
            k = _key(env)
            if k["harness_dirty"]:
                problems.append(f"{src}: {system} ran on an uncommitted harness")
            if first is None:
                first = (f"{src} ({system})", k)
                continue
            for field, want in first[1].items():
                if k[field] != want:
                    problems.append(f"{src} ({system}): {field} {k[field]!r} differs from {first[0]}: {want!r}")
    return problems


def merge(out: str, sources: list[str]) -> str:
    """Copy every source's rows, env files and logs into `out` and write its
    summary. Host-level logs keep their source's name (host-<source>.log)."""
    problems = check(sources)
    if problems:
        raise ValueError("cannot merge:\n" + "\n".join(problems))
    if os.path.exists(out) and os.listdir(out):
        raise ValueError(f"{out} is not empty")
    os.makedirs(out, exist_ok=True)
    record = []
    for src in sources:
        tag = os.path.basename(src.rstrip("/"))
        systems = sorted(_envs(src))
        for name in sorted(os.listdir(src)):
            path = os.path.join(src, name)
            if not os.path.isfile(path) or name in ("summary.json", "merged.json", "dev-run.pid"):
                continue
            stem = name.split(".", 1)[0]
            if stem in systems or stem.removeprefix("env-") in systems:
                shutil.copy2(path, os.path.join(out, name))
            elif name.endswith(".log"):  # host.log, mem-guard.log, queue.log
                shutil.copy2(path, os.path.join(out, f"{name[:-4]}-{tag}.log"))
        record.append({"source": tag, "systems": systems})
    with open(os.path.join(out, "merged.json"), "w", encoding="utf-8") as fh:
        json.dump({"sources": record, "same": list(SAME) + ["limits", "host"]}, fh, indent=2)
    return write_summary(out)
