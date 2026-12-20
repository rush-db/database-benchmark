"""Places per system and area across the headline metrics of a run.

Usage: .venv/bin/python scripts/rank-places.py RESULTS_DIR [extra.jsonl=label ...]

One headline metric per comparable task (listed in metrics() below); each
system is placed among the systems that measured that task. A system's place
is 1 + the number of systems clearly better than it: better medians AND
min-max ranges over the repetitions that do not overlap AND, once an area's
noise floor is measured (NOISE_FLOOR), a gap of at least that fraction.
Systems that are not clearly apart share the better place (METHOD.md §5).
"Not supported", errors (a request timeout included) and failed outcome
checks get no place. Places are averaged per area only. There is no overall average:
areas have different numbers of competitors, a system that does not serve a
task gets no place in it, and write places are taken within a durability
class (CHARTER §4), so an average across areas or classes would compare
unlike things. A place says nothing about the size of a gap: read it with
the tables from mid-compare.py.

Rules (CHARTER §6, §7):
* Vector search: full-precision and quantized series are placed separately
  (the series' `quantization` field); a system is placed on its fastest
  series that reaches recall@10 0.95 in each.
* Filtered search: the fastest correct route per filter, over every sweep
  point that reaches recall@10 0.95, and the exact route. Extra series that
  depend on knowing the data (SurrealDB's `WITH INDEX` hint, EXTRA_SERIES)
  are shown in the tables but not placed.
* Text: nDCG@10 on the default analyzer and on the best analyzer the system
  offers (e.g. English stemming), both shown.
* Write: places within the system's durability class only, one table per class.

Every label must name a systems/<name> directory (an optional "@suffix" is
allowed, e.g. rushdb@3.0.6), so its durability class is known.
"""
from __future__ import annotations

import importlib.util
import os
import sys
import tomllib
from statistics import mean

spec = importlib.util.spec_from_file_location("mc", os.path.join(os.path.dirname(__file__), "mid-compare.py"))
mc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mc)

LOW, HIGH = -1, 1
SYSTEMS = os.path.join(os.path.dirname(__file__), "..", "systems")
# The schema area is placed per series, never blended (METHOD.md §6).
SCHEMA_SERIES = ["schema: drift", "schema: enforcement", "schema: clean describe", "schema: describe at scale", "schema: changes", "schema: index build"]
AREAS = ["vector", "filtering", "text", "hybrid", *SCHEMA_SERIES, "aggregations", "traversals"]


def system_toml(label: str) -> dict:
    path = os.path.join(SYSTEMS, label.split("@")[0], "system.toml")
    if not os.path.exists(path):
        sys.exit(f"label {label!r} names no systems/ directory, so its durability class is unknown; use label=<system>[@suffix]")
    with open(path, "rb") as fh:
        return tomllib.load(fh)


def durability(label: str) -> str:
    return system_toml(label)["durability"]


def embedded(label: str) -> bool:
    """In-process systems (no network hop) form their own class (CHARTER §2)."""
    return system_toml(label).get("deployment") == "embedded"


def shown(label: str) -> str:
    return f"{label} (embedded: no network hop)" if embedded(label) else label


def ok(g) -> bool:
    return bool(g) and not g["errors"] and not g["wrong"] and g["support"] not in ("not supported", "out of scope", "timed out") and not str(g["support"]).startswith("not run")


def quantized(g) -> bool:
    return g.get("quantization", "none") != "none"


# Shown next to every area's latencies, never placed (CHARTER §12).
FLOOR_SERIES = "client round-trip floor (no-op)"
# Labelled extra series, reported but never placed.
EXTRA_SERIES = ("WITH INDEX hint",)


# Relative noise floor per area, from back-to-back runs of the same system
# (the noise-floor series); empty until measured, then ranges alone decide.
NOISE_FLOOR: dict[str, float] = {}


def rng(g, m: str) -> tuple[float, float, float] | None:
    """(median, min, max) of a metric over the repetitions."""
    vs = (g or {}).get("metrics", {}).get(m) or []
    return (mc.med(g, m), min(vs), max(vs)) if vs else None


def best_ann(a: dict, prefix: str = "", suffix: str = "", quant: bool | None = None) -> float | None:
    g = best_ann_group(a, prefix, suffix, quant)
    return mc.med(g, "p50_ms") if g else None


def best_ann_group(a: dict, prefix: str = "", suffix: str = "", quant: bool | None = None) -> dict | None:
    cands = [g for s, g in a.items() if s.startswith(prefix) and s.endswith(suffix) and "load" not in s and "filter only" not in s
             and "| exact" not in s and "cold start" not in s and not any(x in s for x in EXTRA_SERIES) and not s.lower().startswith(("exact", "flat")) and ok(g)
             and (quant is None or quantized(g) == quant) and (mc.med(g, "recall_at_10") or 0) >= mc.RECALL_TARGET]
    return min(cands, key=lambda g: mc.med(g, "p50_ms"), default=None)


def metrics(areas: dict) -> dict[str, dict[str, tuple[float, float, float, int]]]:
    """area -> task -> (median, min, max, direction)"""
    out: dict[str, dict[str, tuple[float, float, float, int]]] = {}

    def put(area, task, g, m, d):
        if ok(g) and (r := rng(g, m)) is not None:
            out.setdefault(area, {})[task] = (*r, d)

    a = areas.get("vector") or {}
    exact = next((g for s, g in a.items() if s.lower().startswith(("exact", "flat")) and "load" not in s), None)
    put("vector", "exact p50", exact, "p50_ms", LOW)
    put("vector", "ANN p50 @recall>=0.95, full precision", best_ann_group(a, quant=False), "p50_ms", LOW)
    put("vector", "ANN p50 @recall>=0.95, quantized", best_ann_group(a, quant=True), "p50_ms", LOW)
    a = areas.get("filtering") or {}
    for f in mc.FILTERS:
        v = best_ann_group(a, f, "(indexed)")
        ex = next((g for s, g in a.items() if s.startswith(f) and "| exact (indexed)" in s), None)
        cand = [g for g in (v, ex if ok(ex) else None) if g is not None and mc.med(g, "p50_ms") is not None]
        if cand:  # the faster correct route the system offers for this filtered top-10
            put("filtering", f"{f} top-10 p50", min(cand, key=lambda g: mc.med(g, "p50_ms")), "p50_ms", LOW)
        put("filtering", f"{f} filter only p50", next((g for s, g in a.items() if s.startswith(f) and "filter only (indexed)" in s), None), "p50_ms", LOW)
    a = areas.get("text") or {}
    put("text", "nDCG@10, default analyzer", a.get("default analyzer"), "ndcg_at_10", HIGH)
    analyzers = [g for s, g in a.items() if s.endswith(" analyzer") and ok(g) and mc.med(g, "ndcg_at_10") is not None]
    if analyzers:
        put("text", "nDCG@10, best analyzer", max(analyzers, key=lambda g: mc.med(g, "ndcg_at_10")), "ndcg_at_10", HIGH)
    put("text", "p50, default analyzer", a.get("default analyzer"), "p50_ms", LOW)
    a = areas.get("hybrid") or {}
    fused = [g for s, g in a.items() if s.startswith(("rrf", "dbsf")) and ok(g)]
    if fused:
        bg = max(fused, key=lambda g: mc.med(g, "ndcg_at_10") or 0)
        put("hybrid", "fused nDCG@10", bg, "ndcg_at_10", HIGH)
        put("hybrid", "fused p50", bg, "p50_ms", LOW)
    a = areas.get("schema") or {}
    put("schema: drift", "describe p50", a.get("describe"), "p50_ms", LOW)
    put("schema: drift", "type accuracy", a.get("describe"), "type_accuracy", HIGH)
    for rule in ("type", "required", "unique"):
        g = a.get(f"enforce {rule}")
        put("schema: enforcement", f"{rule}: valid rows/s", g, "valid_rows_per_s", HIGH)
        put("schema: enforcement", f"{rule}: rejection p50", g, "rejection_p50_ms", LOW)
    put("schema: clean describe", "fact F1", a.get("describe clean schema"), "fact_f1", HIGH)
    put("schema: clean describe", "describe p50", a.get("describe clean schema"), "p50_ms", LOW)
    put("schema: describe at scale", "field recall", a.get("describe 500 fields"), "field_recall", HIGH)
    put("schema: describe at scale", "type accuracy", a.get("describe 500 fields"), "type_accuracy", HIGH)
    put("schema: describe at scale", "describe p50", a.get("describe 500 fields"), "p50_ms", LOW)
    for op in ("change type", "rename field", "add required field"):
        put("schema: changes", f"{op}: time", a.get(op), "change_s", LOW)
        put("schema: changes", f"{op}: availability", a.get(op), "availability", HIGH)
    put("schema: index build", "time until usable", a.get("index build"), "time_until_usable_s", LOW)
    put("schema: index build", "availability", a.get("index build"), "availability", HIGH)
    a = areas.get("write") or {}
    put("write", "nested JSON docs/s", mc.best_route(a, "nested JSON", "docs_per_s"), "docs_per_s", HIGH)
    put("write", "CSV rows/s", mc.best_route(a, "CSV bulk", "rows_per_s"), "rows_per_s", HIGH)
    put("write", "single commits/s", a.get("single-record commits"), "commits_per_s", HIGH)
    put("write", "writers rows/s", next((g for s, g in a.items() if s.startswith("schema-first rows")), None), "rows_per_s", HIGH)
    for area in ("aggregations", "traversals"):
        for s, g in (areas.get(area) or {}).items():
            if s not in ("*", "load", FLOOR_SERIES):
                put(area, s, g, "p50_ms", LOW)
    return out


def clearly_better(j: tuple, i: tuple, noise: float = 0.0) -> bool:
    """j beats i: a better median, min-max ranges that do not overlap, and a
    gap of at least `noise` (a fraction of i's median)."""
    mj, lj, hj, d = j
    mi, li, hi_, _ = i
    if d == LOW:
        return hj < li and mi - mj >= noise * abs(mi)
    return lj > hi_ and mj - mi >= noise * abs(mi)


def places(per: dict[str, dict], labels: list[str]) -> dict[str, dict[str, tuple[float, int]]]:
    """label -> area -> (mean place, number of tasks placed), among `labels` only."""
    tasks = {(a, t) for l in labels for a, ts in per[l].items() for t in ts}
    got: dict[str, dict[str, list[int]]] = {}
    for area, task in tasks:
        vals = {l: per[l][area][task] for l in labels if task in per[l].get(area, {})}
        noise = NOISE_FLOOR.get(area, 0.0)
        for l, v in vals.items():
            place = 1 + sum(1 for w in vals.values() if clearly_better(w, v, noise))
            got.setdefault(l, {}).setdefault(area, []).append(place)
    return {l: {a: (mean(ps), len(ps)) for a, ps in areas.items()} for l, areas in got.items()}


def main() -> None:
    args = [x for x in sys.argv[1:] if not x.startswith("--")]
    d = args[0]
    paths = {f[:-6]: os.path.join(d, f) for f in sorted(os.listdir(d)) if f.endswith(".jsonl") and f.count(".") == 1}
    for extra in args[1:]:
        path, label = extra.split("=", 1)
        paths[label] = path
    data = mc.collect(paths)
    per = {label: metrics(areas) for label, areas in data.items()}
    cls = {l: durability(l) for l in per}
    # Client-server and embedded systems are placed separately, never together.
    groups = [("client-server", sorted(l for l in per if not embedded(l))), ("embedded: no network hop", sorted(l for l in per if embedded(l)))]
    for gi, (group, labels) in enumerate(g for g in groups if g[1]):
        res = places(per, labels)
        counts = {a: sum(1 for r in res.values() if a in r) for a in AREAS}
        print(("\n" if gi else "") + f"## {group}\n")
        print("Read areas: mean place over the area's tasks (systems placed in the area). No overall average.\n")
        print("| system | class | " + " | ".join(f"{a} (of {counts[a]})" for a in AREAS) + " |")
        print("|" + "---|" * (len(AREAS) + 2))
        for l in labels:
            r = res.get(l, {})
            print(f"| {shown(l)} | {cls[l]} | " + " | ".join(f"{r[a][0]:.1f}" if a in r else "–" for a in AREAS) + " |")

        for c in sorted({cls[l] for l in labels}):
            members = [l for l in labels if cls[l] == c and "write" in per[l]]
            if not members:
                continue
            w = places({l: {"write": per[l]["write"]} for l in members}, members)
            print(f"\nWrite, durability class {c} ({len(members)} systems, {group}): mean place over the write tasks, within the class only.\n")
            print("| system | write place | tasks |")
            print("|---|---|---|")
            for l in sorted(members, key=lambda l: w[l]["write"][0]):
                print(f"| {shown(l)} | {w[l]['write'][0]:.1f} | {w[l]['write'][1]} |")


if __name__ == "__main__":
    main()
