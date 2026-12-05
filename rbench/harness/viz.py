"""Data shaping for the charts in report.html, from summary.json alone.

- ``systems``: every system once, with a fixed colour slot and marker, so a
  system keeps its colour in every chart and under every filter;
- ``matrix``: systems x areas, each cell the state of the area's series
  (native, client-side, emulated, not supported, out of scope, wrong, error);
- ``curves``: recall@10 against QPS, one chart per vector and filtering
  scenario, one line per system: the Pareto frontier of all its series;
- ``measures``: per area, one headline metric of one series (or a derived
  QPS at a recall floor) per system, median with min and max over the
  repetitions, and each system's place within its class.

Embedded systems are a class of their own (CHARTER §2): their places are
counted among embedded systems only. A wrong or failed series has no value
and no place (CHARTER §6); not supported is never drawn as 0.
"""

from __future__ import annotations

import re
from typing import Any

from .systems import AREAS

# Seven categorical slots (the reference palette without its amber, which is
# the "emulated" state here), in an order that passes the adjacent-pair checks
# in both themes. Colour and marker shape cycle together (7 and 4 are
# coprime), so neighbouring systems differ in both and 28 systems stay
# distinct; embedded systems draw the same markers hollow.
PALETTE_SLOTS = 7
SHAPES = ["circle", "square", "triangle", "diamond"]

# The client round-trip floor is a baseline, not a feature of the system.
_BASELINE = {"client round-trip floor (no-op)"}

NATIVE = {"built-in", "extension", "preview"}
# Order of precedence when an area mixes states: the first present names the cell.
STATES = ["wrong", "error", "emulated", "client-side", "native", "not supported", "out of scope"]

# Higher is better for these; every other headline metric is a time.
HIGHER = {"recall_at_10", "ndcg_at_10", "mrr_at_10", "fact_f1", "qps", "rows_per_s", "docs_per_s", "commits_per_s", "valid_rows_per_s"}
QUALITY = ["ndcg_at_10", "mrr_at_10", "fact_f1"]
THROUGHPUT = ["qps", "rows_per_s", "docs_per_s", "commits_per_s", "valid_rows_per_s"]
TIME = ["time_until_queryable_s", "time_until_usable_s", "load_s", "load_ms", "schema_change_ms", "change_s"]
# The metric that gives a series its place: quality first (CHARTER §6), then
# throughput, then latency, then time.
PRIMARY = QUALITY + THROUGHPUT + ["p50_ms"] + TIME

RECALL_FLOOR = 0.9

_UNITS = {"qps": "queries/s", "rows_per_s": "rows/s", "docs_per_s": "docs/s", "commits_per_s": "commits/s", "valid_rows_per_s": "rows/s",
          "p50_ms": "ms", "p95_ms": "ms", "load_ms": "ms", "schema_change_ms": "ms", "time_until_queryable_s": "s",
          "time_until_usable_s": "s", "load_s": "s", "change_s": "s"}

# A sweep: trailing name=number parameters, before an optional filter-index suffix.
_SWEEP = re.compile(r"((?:\s+[A-Za-z_]+=[\d.]+)+)(\s*\((?:indexed|no payload index)\))?\s*$")
_VARIANT = re.compile(r"\s*\((indexed|no payload index)\)\s*$")


def _deployment(p: dict[str, Any]) -> str:
    return p.get("deployment") or "server"


def systems(summary: dict[str, Any]) -> list[dict[str, Any]]:
    """Fixed colour and marker per system, in name order: servers first, then
    embedded systems (hollow markers, only ever drawn in their own panels)."""
    prov = summary["provenance"]["systems"]
    names = sorted(n for n in summary.get("results") or {} if n in prov)
    out = []
    for cls in ("server", "embedded"):
        group = [n for n in names if _deployment(prov[n]) == cls]
        for i, n in enumerate(group):
            p = prov[n]
            cats = list(p.get("categories") or []) or ["unclassified"]
            out.append({
                "name": n, "label": p.get("label") or n, "deployment": cls,
                "categories": cats, "primary": p.get("primary_category") or cats[0],
                "workload": list(p.get("workload") or []) or ["unclassified"],
                "slot": i % PALETTE_SLOTS + 1, "shape": SHAPES[i % len(SHAPES)],
            })
    return out


def state(cell: dict[str, Any]) -> str | None:
    """A series' state for the support matrix; None for a bare area row."""
    if cell.get("wrong"):
        return "wrong"
    if cell.get("errors"):
        return "error"
    support = cell.get("support")
    if support in NATIVE:
        return "native"
    if support in ("emulated", "client-side", "not supported", "out of scope"):
        return support
    return None


def matrix(summary: dict[str, Any]) -> dict[str, Any]:
    rows: dict[str, Any] = {}
    for s in systems(summary):
        areas = summary["results"].get(s["name"]) or {}
        row = {}
        for area in AREAS:
            series = []
            for name, cell in (areas.get(area) or {}).items():
                if name in _BASELINE:
                    continue
                st = state(cell)
                if st is None:
                    continue
                series.append([name, st, cell.get("reason") or "; ".join(cell.get("errors") or [])])
            if not series:
                continue
            counts = {st: sum(1 for _, x, _ in series if x == st) for st in STATES}
            counts = {k: v for k, v in counts.items() if v}
            row[area] = {"state": next(st for st in STATES if st in counts), "counts": counts, "series": series}
        rows[s["name"]] = row
    return {"areas": [a for a in AREAS if any(a in r for r in rows.values())], "states": STATES, "rows": rows}


def sweep_key(series: str) -> str:
    """The series' configuration without its sweep parameter(s):
    'hnsw (index defaults) candidates=64 (indexed)' -> 'hnsw (index defaults) (indexed)'."""
    return _SWEEP.sub(lambda m: m.group(2) or "", series).strip()


def _scenario(area: str, series: str) -> tuple[str, str]:
    """(chart, configuration) of a vector or filtering series: a filtering
    series is '<filter> | <configuration> (<payload index>)', charted per
    filter and payload-index variant."""
    if area != "filtering" or " | " not in series:
        return "", series
    filt, conf = series.split(" | ", 1)
    m = _VARIANT.search(conf)
    return (f"{filt} ({m.group(1)})" if m else filt), (_VARIANT.sub("", conf) if m else conf)


def frontier(points: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Pareto frontier: the points no other point beats on both recall and QPS,
    in recall order."""
    best: list[dict[str, Any]] = []
    for p in sorted(points, key=lambda p: (-p["qps"], -p["recall"])):
        if not best or p["recall"] > best[-1]["recall"]:
            best.append(p)
    return sorted(best, key=lambda p: p["recall"])


def curves(summary: dict[str, Any], area: str) -> list[dict[str, Any]]:
    charts: dict[str, dict[str, Any]] = {}
    for s in systems(summary):
        for series, cell in ((summary["results"].get(s["name"]) or {}).get(area) or {}).items():
            m = cell.get("metrics") or {}
            if "recall_at_10" not in m or "qps" not in m:
                continue
            chart, conf = _scenario(area, series)
            c = charts.setdefault(chart, {"title": chart or "all queries", "lines": {}, "omitted": {}})
            if state(cell) in ("wrong", "error"):
                c["omitted"].setdefault(s["name"], []).append([series, state(cell)])
                continue
            c["lines"].setdefault(s["name"], []).append({
                "recall": m["recall_at_10"]["median"], "rmin": m["recall_at_10"]["min"], "rmax": m["recall_at_10"]["max"],
                "qps": m["qps"]["median"], "qmin": m["qps"]["min"], "qmax": m["qps"]["max"],
                "series": conf, "config": sweep_key(conf)})
    out = []
    for key in sorted(charts):
        c = charts[key]
        lines = [{"system": n, "points": frontier([p for p in pts if p["qps"] > 0])} for n, pts in c["lines"].items()]
        out.append({"id": f"{area}:{key}", "title": c["title"], "lines": [l for l in lines if l["points"]], "omitted": c["omitted"]})
    return out


def _place(values: dict[str, dict[str, Any]], cls_of: dict[str, str], higher: bool) -> None:
    """Competition ranking (1, 2, 2, 4) within each class, on the median."""
    for cls in ("server", "embedded"):
        group = [(n, v["median"]) for n, v in values.items() if cls_of[n] == cls]
        for n, med in group:
            values[n]["place"] = 1 + sum(1 for _, o in group if (o > med if higher else o < med))
            values[n]["of"] = len(group)


_SHORT_METRIC = {"ndcg_at_10": "nDCG@10", "mrr_at_10": "MRR@10", "fact_f1": "fact F1", "qps": "QPS", "rows_per_s": "rows/s",
                 "docs_per_s": "docs/s", "commits_per_s": "commits/s", "valid_rows_per_s": "valid rows/s", "p50_ms": "p50", "p95_ms": "p95",
                 "time_until_queryable_s": "queryable", "time_until_usable_s": "usable", "load_s": "load", "load_ms": "load",
                 "schema_change_ms": "change", "change_s": "change", "recall_at_10": "recall@10"}


def short_label(series: str, metric: str) -> str:
    """A column header that fits: 'exact · p50'; the full label is the tooltip."""
    if metric.startswith("qps@recall"):
        return f"QPS @ recall ≥ {RECALL_FLOOR}" + (f" · {series}" if series != "all queries" else "")
    if metric == "time_until_queryable_s" and series == "load":
        return "fastest load → queryable"
    return f"{series} · {_SHORT_METRIC.get(metric, metric)}"


def _measure(mid: str, label: str, series: str, metric: str, values: dict[str, Any], omitted: dict[str, str],
             cls_of: dict[str, str], primary: bool, note: str = "") -> dict[str, Any]:
    higher = metric in HIGHER or metric.startswith("qps")
    _place(values, cls_of, higher)
    # The place grid: each series' primary metric, except the per-filter
    # series of filtering, which its recall-floor columns already summarise.
    grid = primary and not (mid.startswith("filtering:") and " | " in series)
    return {"id": mid, "label": label, "short": short_label(series, metric), "series": series, "metric": metric, "unit": _UNITS.get(metric.split("@")[0], ""),
            "higher": higher, "primary": primary, "grid": grid, "values": values, "omitted": omitted, "note": note}


def _at_floor(points: list[dict[str, Any]]) -> dict[str, Any] | None:
    ok = [p for p in points if p["recall"] >= RECALL_FLOOR]
    if not ok:
        return None
    p = max(ok, key=lambda p: p["qps"])
    return {"median": p["qps"], "min": p["qmin"], "max": p["qmax"], "series": p["series"]}


def measures(summary: dict[str, Any], area: str) -> list[dict[str, Any]]:
    """Comparable bars of one area: for every series at least two systems ran,
    its quality, throughput, p50, p95 and time metrics; for vector and
    filtering also the best QPS at recall@10 >= RECALL_FLOOR per chart and the
    fastest load until queryable (vector, any configuration)."""
    syss = systems(summary)
    cls_of = {s["name"]: s["deployment"] for s in syss}
    res = summary["results"]
    out: list[dict[str, Any]] = []

    if area in ("vector", "filtering"):
        for c in curves(summary, area):
            values, omitted = {}, {}
            for line in c["lines"]:
                v = _at_floor(line["points"])
                if v:
                    values[line["system"]] = v
                else:
                    omitted[line["system"]] = f"no series reaches recall@10 {RECALL_FLOOR}"
            for n in c["omitted"]:
                omitted.setdefault(n, "wrong or failed series")
            if values:
                out.append(_measure(f"{c['id']}:qps@{RECALL_FLOOR}", f"{c['title']}: best QPS at recall@10 ≥ {RECALL_FLOOR}",
                                    c["title"], f"qps@recall{RECALL_FLOOR}", values, omitted, cls_of, True,
                                    "each system's fastest series that reaches the recall floor"))
    if area == "vector":
        values, omitted = {}, {}
        for s in syss:
            loads = [(name, cell) for name, cell in ((res.get(s["name"]) or {}).get("vector") or {}).items()
                     if name.endswith("load") and "time_until_queryable_s" in (cell.get("metrics") or {})]
            good = [(name, cell) for name, cell in loads if state(cell) in ("native", "emulated", "client-side")]
            if good:
                name, cell = min(good, key=lambda x: x[1]["metrics"]["time_until_queryable_s"]["median"])
                values[s["name"]] = {**cell["metrics"]["time_until_queryable_s"], "series": name}
            elif loads:
                omitted[s["name"]] = state(loads[0][1]) or "no value"
        if values:
            out.append(_measure("vector:load", "load until queryable, fastest configuration", "load", "time_until_queryable_s",
                                values, omitted, cls_of, True, "each system's fastest index load"))

    names: dict[str, int] = {}
    for s in syss:
        for series in ((res.get(s["name"]) or {}).get(area) or {}):
            names[series] = names.get(series, 0) + 1
    for series in sorted(n for n, c in names.items() if c >= 2 and n != "*" and n not in _BASELINE):
        cells = {s["name"]: ((res.get(s["name"]) or {}).get(area) or {}).get(series) for s in syss}
        cells = {n: c for n, c in cells.items() if c is not None}
        present = set().union(*((c.get("metrics") or {}).keys() for c in cells.values()))
        picked = [m for m in QUALITY if m in present][:1] + [m for m in THROUGHPUT if m in present][:1]
        picked += [m for m in ("p50_ms", "p95_ms") if m in present] + [m for m in TIME if m in present][:1]
        primary = next((m for m in PRIMARY if m in present), None)
        for metric in picked:
            values, omitted = {}, {}
            for n, c in cells.items():
                st = state(c)
                v = (c.get("metrics") or {}).get(metric)
                if st in ("wrong", "error", "not supported", "out of scope") or v is None:
                    if st and st != "native":
                        omitted[n] = st
                    continue
                values[n] = dict(v)
            if len(values) >= 1 and len(values) + len(omitted) >= 2:
                out.append(_measure(f"{area}:{series}:{metric}", f"{series}: {metric}", series, metric, values, omitted, cls_of,
                                    metric == primary))
    # The scoreboard's column for this area: the place-grid measure most
    # systems took part in, the derived ones (listed first) winning ties.
    grid = [m for m in out if m["grid"]]
    if grid:
        max(grid, key=lambda m: len(m["values"]) + len(m["omitted"]))["headline"] = True
    for m in out:
        m.setdefault("headline", False)
    return out


def payload(summary: dict[str, Any]) -> dict[str, Any]:
    return {
        "systems": systems(summary),
        "matrix": matrix(summary),
        "curves": {a: curves(summary, a) for a in ("vector", "filtering")},
        "measures": {a: measures(summary, a) for a in AREAS},
        "recall_floor": RECALL_FLOOR,
    }
