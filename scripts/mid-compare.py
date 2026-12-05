"""Interim comparison of a dev run, one table per area (Markdown on stdout).

Usage: .venv/bin/python scripts/mid-compare.py RESULTS_DIR [extra.jsonl=label ...]

Reads every `<system>.jsonl` in RESULTS_DIR (files with a second dot, such as
`surrealdb.swap-affected.jsonl`, are skipped unless named as an extra) and
collapses repetitions to medians. Each cell is the median over the
repetitions recorded so far; the `reps` column says how many that is. For
vector search the ANN row is the fastest series that reaches recall@10 0.95
(or the most accurate one if none does), named in full so it can be re-run.
"""
from __future__ import annotations

import os
import re
import sys
from collections import defaultdict
from statistics import median

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from rbench.harness.results import load  # noqa: E402

RECALL_TARGET = 0.95


# Phrases that say a series is NOT quantized, removed before the match
# (e.g. Neo4j's legacy "hnsw (no quantization)").
NOT_QUANTIZED_LABELS = re.compile(r"\b(?:no|without)\s+quantiz\w*|quant\s*=\s*'none'", re.I)
QUANTIZED_LABELS = re.compile(r"quantiz|\brq\b|sq8|\bf16\b|halfvec|HNSW_SQ|DISKANN|paradedb vector index|scalar_kind", re.I)


def quantization(line: dict) -> str:
    """A series' quantization: the `quantization` field runs record since
    2026-11-19; older runs are classified from the series label."""
    if "quantization" in line:
        return line["quantization"]
    label = NOT_QUANTIZED_LABELS.sub("", line.get("series", ""))
    return "labelled" if QUANTIZED_LABELS.search(label) else "none"


def collect(paths: dict[str, str]) -> dict:
    """label -> area -> series -> {metrics: {m: [values]}, support, errors, wrong, reps}"""
    data: dict = {}
    for label, path in paths.items():
        for l in load(path):
            g = data.setdefault(label, {}).setdefault(l["area"], {}).setdefault(
                l["series"], {"metrics": defaultdict(list), "support": None, "errors": 0, "wrong": False, "reps": set(), "quantization": quantization(l)})
            if l["kind"] == "measure":
                g["support"] = l.get("support")
                g["reps"].add(l["rep"])
                for m, v in (l.get("metrics") or {}).items():
                    if isinstance(v, (int, float)) and not isinstance(v, bool):
                        g["metrics"][m].append(v)
            elif l["kind"] == "error":
                g["errors"] += 1
            elif l["kind"] == "check" and not l.get("ok"):
                g["wrong"] = True
            elif l["kind"] in ("not_supported", "out_of_scope"):
                g["support"] = l["kind"].replace("_", " ")
    return data


def med(g: dict | None, m: str):
    if not g or not g["metrics"].get(m):
        return None
    return median(g["metrics"][m])


def fmt(v, digits: int = 1) -> str:
    if v is None:
        return "–"
    if isinstance(v, float) and abs(v) < 10 and digits:
        return f"{v:.{max(digits, 2) if abs(v) < 1 else digits}f}"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:.{digits}f}" if isinstance(v, float) else str(v)


def flag(g: dict | None) -> str:
    if not g:
        return ""
    marks = []
    if g["support"] and g["support"] not in ("built-in",):
        marks.append(g["support"])
    if g["wrong"]:
        marks.append("wrong result")
    if g["errors"]:
        marks.append(f"{g['errors']} errors")
    return f" ({', '.join(marks)})" if marks else ""


def reps(*gs) -> str:
    rs = [len(g["reps"]) for g in gs if g and g["reps"]]
    return str(min(rs)) if rs else "–"


def table(head: list[str], rows: list[list[str]]) -> str:
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out)


def scoped(area: dict | None) -> bool:
    return bool(area) and not all(g["support"] == "out of scope" for g in area.values())


def vector(data) -> str:
    rows = []
    for label, areas in data.items():
        a = areas.get("vector")
        if not scoped(a):
            continue
        exact = next((g for s, g in a.items() if s.lower().startswith(("exact", "flat (exact)", "flat")) and "load" not in s), None)
        anns = [(s, g) for s, g in a.items() if "load" not in s and g is not exact and med(g, "recall_at_10") is not None]
        good = [x for x in anns if med(x[1], "recall_at_10") >= RECALL_TARGET]
        best = min(good, key=lambda x: med(x[1], "p50_ms")) if good else max(anns, key=lambda x: med(x[1], "recall_at_10"), default=(None, None))
        bs, bg = best
        load_g = None
        if bs:
            stem = re.split(r" (ef|ef_search|hnsw_ef|candidates|numCandidates|nprobe|probes|search_list|max_probe)=", bs)[0]
            load_g = a.get(f"{stem} load") or next((g for s, g in a.items() if s.endswith("load") and "exact" not in s.lower() and "flat (exact)" not in s.lower()), None)
        rows.append([label, reps(exact, bg), fmt(med(exact, "p50_ms")), f"{bs or '–'}{flag(bg)}", fmt(med(bg, "recall_at_10"), 3),
                     fmt(med(bg, "p50_ms")), fmt(med(bg, "p99_ms")), fmt(med(bg, "qps")), fmt(med(load_g, "load_s")), fmt(med(load_g, "rss_peak_mb"), 0)])
    return table(["system", "reps", "exact p50 ms", "ANN series", "recall@10", "ANN p50 ms", "ANN p99 ms", "QPS", "load+index s", "peak RSS MB"], rows)


FILTERS = ["category", "price range", "tenant", "combined"]


def filtering(data) -> str:
    parts = []
    for f in FILTERS:
        rows = []
        for label, areas in data.items():
            a = areas.get("filtering")
            if not scoped(a):
                continue
            mine = {s: g for s, g in a.items() if s.startswith(f)}
            if not mine:
                continue
            fo = next((g for s, g in mine.items() if "filter only (indexed)" in s), None)
            ex = next((g for s, g in mine.items() if "| exact (indexed)" in s), None)
            anns = [(s, g) for s, g in mine.items() if s.endswith("(indexed)") and "filter only" not in s and "| exact" not in s and med(g, "recall_at_10") is not None]
            good = [x for x in anns if med(x[1], "recall_at_10") >= RECALL_TARGET]
            bs, bg = (min(good, key=lambda x: med(x[1], "p50_ms")) if good else
                      max(anns, key=lambda x: med(x[1], "recall_at_10"), default=(None, None)))
            rows.append([label, reps(fo, ex, bg), fmt(med(fo, "p50_ms")) + flag(fo), fmt(med(ex, "p50_ms")) + flag(ex),
                         fmt(med(ex, "recall_at_10"), 3), (bs.split("| ", 1)[1] if bs else "–") + flag(bg), fmt(med(bg, "recall_at_10"), 3), fmt(med(bg, "p50_ms"))])
        name = next((s.split(" |")[0] for areas in data.values() for s in (areas.get("filtering") or {}) if s.startswith(f)), f)
        parts.append(f"**{name}** (payload indexes created)\n\n" + table(
            ["system", "reps", "filter only p50 ms", "exact p50 ms", "exact recall", "filtered ANN series", "ANN recall", "ANN p50 ms"], rows))
    return "\n\n".join(parts)


def text(data) -> str:
    rows = []
    for label, areas in data.items():
        a = areas.get("text")
        if not scoped(a):
            continue
        d, dl, e = a.get("default analyzer"), a.get("default load"), a.get("english analyzer")
        rows.append([label, reps(d), fmt(med(d, "ndcg_at_10"), 3) + flag(d), fmt(med(d, "p50_ms")), fmt(med(d, "qps")),
                     fmt(med(e, "ndcg_at_10"), 3) + flag(e), fmt(med(e, "p50_ms")), fmt(med(dl, "time_until_queryable_s"))])
    return table(["system", "reps", "nDCG@10 default", "p50 ms", "QPS", "nDCG@10 english", "p50 ms", "queryable after s"], rows)


def hybrid(data) -> str:
    rows = []
    for label, areas in data.items():
        a = areas.get("hybrid")
        if not scoped(a):
            continue
        fused = [(s, g) for s, g in a.items() if s.startswith(("rrf", "dbsf")) and med(g, "ndcg_at_10") is not None]
        bs, bg = max(fused, key=lambda x: med(x[1], "ndcg_at_10"), default=(None, None))
        t, v = a.get("text only"), a.get("vector only")
        rows.append([label, reps(bg, t, v), fmt(med(t, "ndcg_at_10"), 3), fmt(med(v, "ndcg_at_10"), 3), (bs or "–") + flag(bg),
                     fmt(med(bg, "ndcg_at_10"), 3), fmt(med(bg, "p50_ms"))])
    return table(["system", "reps", "text-only nDCG", "vector-only nDCG", "best fusion", "fused nDCG@10", "fused p50 ms"], rows)


def schema(data) -> str:
    rows = []
    for label, areas in data.items():
        a = areas.get("schema")
        if not scoped(a):
            continue
        ld, d, af = a.get("load drifting JSON"), a.get("describe"), a.get("add field")
        rows.append([label, reps(ld, d), fmt(med(ld, "load_s")) + flag(ld), fmt(med(d, "p50_ms")) + flag(d), fmt(med(d, "field_recall"), 3),
                     fmt(med(d, "type_accuracy"), 3), fmt(med(d, "round_trips"), 0), fmt(med(af, "first_write_ms")) + flag(af)])
    return table(["system", "reps", "load s", "describe p50 ms", "field recall", "type accuracy", "round trips", "add field: first write ms"], rows)


def best_route(a: dict, prefix: str, metric: str) -> dict | None:
    """The fastest correct series among a system's routes for one write task
    (default route and further vendor routes, "<task> | <route>")."""
    cands = [g for s, g in a.items() if s.startswith(prefix) and not g["errors"] and not g["wrong"] and med(g, metric) is not None]
    return max(cands, key=lambda g: med(g, metric), default=None)


def write(data) -> str:
    rows = []
    for label, areas in data.items():
        a = areas.get("write")
        if not scoped(a):
            continue
        nj = best_route(a, "nested JSON", "docs_per_s")
        csv = best_route(a, "CSV bulk", "rows_per_s")
        sr = a.get("single-record commits")
        wr = next((g for s, g in a.items() if s.startswith("schema-first rows")), None)
        rows.append([label, reps(nj, csv, sr, wr), fmt(med(nj, "docs_per_s"), 0) + flag(nj), fmt(med(csv, "rows_per_s"), 0) + flag(csv),
                     fmt(med(sr, "commits_per_s"), 0) + flag(sr), fmt(med(sr, "p50_ms")), fmt(med(wr, "rows_per_s"), 0) + flag(wr),
                     fmt(med(nj, "disk_write_mb"), 0)])
    return table(["system", "reps", "nested JSON docs/s", "CSV rows/s", "single commits/s", "commit p50 ms", "writers rows/s", "nested JSON disk writes MB"], rows)


def per_series(data, area: str, metric: str = "p50_ms") -> str:
    series = []
    for areas in data.values():
        for s in (areas.get(area) or {}):
            if s != "*" and not s.endswith("load") and s not in series:
                series.append(s)
    rows = []
    for label, areas in data.items():
        a = areas.get(area)
        if not scoped(a):
            continue
        rows.append([label, reps(*a.values())] + [fmt(med(a.get(s), metric)) + flag(a.get(s)) for s in series])
    return table(["system", "reps"] + [f"{s} ({metric.replace('_', ' ')})" for s in series], rows)


def embedded_label(label: str) -> str:
    """Embedded (in-process) systems say so in every table (CHARTER §2)."""
    import tomllib

    path = os.path.join(os.path.dirname(__file__), "..", "systems", label.split()[0].split("@")[0], "system.toml")
    if os.path.exists(path):
        with open(path, "rb") as fh:
            if tomllib.load(fh).get("deployment") == "embedded":
                return f"{label} (embedded: no network hop)"
    return label


def main() -> None:
    d = sys.argv[1]
    labels: dict[str, str] = {}
    paths = {labels.get(f[:-6], f[:-6]): os.path.join(d, f) for f in sorted(os.listdir(d)) if f.endswith(".jsonl") and f.count(".") == 1}
    for extra in sys.argv[2:]:
        path, label = extra.split("=", 1)
        paths[label] = path
    data = {embedded_label(l): v for l, v in collect(paths).items()}
    print(f"# Interim results: {os.path.basename(d.rstrip('/'))}\n")
    print("Medians over the repetitions recorded so far (`reps`). `–` means not measured (yet) or out of scope. "
          "Labels in brackets: support class other than built-in, failed outcome checks, errors.\n")
    for title, body in [("Vector search", vector(data)), ("Filtered vector search", filtering(data)), ("Full-text search", text(data)),
                        ("Hybrid search", hybrid(data)), ("Schema discovery", schema(data)), ("Writes", write(data)),
                        ("Aggregations", per_series(data, "aggregations")), ("Traversals", per_series(data, "traversals"))]:
        print(f"## {title}\n\n{body}\n")


if __name__ == "__main__":
    main()
