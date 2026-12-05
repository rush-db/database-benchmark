"""Area 5: schema operations. After loading drifting JSON, ask each system to
describe what it stores using its best built-in introspection, and score the
answer against ground truth: field recall and precision on the root entity,
type accuracy (a drifted field must report every type it holds), response
size, tokens and round trips. Also times making a new field writable.
See spec.md."""

from __future__ import annotations

import json
import time
from typing import Any

from ..datasets import synthetic
from ..metrics import latency_summary
from .common import Ctx, guarded, timed

ROOT = "Customer"

# Canonical type names every adapter maps its own types onto.
TYPES = {"string", "number", "boolean", "object", "array", "null"}


def _type(v: Any) -> str:
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, (int, float)):
        return "number"
    if isinstance(v, str):
        return "string"
    if isinstance(v, list):
        return "array"
    if isinstance(v, dict):
        return "object"
    return "null"


def ground_truth(docs: list[dict]) -> dict[str, set[str]]:
    """Root-entity fields and the types they hold. Nested arrays of objects
    (orders) are excluded: systems model them as child records, embedded
    arrays or tables, and the nested labels are scored separately."""
    out: dict[str, set[str]] = {}
    for d in docs:
        for k, v in d.items():
            if isinstance(v, list) and v and isinstance(v[0], dict):
                continue
            out.setdefault(k, set()).add(_type(v))
    return out


def count_tokens(text: str) -> tuple[int, str]:
    """Token count with one pinned tokenizer (tiktoken o200k_base) when
    installed; otherwise bytes/4, labelled as an approximation."""
    try:
        import tiktoken

        return len(tiktoken.get_encoding("o200k_base").encode(text)), "o200k_base"
    except Exception:  # noqa: BLE001
        return len(text.encode()) // 4, "approx (bytes/4)"


def run(ctx: Ctx) -> None:
    docs = synthetic.nested_customers(ctx.params["drift_customers"], drift=True)
    truth = ground_truth(docs)
    a = ctx.adapter
    a.reset()
    guarded(ctx, "load drifting JSON", lambda: _load(ctx, docs))
    guarded(ctx, "describe", lambda: _describe(ctx, truth))
    guarded(ctx, "add field", lambda: _add_field(ctx))
    # Series 2-6: schema-first strengths (schema_first.py).
    from . import schema_first

    schema_first.run(ctx)


def _load(ctx: Ctx, docs: list[dict]) -> None:
    t0 = time.perf_counter()
    n = ctx.adapter.ingest_json(ROOT, docs, batch_size=500)
    ctx.rec.measure("load drifting JSON", {"load_s": round(time.perf_counter() - t0, 4), "documents": n}, support=ctx.support("schema.drift"))


def _describe(ctx: Ctx, truth: dict[str, set[str]]) -> None:
    a = ctx.adapter
    lat = []
    desc = None
    for _ in range(max(3, ctx.params["warmup"])):
        desc, ms = timed(a.describe_schema)
        lat.append(ms)
    assert desc is not None
    root = _find_root(desc.labels)
    got = desc.labels.get(root, {})
    got_fields = {_norm_field(f) for f in got}
    want_fields = {_norm_field(f) for f in truth}
    tp = len(got_fields & want_fields)
    recall = tp / len(want_fields) if want_fields else 1.0
    precision = tp / len(got_fields) if got_fields else 0.0
    type_hits = 0
    for f, types in truth.items():
        g = {t for t in got.get(f, set())} | {t for k, v in got.items() if _norm_field(k) == _norm_field(f) for t in v}
        if types <= g:
            type_hits += 1
    type_acc = type_hits / len(truth) if truth else 1.0
    tokens, tokenizer = count_tokens(desc.raw_sample)
    ctx.rec.measure(
        "describe",
        {
            "field_recall": round(recall, 4),
            "field_precision": round(precision, 4),
            "type_accuracy": round(type_acc, 4),
            "response_bytes": desc.raw_bytes,
            "round_trips": desc.round_trips,
            "tokens": tokens,
            "labels_reported": len(desc.labels),
            **latency_summary(lat),
        },
        support=ctx.support("schema.describe"),
        tokenizer=tokenizer,
        method=getattr(a, "schema_method", ""),
        root_label=root,
        sample=desc.raw_sample[:4000],
    )
    ctx.rec.check("describe", recall > 0.0, f"root label {root!r}: field recall {recall:.3f}")


def _find_root(labels: dict[str, dict]) -> str:
    for name in labels:
        if name.lower() in (ROOT.lower(), ROOT.lower() + "s", "bench_" + ROOT.lower()):
            return name
    return max(labels, key=lambda k: len(labels[k]), default="")


def _norm_field(f: str) -> str:
    return f.lower().replace("-", "_")


def _add_field(ctx: Ctx) -> None:
    a = ctx.adapter
    _, ms = timed(lambda: a.add_field(ROOT, "loyalty_points", "int"))
    t0 = time.perf_counter()
    n = a.ingest_json(ROOT, [{"customer_id": 10**9, "name": "late arrival", "loyalty_points": 7, "orders": []}], batch_size=1)
    ctx.rec.measure(
        "add field",
        {"schema_change_ms": round(ms, 3), "first_write_ms": round((time.perf_counter() - t0) * 1000, 3), "documents": n},
        support=ctx.support("schema.add_field"),
        note=getattr(a, "add_field_note", ""),
    )


def dumps(obj: Any) -> str:
    return json.dumps(obj, default=lambda o: sorted(o) if isinstance(o, set) else str(o))
