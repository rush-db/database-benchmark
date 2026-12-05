"""Quality and latency metrics. Pure functions, unit-tested in tests/test_metrics.py."""

from __future__ import annotations

import math
import statistics
from typing import Iterable, Mapping, Sequence


def recall_at_k(returned: Sequence[int], truth: Sequence[int], k: int) -> float:
    """|returned[:k] ∩ truth[:k]| / min(k, |truth|). 1.0 when there is nothing to find."""
    want = set(truth[:k])
    if not want:
        return 1.0
    return len(set(returned[:k]) & want) / len(want)


def ndcg_at_k(returned: Sequence[int], qrels: Mapping[int, int], k: int = 10) -> float:
    """nDCG@k with graded relevance (BEIR convention: gain = rel, log2 discount)."""
    dcg = 0.0
    for i, doc in enumerate(returned[:k]):
        rel = qrels.get(doc, 0)
        if rel > 0:
            dcg += rel / math.log2(i + 2)
    ideal = sorted((r for r in qrels.values() if r > 0), reverse=True)[:k]
    idcg = sum(r / math.log2(i + 2) for i, r in enumerate(ideal))
    return dcg / idcg if idcg > 0 else 0.0


def mrr_at_k(returned: Sequence[int], qrels: Mapping[int, int], k: int = 10) -> float:
    for i, doc in enumerate(returned[:k]):
        if qrels.get(doc, 0) > 0:
            return 1.0 / (i + 1)
    return 0.0


def percentile(values: Sequence[float], pct: float) -> float:
    """Linear-interpolated percentile (numpy's default), pct in [0, 100]."""
    if not values:
        return float("nan")
    xs = sorted(values)
    if len(xs) == 1:
        return float(xs[0])
    pos = (len(xs) - 1) * pct / 100.0
    lo, hi = math.floor(pos), math.ceil(pos)
    return float(xs[lo] + (xs[hi] - xs[lo]) * (pos - lo))


def latency_summary(ms: Sequence[float]) -> dict[str, float]:
    if not ms:
        return {"n": 0}
    return {
        "n": len(ms),
        "p50_ms": percentile(ms, 50),
        "p95_ms": percentile(ms, 95),
        "p99_ms": percentile(ms, 99),
        "mean_ms": statistics.fmean(ms),
        "max_ms": max(ms),
    }


def median_min_max(values: Iterable[float]) -> dict[str, float]:
    xs = [v for v in values if v is not None and not math.isnan(v)]
    if not xs:
        return {"median": float("nan"), "min": float("nan"), "max": float("nan")}
    return {"median": statistics.median(xs), "min": min(xs), "max": max(xs)}
