"""Client-side rank fusion, used for systems without built-in hybrid search.

The definitions match the built-in ones the suite compares against, so the
only difference a client-side system pays is the extra round trip, which the
harness includes in its latency:

* RRF: score(d) = sum over legs of weight / (k + rank + 1), rank from 0
  (Cormack et al. 2009; RushDB, Qdrant, Milvus RRFRanker, Weaviate rankedFusion).
* DBSF: each leg's scores are mapped to [0, 1] by mean ± 3 standard
  deviations of that leg, clamped, then summed (Qdrant's definition).
"""

from __future__ import annotations

import statistics
from typing import Sequence


def rrf(legs: Sequence[Sequence[int]], k: int = 60, weights: Sequence[float] | None = None, limit: int = 10) -> list[int]:
    weights = weights or [1.0] * len(legs)
    score: dict[int, float] = {}
    for leg, w in zip(legs, weights):
        for rank, doc in enumerate(leg):
            score[doc] = score.get(doc, 0.0) + w / (k + rank + 1)
    return [d for d, _ in sorted(score.items(), key=lambda kv: (-kv[1], kv[0]))][:limit]


def dbsf(legs: Sequence[Sequence[tuple[int, float]]], weights: Sequence[float] | None = None, limit: int = 10) -> list[int]:
    weights = weights or [1.0] * len(legs)
    score: dict[int, float] = {}
    for leg, w in zip(legs, weights):
        if not leg:
            continue
        vals = [s for _, s in leg]
        if len(vals) < 2 or len(set(vals)) == 1:
            norm = {d: 0.5 for d, _ in leg}
        else:
            mu, sd = statistics.fmean(vals), statistics.pstdev(vals)
            lo, hi = mu - 3 * sd, mu + 3 * sd
            norm = {d: min(1.0, max(0.0, (s - lo) / (hi - lo))) for d, s in leg}
        for d, s in norm.items():
            score[d] = score.get(d, 0.0) + w * s
    return [d for d, _ in sorted(score.items(), key=lambda kv: (-kv[1], kv[0]))][:limit]
