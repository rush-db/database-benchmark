"""Redis Open Source 8 with its built-in Query Engine (FT.* commands), over
redis-py.

The Query Engine and JSON ship in the redis image, no modules to load.
Persistence is set explicitly: AOF with ``appendfsync everysec`` (class B, up
to one second of acknowledged writes can be lost). Routes are shared with
Valkey (adapters/_redisearch.py); systems/redis/TUNING.md lists every setting.
"""

from __future__ import annotations

from typing import Sequence

from ._redisearch import RediSearchAdapter
from .base import VectorSeries


class RedisAdapter(RediSearchAdapter):
    name = "redis"
    DEFAULT_PORT = 16380
    HYBRID_LOAD_BEFORE_LIMIT = True  # FT.HYBRID grammar: ... COMBINE ... LIMIT ... LOAD ... PARAMS

    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # SVS-VAMANA (Redis 8.2+) with COMPRESSION is the documented compressed
        # index. In Redis Open Source, Intel's LVQ/LeanVec are not available and
        # COMPRESSION falls back to 8-bit scalar quantization, so the series is
        # labelled sq8. The search breadth is SEARCH_WINDOW_SIZE (default 10),
        # swept like EF_RUNTIME. Build parameters at their defaults.
        return super().vector_series(ef_sweep) + [
            VectorSeries("svs-vamana COMPRESSION LVQ8 (SQ8 in Redis Open Source)", "svs", {"COMPRESSION": "LVQ8"},
                         [{"SEARCH_WINDOW_SIZE": ef} for ef in ef_sweep], quantization="sq8"),
        ]
