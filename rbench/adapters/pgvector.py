"""PostgreSQL 18 + pgvector 0.8 in every area.

Vectors are pgvector (an extension), text is the built-in tsvector/GIN with
ts_rank (not BM25), hybrid is fused in the harness, traversals are recursive
CTEs (emulated). Shared code is in _postgres.py.
"""

from __future__ import annotations

from ._postgres import PostgresAdapter
from .base import Support


class PgvectorAdapter(PostgresAdapter):
    name = "pgvector"
    extensions = ("vector",)
    filter_strategy = (
        "planner-chosen: B-tree/sequential pre-filter with an exact sort, or an HNSW scan post-filtered "
        "with hnsw.iterative_scan = relaxed_order (pgvector 0.8)"
    )
    text_scoring = "ts_rank (not BM25)"
    text_analyzers = ("default", "english")  # default = 'simple' config (no stemming); english = 'english' config
    support = {
        "vector.docs": Support.EXTENSION,
        "filter.vector": Support.EXTENSION,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,  # tsvector + ts_rank, labelled by text_scoring
        "schema.describe": Support.EMULATED,  # information_schema + a JSONB key scan
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # schema-first series: column types, NOT NULL, UNIQUE (and keys, foreign
        # keys) checked on every write; catalog describe; CREATE INDEX CONCURRENTLY
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "graph": Support.EMULATED,
        "traversal": Support.EMULATED,  # WITH RECURSIVE
        "traversal.shortest_path": Support.EMULATED,
    }
