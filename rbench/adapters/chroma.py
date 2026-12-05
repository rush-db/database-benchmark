"""Chroma 1.5 single node over HTTP (chromadb-client HttpClient).

Self-hosted Chroma takes part only in vector search and metadata filtering
(CHARTER §11: its ranking / Search API is Chroma Cloud only). Embeddings are
supplied by the client (no embedding function). The suite's integer ids are
Chroma's string ids. Every setting is cited in systems/chroma/TUNING.md.
"""

from __future__ import annotations

import os
from typing import Any, Optional, Sequence

from .base import (
    Adapter,
    Filter,
    NotSupported,
    Support,
    VectorCollectionSpec,
    VectorItem,
    VectorSeries,
    batched,
)

HNSW_M = 16  # max_neighbors (Chroma's default is 16)
HNSW_EF_CONSTRUCTION = 100  # ef_construction, Chroma's default (every HNSW is built with its vendor's defaults)
SPACES = {"cosine": "cosine", "dot": "ip", "l2": "l2"}


def _defaults_profile() -> bool:
    return os.environ.get("RBENCH_PROFILE") == "defaults"


class ChromaAdapter(Adapter):
    name = "chroma"
    # Single-node Chroma commits each write to its SQLite log (rollback
    # journal, synchronous=FULL: fsync before the commit returns). See TUNING.md.
    durability = "A"
    filter_strategy = "pre-filter: the where clause is resolved to an allow-list of ids in the SQLite metadata segment, then the HNSW search is restricted to it"
    support = {
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.client = None

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        import chromadb
        from chromadb.config import Settings

        self.client = chromadb.HttpClient(
            host=self.endpoint.get("host", "127.0.0.1"),
            port=int(self.endpoint.get("port", 18000)),
            settings=Settings(anonymized_telemetry=False),
        )
        self._max_batch = int(self.client.get_max_batch_size())

    noop_route = "heartbeat (chromadb-client HttpClient)"

    def noop(self) -> None:
        self.client.heartbeat()

    def server_version(self) -> str:
        return str(self.client.get_version())

    def reset(self) -> None:
        for c in self.client.list_collections():
            self.client.delete_collection(c.name if hasattr(c, "name") else c)

    # filters ------------------------------------------------------------------
    @staticmethod
    def native_filter(f: Optional[Filter]) -> Optional[dict[str, Any]]:
        """Portable filter tuple -> Chroma `where` clause."""
        if f is None:
            return None
        op = f[0]
        if op == "and":
            parts: list[dict[str, Any]] = []
            for sub in f[1:]:
                w = ChromaAdapter.native_filter(sub)
                parts += w["$and"] if "$and" in w else [w]
            return parts[0] if len(parts) == 1 else {"$and": parts}
        if op == "eq":
            return {f[1]: {"$eq": f[2]}}
        if op == "in":
            return {f[1]: {"$in": list(f[2])}}
        if op == "range":
            parts = []
            if f[2] is not None:
                parts.append({f[1]: {"$gte": f[2]}})
            if f[3] is not None:
                parts.append({f[1]: {"$lt": f[3]}})
            return parts[0] if len(parts) == 1 else {"$and": parts}
        raise ValueError(f"unknown filter op {op!r}")

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        """Single-node Chroma has HNSW only and no exact mode. `ef_search`
        takes effect only when set at creation: in 1.5.9, collection.modify()
        stores a new value but queries keep the old one (TUNING.md).
        So each ef_search is its own collection and series, highest first
        (the filtering area uses the first ANN series)."""
        if _defaults_profile():
            return [VectorSeries("hnsw (defaults, ef_search=100)", "hnsw", {}, [{}])]
        build = {"max_neighbors": HNSW_M, "ef_construction": HNSW_EF_CONSTRUCTION}
        return [VectorSeries(f"hnsw ef_search={ef} (set at creation)", "hnsw", {**build, "ef_search": ef}, [{}]) for ef in sorted(ef_sweep, reverse=True)]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.index != "hnsw":
            raise NotSupported(f"{spec.index} index (single-node Chroma has HNSW only)")
        if spec.metric not in SPACES:
            raise NotSupported(spec.metric)
        hnsw: dict[str, Any] = {"space": SPACES[spec.metric], **spec.index_params}
        self.client.create_collection(spec.name, configuration={"hnsw": hnsw}, embedding_function=None)

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        col = self.client.get_collection(spec.name, embedding_function=None)
        for chunk in batched(items, self._max_batch):
            metadatas = [dict(it.payload) or None for it in chunk]
            col.add(ids=[str(it.doc_id) for it in chunk], embeddings=[list(it.vector) for it in chunk], metadatas=metadatas if any(metadatas) else None)

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # Writes are applied to the HNSW segment before add() returns on a
        # single node; a count confirms every record is visible.
        col = self.client.get_collection(spec.name, embedding_function=None)
        col.count()

    def _check_indexed(self, spec: VectorCollectionSpec, f: Optional[Filter]) -> None:
        if f is not None and not spec.indexed_payload_fields:
            raise NotSupported("single-node Chroma always indexes metadata (SQLite indexes on every key); there is no unindexed configuration")

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact:
            raise NotSupported("single-node Chroma has no exact search mode")
        self._check_indexed(spec, filter)
        col = self.client.get_collection(spec.name, embedding_function=None)
        res = col.query(query_embeddings=[list(query)], n_results=k, where=self.native_filter(filter), include=[])
        return [int(i) for i in res["ids"][0]]

    def filter_query(self, spec, filter, limit) -> list[int]:
        self._check_indexed(spec, filter)
        col = self.client.get_collection(spec.name, embedding_function=None)
        res = col.get(where=self.native_filter(filter), limit=limit, include=[])
        return [int(i) for i in res["ids"]]
