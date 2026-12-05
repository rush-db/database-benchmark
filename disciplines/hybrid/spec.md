# Area 4: Hybrid search

## Datasets

Area 3's sets embedded with one pinned model (bge-small via fastembed, model hash recorded)

Smoke runs use the deterministic generators in `rbench/datasets/synthetic.py` instead; smoke numbers are never published.

## What is measured

nDCG@10 and latency for RRF (k=60 everywhere) and DBSF where available

## How the harness runs it

- **Series:** text only, vector only (baselines on the same data), RRF (k=60) and DBSF, each built-in where the system has it, otherwise client-side with the definitions in `rbench/fusion.py`.
- **Client-side latency** includes both round trips. Each leg prefetches 4 × the page (40 for a top-10). This is the suite's rule, applied to every system whose fusion route lets the caller set it, not a vendor recommendation: vendors' own guidance differs (Qdrant's and pgvector's examples use 20 per leg, ParadeDB's current website suggests "100 to 200 candidates per branch for a top-10 result", Weaviate's depth is internal), and one depth for all keeps the fused result comparable.
- **Code:** `rbench/disciplines/hybrid.py`.

## Details that need care (from the suite plan)

Fusion is labelled built-in (RushDB, Qdrant, SurrealDB `search::rrf`, MongoDB `$rankFusion` if Community has it) or client-side (Neo4j, Memgraph, HelixDB, Postgres). Client-side fusion includes the extra round trip in its latency, and that is stated on the page. Weaviate is built-in: `rankedFusion` is RRF and `relativeScoreFusion` (its default) is the DBSF-style series, with `alpha` fixed at 0.5 and the default reported too. Milvus is built-in: `RRFRanker` (k=60) and `WeightedRanker`, plus weighted RRF since 3.0.1.
