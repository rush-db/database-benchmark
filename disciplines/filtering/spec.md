# Area 2: Metadata filtering

## Datasets

Area 1's vectors plus payload columns (`payload.csv` already exists); pure filter queries over a synthetic records set

Smoke runs use the deterministic generators in `rbench/datasets/synthetic.py` instead; smoke numbers are never published.

## What is measured

recall under a filter at 0.1%, 1%, 10% and 50% selectivity; filters correlated and uncorrelated with the vectors; filtered-read latency with and without indexes

## How the harness runs it

- **Filters:** tenant `in` at 0.1%, 1%, 10% and 50% selectivity (uniform, uncorrelated with the vectors); category `eq` (≈10%, correlated with the vector clusters); a price range (≈5%); a combined `and`.
- **Per filter:** exact filtered search, the system's ANN search at **every point of its search-breadth sweep** (a recall@10 against latency curve under the filter, CHARTER §6; until 2026-11-19 only the widest point was measured), and a pure filter read (no vector), each with and without payload indexes. Vendor-documented alternative routes (Qdrant ACORN, Weaviate PathSeer, SurrealDB's KNN-then-exact routing) are their own labelled series. The comparison takes, per filter, the fastest correct route that reaches recall@10 0.95, exact routes included.
- **Oracle:** filtered brute-force top-10 and the filter evaluated in Python (`rbench.adapters.base.matches`).
- **Checks:** a result outside the filter fails the series; a pure filter read must return exactly the oracle's ids; exact filtered recall must be ≥ 0.99.
- **Recorded with each result:** the system's filter strategy (pre-filter, post-filter, iterative scan, ACORN, in-index filtering).
- **Code:** `rbench/disciplines/filtering.py`.

## Details that need care (from the suite plan)

Payload and secondary indexes are created as each vendor recommends (Qdrant before upload). The filter strategy is labelled: pre-filter, in-index filtering (Neo4j `SEARCH … WHERE` on properties declared in the vector index; post-filter for Memgraph and FalkorDB), iterative scan (pgvector 0.8 `hnsw.iterative_scan`), ACORN (Qdrant, opt-in). Weaviate runs its default `filterStrategy` (`acorn`) and `pathseer` as a labelled series. Chroma filters with `where` / `where_document` before the HNSW search (strategy to confirm from its source). Milvus filters with a boolean `expr` before the search, using scalar indexes (`INVERTED`, `BITMAP`) created as its docs recommend.
