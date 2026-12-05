# Area 7: Aggregations

## Datasets

Deterministic taxi-trip-shaped rows (`synthetic.trips`, seeded; the column set of NYC TLC trip records): 1M rows at dev scale, 10M at full scale

Smoke runs use the deterministic generators in `rbench/datasets/synthetic.py` instead; smoke numbers are never published.

## What is measured

group-by, count, sum, average, distinct, faceted counts: latency, exactness (checked against DuckDB), memory

## How the harness runs it

- **Queries:** count(*); group-by with count and sum; avg and max; avg per hour; a 263-group count; count distinct; a filtered group-by; a two-key group-by.
- **Oracle:** Python group-by over the same rows (`aggregate_rows`), and DuckDB over the loaded CSV at full scale (`aggregate_duckdb`). Averages compare with a 1e-6 relative tolerance.
- **Code:** `rbench/disciplines/aggregations.py`.

## Details that need care (from the suite plan)

Systems with only facet counts (Qdrant) are marked partial. Exact and approximate counts are labelled. Weaviate's Aggregate API covers count, sum, mean and `topOccurrences`, and is marked partial where a query doesn't map. Milvus 3.0 has server-side group-by with count, sum, avg, min and max, plus facets. These are checked against the oracle and marked partial where a query doesn't map.
