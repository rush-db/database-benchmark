# Area 6: Write path

## Datasets

Nested JSON documents (customer → orders → items); flat CSV; the same data loaded schema-first

Smoke runs use the deterministic generators in `rbench/datasets/synthetic.py` instead; smoke numbers are never published.

## What is measured

records per second at 1, 8 and 32 writers; batch-size sweep (100, 500, 5,000); **time until queryable** (load plus index plus settle); disk bytes per record; single-record commit rate

## How the harness runs it

- **Series:** nested JSON at each batch size; CSV through the system's own bulk route; schema-first rows from 1, 8 and 32 writers (1 and 4 in smoke); single-record commits.
- **Metrics:** records per second, time until queryable (the count must match before the clock stops), CPU-seconds, disk write bytes per record, commit latency percentiles.
- **Recorded with each result:** durability class, the JSON modelling and the CSV route the adapter used.
- **Code:** `rbench/disciplines/write.py`.

## Details that need care (from the suite plan)

Each system's own bulk route is a separate series: `COPY`, `neo4j-admin import` (offline, labelled), `LOAD CSV`, `mongoimport`, Qdrant batch upsert, `surreal import`. Nested JSON is loaded however each system models it (MongoDB documents, Postgres JSONB **and** normalised tables, a graph via batched UNWIND), and the modelling is documented. Results are grouped by durability class. Weaviate batch import (`batch.dynamic`), with `ASYNC_INDEXING` as a separate series (time until queryable counts until its queue is empty). Weaviate's write-ahead log setting is recorded under §1.4. Milvus: batched `insert`, plus `bulk_insert` from Parquet/JSON as its own series. Time until queryable includes `flush`, index build and `load`.
