# Memgraph 3.14.0: tuning

**Image:** `memgraph/memgraph:3.14.0` (digest in `digests.lock`) · **Licence:** Memgraph Community (BSL 1.1) · **Durability class:** C

**Client:** the `neo4j` Python driver over Bolt (Memgraph speaks Bolt 5.2), one session per adapter, auto-commit transactions.

**Client encoding (CHARTER §12):** vectors are Bolt float lists, the only form Memgraph documents for vector properties and query vectors ([Vector search](https://memgraph.com/docs/querying/vector-search)); Bolt encodes them as binary 64-bit floats. There is no vector or bytes type to send instead.

The plain `memgraph/memgraph` image is used, not `memgraph/memgraph-mage`: vector search (`vector_search.*`), text search (`text_search.*`), `SHOW SCHEMA INFO` and `*BFS` are all in the core image.

## Storage and durability

Memgraph keeps the graph in memory. The run uses the default storage mode `IN_MEMORY_TRANSACTIONAL` and the default durability settings, unchanged:

| Setting | Value (default) |
|---|---|
| `--storage-mode` | `IN_MEMORY_TRANSACTIONAL` |
| `--storage-wal-enabled` | `true` |
| `--storage-wal-file-flush-every-n-tx` | `100000` ("Issue a 'fsync' call after this amount of transactions are written to the WAL file. Set to 1 for fully synchronous operation.") |
| `--storage-snapshot-interval-sec` | `300` |
| `--storage-snapshot-on-exit` | `true` |

Every commit is written to the WAL, but the WAL is fsynced only every 100,000 transactions, so acknowledged writes can be lost on a crash. That is class C (relaxed persistence). A class A series would set `--storage-wal-file-flush-every-n-tx=1`; it is not part of this configuration. Sources: [Configuration](https://memgraph.com/docs/database-management/configuration), [Data durability](https://memgraph.com/docs/fundamentals/data-durability), `memgraph --help`.

## Settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `--memory-limit` | `0`: 90% of the **host's** physical memory (100% with swap) | 90% of the container's cgroup limit (`start.sh`), so 29491 MiB at 32 GB. `MEMGRAPH_MEMORY_LIMIT_MIB` overrides | The default reads the host's memory, not the container limit (a 2 GB container reported a 31.1 GiB limit); the vendor's own 90% rule is applied to the container instead | [Configuration](https://memgraph.com/docs/database-management/configuration), [Memory control](https://memgraph.com/docs/fundamentals/storage-memory-usage) |
| `--bolt-num-workers` | number of host processing units (20 on the dev host) | `DB_CPUS` (8) | Match the worker pool to the container's CPU set | [Configuration](https://memgraph.com/docs/database-management/configuration) |
| `--schema-info-enabled` | `false` | `true` | `SHOW SCHEMA INFO`, the vendor's schema introspection, needs run-time schema tracking | [Schema](https://memgraph.com/docs/querying/schema), [Configuration](https://memgraph.com/docs/database-management/configuration) |
| `--telemetry-enabled` | `true` (set in the image's `memgraph.conf`) | `false` | No outbound calls from a benchmark host; no effect on query processing | [Telemetry](https://memgraph.com/docs/fundamentals/telemetry) |
| `--also-log-to-stderr` | `false` | `true` | Logs visible to `docker logs`; log level unchanged (`WARNING`) | [Configuration](https://memgraph.com/docs/database-management/configuration) |
| `MEMGRAPH_USER` / `MEMGRAPH_PASSWORD` | no user | `memgraph` / `rbench-password` | Fixed benchmark credentials | [Configuration](https://memgraph.com/docs/database-management/configuration) |

`compose.defaults.yml` restores the image's entrypoint and flags for the "defaults" series, keeping only the credentials and `--schema-info-enabled=true` (without it the schema area has no introspection to call).

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | Vectors are list properties written by the batched `UNWIND`. `CREATE VECTOR INDEX … ON :L(embedding) WITH CONFIG {dimension, capacity, metric: 'cos'}` created after the load with `capacity` = the number of loaded nodes (capacity is a minimum; the index grows by `resize_coefficient` when full); `scalar_kind` left at `f32`. Query: `CALL vector_search.search(index, n, $q) YIELD node, similarity`. Exact series: `vector_search.cosine_similarity` over a `MATCH`, ordered | built-in |
| Filtering | Post-filter: `vector_search.search` returns n candidates, then `WHERE` on the node. The query planner does not use vector indexes, so no pre-filter route exists. Label-property indexes (`CREATE INDEX ON :L(field)`) for the indexed series and for pure filter reads | built-in |
| Text | `CREATE TEXT INDEX … ON :L(title, body)` created after the load (no experimental flag since 3.6); `text_search.search_all(index, $q, {limit: k})`, Tantivy's BM25 scoring and default tokenizer (lowercase, no stemming, no analyzer options), query syntax characters escaped, and the words `and`/`or`/`not` sent as one-word phrases (`"not"`): Memgraph upper-cases them in any case before Tantivy parses the query (`ToLowerCasePreservingBooleanOperators`, text_index_utils.cpp v3.14.0), so a claim like "does not reduce" would exclude every document containing "reduce". A probe (`probes/memgraph-text-query.py`) found quoting the words better than escaping only, mostly on the queries that contain one. The "english analyzer" series is not run | built-in |
| Hybrid | Client-side: the harness fuses the text leg and the vector leg, both with scores (RRF and DBSF). Memgraph has no built-in fusion | client-side |
| Schema | `SHOW SCHEMA INFO`, one round trip, every type each property holds | built-in |
| Schema (series 2-6) | Enforcement: `ASSERT n.p IS UNIQUE`, `ASSERT EXISTS (n.p)` and data type constraints `ASSERT n.p IS TYPED INTEGER/STRING/FLOAT/BOOLEAN` ([Constraints](https://memgraph.com/docs/fundamentals/constraints)); a violation fails the commit with "… constraint violation …" or "IS TYPED … violation …", mapped to a rejection (Memgraph has one error code for every failure, so the message decides). Each entity's `id` is unique, existence and type constrained, plus a label+property index for lookups. Clean describe: `SHOW SCHEMA INFO` alone, one round trip: nodes, edges with start and end labels, `node_constraints` and `node_indexes` ([Schema](https://memgraph.com/docs/querying/schema)); Memgraph has no primary key, so the key is reported as a unique, required property, and the lookup index of a uniquely constrained property is not counted as a secondary index. Changes: the field's constraints dropped, one `USING PERIODIC COMMIT 10000 MATCH … SET …` statement ([Read and modify data, periodic execution](https://memgraph.com/docs/querying/read-and-modify-data)), the constraints declared again (existence for the new field). Index: `CREATE INDEX ON :Member(city)` (non-blocking for reads, [Indexes](https://memgraph.com/docs/fundamentals/indexes)), usable once `EXPLAIN` plans a `ScanAllByLabelProperty…` (the planner ignores an index until it is populated, ADR 004) | built-in |
| Write | Nested JSON as a graph: customer node `-[:HAS_ORDER]->` order nodes `-[:HAS_ITEM]->` item nodes, one `UNWIND $rows` with nested `FOREACH` per batch. Rows: `UNWIND $rows AS r CREATE (x:trips) SET x = r`. CSV: `USING PERIODIC COMMIT 10000 LOAD CSV FROM '/bench-data/…' WITH HEADER` with explicit `toInteger`/`toFloat`. The default route stays in `IN_MEMORY_TRANSACTIONAL`; the vendor's analytical import is its own series (below) | built-in |
| Aggregations | Cypher `count(*)`, `sum`, `avg`, `min`, `max`, `count(DISTINCT …)` | built-in |
| Traversals | Native breadth-first expansion `(s)-[:KNOWS *BFS 1..h]-(m)` (each reachable node once, at its shortest depth), filter on the end node; shortest path `(a)-[:KNOWS *BFS ..6]-(b)`, length = `size(p)`. Edges stored once, traversed in both directions. Label-property index on `node_id` before the load | built-in |

Every label gets a label-property index on `doc_id` / `node_id` before its data is loaded ([Indexes](https://memgraph.com/docs/fundamentals/indexes)). Sources for the routes: [Vector search](https://memgraph.com/docs/querying/vector-search), [Text search](https://memgraph.com/docs/querying/text-search), [Deep-path traversals](https://memgraph.com/docs/advanced-algorithms/deep-path-traversal), [LOAD CSV](https://memgraph.com/docs/data-migration/csv).

## Write series: `IN_MEMORY_ANALYTICAL import`

Memgraph's import guide says "To speed up import, use `IN_MEMORY_ANALYTICAL` storage mode" and that `LOAD CSV` "best performs when run in batches in parallel in `IN_MEMORY_ANALYTICAL` storage mode" ([Import best practices](https://memgraph.com/docs/data-migration/best-practices)). The adapter lists this as a write route (`write_routes()`), measured next to the default route for the CSV bulk and nested JSON series:

1. `STORAGE MODE IN_MEMORY_ANALYTICAL` (Memgraph waits for other transactions to finish first).
2. CSV: the file is split into `DB_CPUS` (8) parts, one per Bolt worker, and one `LOAD CSV … CREATE` runs per part on its own session, all at once ("Batching the CSV file enables you to run multiple `LOAD CSV` commands in parallel"). Only nodes are created, so the guide's warning against importing nodes and relationships concurrently does not apply. Nested JSON: the same `UNWIND` + `FOREACH` batches as the default route, from one session.
3. `STORAGE MODE IN_MEMORY_TRANSACTIONAL`, which "writes a snapshot on its own, synchronously" before the switch completes ([Storage modes](https://memgraph.com/docs/fundamentals/storage-memory-usage)).

Splitting the file and the switch back (with its snapshot) are inside the timed load. In analytical mode there are no `Delta` objects, no WAL and no periodic snapshots, and there are no ACID guarantees during the load; once the switch back returns, the data is in a snapshot on disk. The durability class stays C. The route's results are labelled `… | IN_MEMORY_ANALYTICAL import`.

A probe (`probes/write-routes.py`, a 500,000-row CSV and 20,000 nested customers, two passes) found the analytical route clearly faster for CSV bulk, switch back and snapshot included, and no difference for nested JSON. TODO (greenfield smokes): re-measure and cite the values from that run's results directory.

## Vector series

| Series | Build | Sweep |
|---|---|---|
| `exact` | none (brute force) | — |
| `hnsw (index defaults, f32)` | index defaults (no HNSW parameters are exposed) | candidates |
| `hnsw (scalar_kind f16)` | the same with `scalar_kind: 'f16'`, the index's documented compression option ([Vector search](https://memgraph.com/docs/querying/vector-search)); quantized, placed separately | candidates |

The vector index exposes no `M`, `ef_construction` or per-query `ef` ([Vector search](https://memgraph.com/docs/querying/vector-search)). The only search-breadth control is the number of results asked of `vector_search.search`, so the sweep varies that candidate count over the suite's ef values and keeps the top 10. Every system's HNSW is built with its vendor's defaults (suite rule since 2026-11-11); for Memgraph nothing else can be set.

## Disclosed limits

- In memory, class C durability (above). Write results are compared only within class C.
- Post-filtering: at low selectivity fewer than 10 of the n candidates pass the filter, which shows as lower recall.
- One text analyzer, no stemming.
- Hybrid fusion is computed in the harness; its latency includes both round trips.
