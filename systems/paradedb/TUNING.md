# PostgreSQL 18 + ParadeDB pg_search 0.27.0: tuning

**Image:** `paradedb/paradedb:0.27.1-pg18` (2026-11-24), digest in `digests.lock`; compose.yml runs it by that digest. 0.27.1 is a patch release of 0.27: lower memory for termset queries, aggregate fixes and vector-index build progress reporting; the standalone `paradedb.aggregate` function is removed (the suite does not call it). The 0.27.0 changelog's note that vector indexes must be rebuilt on 0.27.0 does not apply: every series builds its index on an empty stack. · **Licence:** AGPL-3.0 · **Durability class:** A

## Version

Pinned to 0.27.0, the current stable release: tag `v0.27.0` at `457a0d684aa5`, released 2026-11-19 ([release](https://github.com/paradedb/paradedb/releases/tag/v0.27.0)).

**TUNING (vendor reply, [discussion #7611](https://github.com/paradedb/paradedb/discussions/7611), 2026-11-21).** The maintainer (philippemnoel) answered our question about exact top-k on 0.26.8: "You're using a much outdated version of vector search in `pg_search`. I'd recommend upgrading to `v0.27.0` and rerunning your tests, as your results will change significantly." So the pin moves from 0.26.8 to 0.27.0, and the vector, filtering and hybrid sources below are re-read at the `v0.27.0` tag:
- `docs/reference/vector/{overview,querying,tuning}.mdx`
- `docs/reference/indexing/indexing-vectors.mdx`
- `docs/reference/filtering/indexed.mdx`
- `docs/reference/configuration.mdx`
- `docs/reference/sql-functions.mdx`
- `pg_search` `common/src/gucs.rs`, and `pg_search/src/api/admin.rs` (`vector_info`)

What changed for the suite:
- `paradedb.vector_cluster_max_probe` is now an integer probe budget, "in units of an average cluster's search cost, adjusted for filter selectivity", with range 1–1000000 and default 100. In 0.26.x it was a fraction from 0.000001 to 1.0, with default 0.02.
- `vector_adaptive_probing` is on by default.
- The index options are `target_leaf_size` 400, `replication` 2, `quantization` `[1,1]`, `vector_router_quantization` true and `training_sample_ratio` 0.32. The docs say "We recommend keeping the defaults", so none is set.
- Filtered vector search pushes the filter into the index scan: [Filter-aware vector search](https://www.paradedb.com/blog/filter-aware-vector-search), 2026-11-19.

**Client:** psycopg 3, one connection per adapter, autocommit. Loads use `COPY ... FROM STDIN`.

**Client encoding (CHARTER §12):** ParadeDB "uses pgvector's vector types" ([Indexing vectors](https://docs.paradedb.com/documentation/indexing/indexing-vectors)), so the adapter uses pgvector-python like the pgvector system:
- `register_vector`;
- numpy float32 query vectors, sent in binary;
- binary `COPY` for loads ([pgvector-python](https://github.com/pgvector/pgvector-python#psycopg-3)).

This is the BM25 column for PostgreSQL, and since 0.27.0 it is also the column for ParadeDB's filter-aware vector search. It takes part in vector, filtering, text and hybrid search. Schema, write, aggregation and traversal results for PostgreSQL are in `systems/pgvector`, as is pgvector's own filtering.

## Settings changed from the shipped defaults

The image tunes itself on first start from the CPU and memory it detects (`PDB_TUNE`, on by default), using the formulas in the table. The formulas are unchanged in 0.27.0 (`docker/bootstrap.sh`, `docs/operate/performance-tuning/overview.mdx` at the tag).

`compose.yml` pins the values those formulas give for the suite's 32 GB / 8-core container, so a run does not depend on what a container detects. `compose.defaults.yml` runs the image's own command, i.e. the auto-tuning for whatever the container has. Durability settings are left at their defaults.

| Setting | PostgreSQL default | Benchmark value | ParadeDB formula | Source |
|---|---|---|---|---|
| `shared_buffers` | 128MB | 8GB | 25% of RAM, capped at 16 GB | [How to Tune ParadeDB: Docker](https://docs.paradedb.com/operate/performance-tuning/overview), [Read Throughput](https://docs.paradedb.com/operate/performance-tuning/reads) |
| `effective_cache_size` | 4GB | 24GB | 75% of RAM | same |
| `maintenance_work_mem` | 64MB | 2GB | RAM / 16, capped at 2 GB | same; [Index Creation](https://docs.paradedb.com/operate/performance-tuning/create-index) |
| `work_mem` | 4MB | 81MB | (RAM − shared_buffers) / (3 × max_connections), at least 15 MB | same; [Write Throughput](https://docs.paradedb.com/operate/performance-tuning/writes) |
| `max_parallel_workers` | 8 | 40 | CPUs × 5 | same |
| `max_worker_processes` | 8 | 48 | max_parallel_workers + 8 | same |
| `max_parallel_workers_per_gather` | 2 | 4 | CPUs / 2 | same |
| `max_parallel_maintenance_workers` | 2 | 4 | CPUs / 2, between 2 and 8 | same |
| `max_wal_size` | 1GB | 16GB | Fewer checkpoints during the bulk loads (10M rows at full scale); ParadeDB's tuning pages give no value, so the PostgreSQL guidance applies, as for pgvector and AGE (added 2026-12-02) | [PostgreSQL 18: Populating a Database](https://www.postgresql.org/docs/18/populate.html#POPULATE-MAX-WAL-SIZE) |
| container `shm_size` | 64MB | 2GB | Parallel workers use `/dev/shm` | [postgres image: Caveats](https://hub.docker.com/_/postgres) |

The memory values can be overridden from the environment for smoke runs on small hosts: `PG_SHARED_BUFFERS`, `PG_EFFECTIVE_CACHE_SIZE`, `PG_MAINTENANCE_WORK_MEM` and `PG_WORK_MEM`.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | Three series (below). Each query is `ORDER BY embedding <=> q, doc_id LIMIT k`; `doc_id` is the documented tie-breaker. | baseline: extension; both ParadeDB series: preview (beta since 0.25) |
| Filtering | The collection is built with the ParadeDB vector index (the ANN series). The "indexed" pass puts every filtered field in the same ParadeDB index: `tenant`, `price` and `active` as plain columns, `category` as `(category::pdb.literal)`. The docs say "every column you filter on … must also be part of the ParadeDB index", and text `=` and `IN` push down only with the literal tokenizer. The query is `WHERE doc_id @@@ pdb.all() AND <filter>` with plain `=`, `IN`, `<`, `>=` (the docs' pushdown table for int, float and bool columns), with the same `max_probe` sweep. The "no payload index" pass indexes only `doc_id` and the vector, so PostgreSQL rechecks the filter after the scan, which is what the docs say happens. The exact mode is a PostgreSQL scan and sort (`paradedb.enable_custom_scan = off`). Filter-only reads use the same `@@@ pdb.all() AND <filter>` statement. | preview (vector index beta); filter-only: extension |
| Text | One ParadeDB index on `content` (the generated `title || ' ' || body`), built after the load. The query is `content ||| query` (match disjunction: any term) ordered by `pdb.score` (BM25, `k1 = 1.2`, `b = 0.75`). "default" is the default `unicode_words` tokenizer (lower-cased, no stemming); "english" is `unicode_words('stemmer=english')` (Snowball). | extension |
| Hybrid | The single-statement fusion ParadeDB documents. A BM25 leg and a vector leg read one ParadeDB index, each with `LIMIT 40`, and are fused in SQL with the suite's RRF (`k = 60`, rank from 1) and DBSF (mean ± 3σ per leg) definitions, in one round trip. The document collections keep flat vector storage, as on 0.26.x (see limits). | extension; fusion expressed in SQL (see limits) |

The three vector series, in this order:

1. **"exact (PostgreSQL scan, distance sort; no ParadeDB index)"**: the table with no ParadeDB index, answered by pgvector's distance operator over a sequential scan and sort. This is the recall baseline.
   - **TUNING (vendor reply, #7611, apovalov, 2026-11-21):** "I'd use the PostgreSQL scan and distance sort as the recall baseline and keep the flat-index measurement as a separate series."
   - Until 0.26.8 the exact series was the flat-storage index.
2. **"paradedb vector index (beta)"**: ParadeDB's own vector index, `USING paradedb (doc_id, embedding vector_cosine_ops)`, with default build options, built after the load, then `VACUUM ANALYZE`.
   - The query is `WHERE doc_id @@@ pdb.all() ORDER BY embedding <=> q, doc_id LIMIT k`.
   - The sweep is `paradedb.vector_cluster_max_probe` = 10, 20, 50, 100 (default), 200, 500, 1000, 2000, 5000, 20000.
   - A filter scales the budget by 0.1 + 0.9 × selectivity (`gucs.rs` `vector_probe_budget`). The top points let a 0.1% filter still probe widely.
   - It is listed first among the non-exact series, so the filtering area builds its collection with it.
3. **"paradedb index, flat vector storage"**: the same index built with `paradedb.vector_clustering_threshold` above the row count for the `CREATE INDEX`, then reset to 500.
   - The configuration page documents this setting as the "segment document-count threshold at which merged vector storage switches from flat to IVF".
   - It is a separate series, not the baseline (#7611).

Sources at the `v0.27.0` tag:
- [Indexing Vectors](https://github.com/paradedb/paradedb/blob/v0.27.0/docs/reference/indexing/indexing-vectors.mdx)
- [Querying Vectors](https://github.com/paradedb/paradedb/blob/v0.27.0/docs/reference/vector/querying.mdx)
- [Tuning Recall and Latency](https://github.com/paradedb/paradedb/blob/v0.27.0/docs/reference/vector/tuning.mdx)
- [Filtering: indexed](https://github.com/paradedb/paradedb/blob/v0.27.0/docs/reference/filtering/indexed.mdx)
- [Configuration](https://github.com/paradedb/paradedb/blob/v0.27.0/docs/reference/configuration.mdx)
- [SQL functions](https://github.com/paradedb/paradedb/blob/v0.27.0/docs/reference/sql-functions.mdx)

Unchanged from 0.26.x:
- [Create an Index](https://docs.paradedb.com/reference/indexing/create-index)
- [Match](https://docs.paradedb.com/reference/full-text/match)
- [Stemmer](https://docs.paradedb.com/reference/token-filters/stemming)
- [Reciprocal Rank Fusion](https://docs.paradedb.com/reference/hybrid/rrf)

## Method checks

**TUNING (vendor reply, #7611, apovalov, 2026-11-21).** The checks below come from the community reply to our question, adopted where they hold on 0.27.0. The reply is not from a maintainer, says it is AI-assisted, and was checked on 0.26.8. Each check is recorded as an outcome check of the running series (`Adapter.method_check`), and a failed check marks that series wrong.

- **`paradedb.vector_info(index, 'embedding')` after every index build and again after the `VACUUM` that follows.**
  - The function is documented in `sql-functions.mdx` and returns one row per segment with `vector_format` (`flat` or `ivf`) and `quantized`.
  - The flat series must show every segment `flat` and unquantized.
  - The ANN series must show `ivf` segments; otherwise it would be measuring no ANN index.
  - The reply asked for a check "after loading data and after later batches". The suite builds the index after the load, so no batch reaches the index later; the post-`VACUUM` read covers merges.
- **`EXPLAIN` of the first query of each shape** (collection, exact or not, filter):
  - The ParadeDB routes must show `Exec Method: TopKScanExecState` whenever every filtered field is in the index ("Verifying Pushdown", `querying.mdx`).
  - The exact baseline must show no ParadeDB scan.
  - With filtered fields outside the index, the plan is recorded, not asserted.
- **One statement per query vector.** The reply found a correlated TopK subquery over 25 vectors matched in 1 of 25 cases; the adapter already sends each query vector as its own statement.

## Disclosed limits

- **The 0.26.x findings are void until re-measured on 0.27.0.** On 0.26.x a clustered index was not exact at the widest probe setting, on the smoke vectors and on SciFact. The maintainer expects 0.27.0 to change that.
- **Document collections keep flat vector storage.** On 0.26.x the SciFact vector leg stayed short of exact at the widest probe with clustering and was exact with flat storage (`probes/paradedb-vector-recall.py`), so text and hybrid indexes are built flat; `vector_info` checks it. TODO (greenfield smokes): the first 0.27.0 run also measures the clustered index on SciFact (`probes/paradedb-vector-recall.py`). If the gap has closed, the document collections move to the default clustered index like the other systems.
- **The vector index is beta in ParadeDB (0.25+)**, so it is labelled preview.
- **Fusion has no built-in operator.** The documented route is one SQL statement (CTEs, `row_number()`, `UNION ALL`, `GROUP BY`). The harness reports a working `hybrid_search` as "built-in"; the adapter declares it `emulated`.
- **`key_field` is not passed**: it is deprecated and a no-op since 0.26.
- **Hybrid legs take 40 candidates each**, the suite's rule for every system (`disciplines/hybrid/spec.md`). ParadeDB's RRF page suggests "100 to 200 candidates per branch for a top-10 result" ([RRF](https://www.paradedb.com/docs/reference/hybrid/rrf)). The vendor is asked in review whether it wants a wider-leg series.
- **Leaf size is ambiguous.** The v0.27.0 release notes list "Raise default IVF leaf size to 200" (#6681), while `indexing-vectors.mdx` at the same tag says `target_leaf_size` defaults to 400. The suite sets neither and runs whatever the release builds by default.
