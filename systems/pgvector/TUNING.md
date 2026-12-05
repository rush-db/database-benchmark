# PostgreSQL 18 + pgvector 0.8.7: tuning

**Image:** `pgvector/pgvector:0.8.7-pg18-trixie` (digest in `digests.lock`) · **Licence:** PostgreSQL · **Durability class:** A

**Client:** psycopg 3, one connection per adapter, autocommit (each statement is its own transaction). Bulk loads use `COPY ... FROM STDIN`.

**Client encoding (CHARTER §12):** pgvector-python's psycopg 3 support (`register_vector`), the client pgvector documents ([pgvector-python, Psycopg 3](https://github.com/pgvector/pgvector-python#psycopg-3)): query vectors are numpy float32 arrays sent in pgvector's binary format, and loads use binary `COPY ... WITH (FORMAT BINARY)` with `set_types([..., 'vector', ...])` as in its [bulk loading example](https://github.com/pgvector/pgvector-python/blob/master/examples/loading/example.py). Until 2026-11-19 vectors went as text literals (`'[0.1,...]'`).

## Settings changed from the shipped defaults

Sized for the suite's 32 GB / 8-core container. Durability settings (`fsync`, `synchronous_commit`, `full_page_writes`, `wal_sync_method`) are left at their defaults.

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `shared_buffers` | 128MB | 8GB | 25% of RAM | [PostgreSQL wiki: Tuning Your PostgreSQL Server](https://wiki.postgresql.org/wiki/Tuning_Your_PostgreSQL_Server) |
| `effective_cache_size` | 4GB | 24GB | 75% of RAM ("aggressive but still reasonable") | same |
| `maintenance_work_mem` | 64MB | 8GB | HNSW builds are much faster when the graph fits in `maintenance_work_mem`; the README's example value | [pgvector README: Index Build Time](https://github.com/pgvector/pgvector/blob/v0.8.7/README.md#index-build-time) |
| `max_parallel_maintenance_workers` | 2 | 7 | Parallel HNSW/IVFFlat builds, "7 plus leader" for 8 cores | same |
| `max_parallel_workers_per_gather` | 2 | 4 | CPUs / 2 | [ParadeDB: Read Throughput](https://docs.paradedb.com/operate/performance-tuning/reads) (the same Postgres rule of thumb) |
| `work_mem` | 4MB | 80MB | (RAM − shared_buffers) / (3 × max_connections) = 24 GB / 300 | [ParadeDB: Write Throughput](https://docs.paradedb.com/operate/performance-tuning/writes) (pgvector's README gives no value) |
| `max_wal_size` | 1GB | 16GB | Fewer checkpoints during bulk loads | [PostgreSQL 18: Populating a Database](https://www.postgresql.org/docs/18/populate.html#POPULATE-MAX-WAL-SIZE) |
| container `shm_size` | 64MB | 9GB | Parallel query workers, and parallel HNSW builds (the graph lives in dynamic shared memory up to `maintenance_work_mem`), use POSIX shared memory in `/dev/shm`; it must exceed `maintenance_work_mem` | [postgres image: Caveats](https://hub.docker.com/_/postgres) |

At full scale (999,000 × 1536), an HNSW graph larger than `maintenance_work_mem` (8 GB) makes the build "take significantly longer" after the server notice "hnsw graph no longer fits into maintenance_work_mem" ([pgvector README: Index Build Time](https://github.com/pgvector/pgvector#index-build-time)). The adapter records that notice on the series' load row (`build_info.build_notice`), so the first full load shows whether it happens; `shared_buffers` (8 GB) leaves room to raise it to about 12 GB if it does (a re-run on the same terms, listed here).

The memory values are environment-overridable (`PG_SHARED_BUFFERS`, `PG_EFFECTIVE_CACHE_SIZE`, `PG_VECTOR_MAINTENANCE_WORK_MEM`, `PG_VECTOR_SHM_SIZE`, `PG_WORK_MEM`) for smoke runs on small hosts; published runs use the values above. `compose.defaults.yml` runs the image's own command with none of them.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `vector(N)` column, `COPY` load, index built after the load. Series: exact (no vector index, sequential scan and sort), `hnsw` (`m = 16`, `ef_construction = 64`, pgvector's defaults, sweep `hnsw.ef_search`), `hnsw (halfvec index)` (the same index over `embedding::halfvec(n)` with `halfvec_cosine_ops`, queries cast the same way: README "Half-Precision Indexing", and "Use the `halfvec` type … for a smaller working set" under Performance; quantized, placed separately), `ivfflat` (`lists` = rows / 1000 up to 1M rows, `sqrt(rows)` above; sweep `ivfflat.probes`). Operators `<=>` / `<->` / `<#>` with the matching opclass | extension |
| Filtering | Typed payload columns and a plain `WHERE`. "indexed" adds a B-tree per payload column after the load. The ANN point is the HNSW series' last point, `hnsw.iterative_scan = relaxed_order` with a materialized CTE re-sort, as the README recommends for filtered queries. Exact mode sets `enable_indexscan = off` | extension |
| Text | `tsvector` generated column over `title || ' ' || body`, GIN index after the load, terms OR-ed and ranked with `ts_rank`. Scoring is `ts_rank`, **not BM25**. "default" uses the `simple` configuration (lower-casing, no stemming or stop words: the closest match to other systems' defaults; the server's own `default_text_search_config` is `english`), "english" uses `english` | built-in |
| Hybrid | Client-side RRF and DBSF in the harness from `ts_rank` and HNSW (default `hnsw.ef_search = 40`) legs; latency includes both round trips | client-side |
| Schema | `information_schema.columns`, plus one `jsonb_each` / `jsonb_typeof` scan per JSONB column (PostgreSQL keeps no catalog of JSONB keys) | emulated |
| Schema (series 2-6) | Enforcement: column types, `NOT NULL`, `UNIQUE`, `PRIMARY KEY` and inline `REFERENCES` ([Constraints](https://www.postgresql.org/docs/18/ddl-constraints.html)); a refused write is SQLSTATE class 23 or 22P02 / 42804 ([Error Codes](https://www.postgresql.org/docs/18/errcodes-appendix.html)). Valid rows load by `COPY`, one per batch ([Populating a Database](https://www.postgresql.org/docs/18/populate.html)). Describe: `information_schema.columns`, `pg_constraint` and `pg_index` (indexes backing no constraint), 3 round trips ([pg_constraint](https://www.postgresql.org/docs/18/catalog-pg-constraint.html), [pg_index](https://www.postgresql.org/docs/18/catalog-pg-index.html)). Changes ([ALTER TABLE](https://www.postgresql.org/docs/18/sql-altertable.html)): `ALTER COLUMN ... TYPE text USING ...` (rewrites the table under ACCESS EXCLUSIVE; the probes show the block), `RENAME COLUMN`, `ADD COLUMN ... NOT NULL DEFAULT 'basic'` (no rewrite since PG 11). Index: `CREATE INDEX CONCURRENTLY`, usable when `pg_index.indisvalid` and `indisready` ([Building Indexes Concurrently](https://www.postgresql.org/docs/18/sql-createindex.html#SQL-CREATEINDEX-CONCURRENTLY)) | built-in |
| Write | Nested JSON as **JSONB documents**: one `jsonb` row per customer, orders and items stay nested, one `COPY` per batch. CSV through `COPY ... FROM STDIN (FORMAT csv, HEADER)`, the host file streamed by psycopg. Schema-first rows: typed table, multi-row `executemany` in one transaction per batch; single-record commits are one autocommit `INSERT` each | built-in |
| Aggregations | `GROUP BY` with `count`, `sum`, `avg`, `min`, `max`, `count(DISTINCT ...)` | built-in |
| Traversals | Nodes and edges tables (each undirected edge stored both ways, primary key `(src, dst)`), `WITH RECURSIVE` breadth-first expansion; shortest path takes the first level that reaches the target (`LIMIT 1` stops the recursion) | emulated |

**Quantized series (METHOD.md §4):** the `halfvec` expression index (f16) and binary quantization: an HNSW index on `binary_quantize(embedding)::bit(d)` with `bit_hamming_ops`, queried by Hamming distance (`<~>`) for the `ef_search` nearest candidates and re-ranked by cosine distance, as the README's "Binary Quantization" section shows ([README at v0.8.7](https://github.com/pgvector/pgvector/blob/v0.8.7/README.md)).

## Nested JSON: JSONB vs normalised tables

The suite plan names two Postgres modellings for nested JSON: JSONB documents and normalised tables (`customers`, `orders`, `items` with foreign keys). The adapter implements JSONB, the one that loads drifting documents without a schema change. Normalised tables are not run; the drift set (an id that turns from a number into a string, renamed fields) would need a migration per change.

## Disclosed limits

- The README also recommends binary quantization with re-ranking "to keep indexes in-memory at scale" and inner product for normalized vectors such as OpenAI embeddings ("use inner product for best performance"). Neither is a series yet: the suite's metric is cosine for every system (the order of results is the same for unit vectors), and binary quantization needs a two-step re-rank query.
- Text scoring is `ts_rank`, which has no inverse document frequency; it is not BM25. ParadeDB (`systems/paradedb`) is the BM25 column for PostgreSQL.
- The filtering area runs one ANN configuration per system; for pgvector it is HNSW with `iterative_scan = relaxed_order`. HNSW without iterative scans (pgvector's default, `off`) is not measured under filters.
- With a selective filter the planner may skip the HNSW index and answer exactly from a B-tree or sequential scan; that choice is PostgreSQL's and is what the "filter strategy" label describes.
