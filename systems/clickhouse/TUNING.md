# ClickHouse 26.11.7.10: tuning

**Image:** `clickhouse/clickhouse-server:26.11.7.10` (digest in `digests.lock`; compose.yml runs it by that digest) · **Licence:** Apache-2.0 (`LICENSE` at tag v26.11.7.10-stable, unchanged since v26.10.2.103-stable); no restriction on publishing benchmark results · **Durability class:** C

**An OLAP engine.** ClickHouse is a column-oriented analytical database, not a search engine or a transactional store. It is measured because applications use it for vector search and filtering over analytical data; read its results with that in mind: no ranked text search, inserts built for large batches, and vector indexes that the docs recommend for "immutable or rarely changed" data.

**Client:** the official `clickhouse-connect` over HTTP (port 8123), Native-format inserts, server-side query parameters for the query vector.

**Client encoding (CHARTER §12):** the official client; inserts in ClickHouse's Native columnar format, the query vector as a typed query parameter (`{q:Array(Float32)}`).

**Version:** 26.11.7.10-stable (2026-12-01), the latest stable release at least two weeks old on 2026-12-16, the planned run date (checked 2026-12-02; re-pinned to the latest stable line when the run is queued).

**Status:** smoked at the previous pin on 2026-11-29 (every area ran) and at this pin on 2026-12-02.

**Upgrade from 26.10.2.103 (2026-12-02).** 26.11.7.10 (2026-12-01) is the newest stable release at least two weeks old on 2026-12-16 (patch releases ship almost daily; the newest one on the day the run is locked is taken). Read against the 26.11 changelog's backward-incompatible changes: none touches a setting this file changes. Two touch routes the suite uses and are checked by the smoke's outcome checks: `hash` and `parallel_hash` are now one join implementation (`parallel_hash` is an alias), and `toStartOfInterval` (`time_bucket`) returns the type of its argument instead of a type chosen by the interval unit. A `vector_similarity` index now rejects `hnsw_max_connections_per_layer` above 512 (the suite uses the default).

## Server settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `CLICKHOUSE_PASSWORD` (image) | default user without a password, network access off | a fixed benchmark password | The image only opens the default user to the network when a password is set; no effect on speed | [Docker image](https://hub.docker.com/r/clickhouse/clickhouse-server) |
| `nofile` ulimit | Docker's | 262144 | The image's documented `docker run` flag | same |

Everything else is as shipped: `max_server_memory_usage` follows the container's cgroup limit, the vector index cache is the default (5 GB in open source), `async_insert` and `fsync_after_insert` are the defaults (see Durability).

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `Array(Float32)` column, `MergeTree ORDER BY doc_id`. Exact: `ORDER BY cosineDistance(embedding, q) LIMIT k` on a table without a vector index. HNSW: a `vector_similarity('hnsw', 'cosineDistance', dims)` skip index at the documented defaults (`bf16` quantization, 32 connections per layer, construction candidate list 128); search breadth `hnsw_candidate_list_size_for_search` (default 256) swept. A full-precision `f32` series is placed separately. The load inserts with `materialize_skip_indexes_on_insert = 0`, then `OPTIMIZE TABLE ... FINAL` merges to one part and builds the index once (one graph per part; the check records the part count). The clock stops after the merge | built-in |
| Filtering | `WHERE` + distance sort; `vector_search_filter_strategy` `auto` (the default, post-filtering on the index's candidates). The documented `prefilter` strategy (filter first, then an exact sort over the matches) is a labelled extra series. "Indexed" series add data-skipping indexes (`set` for int, str and bool, `minmax` for float, granularity 1); without them every filter is a column scan | built-in |
| Text | Not supported: the text index (GA since 26.2) answers token predicates (`hasToken`, `hasAnyTokens`, `hasAllTokens`) but has no relevance score to rank by | not supported |
| Hybrid | Not supported (no ranked text leg) | not supported |
| Schema | Typed tables: `system.columns`. Documents: one `JSON` column per row (GA since 25.3); `distinctJSONPathsAndTypes(doc)` reports every path with every type it holds, so drifting fields keep all their types | built-in |
| Schema (series 2-6) | MergeTree per entity, `ORDER BY` its key. Type: the column type; single writes go as `JSONEachRow`, so the server parses each value and an unparsable one fails the `INSERT`. Required: a `Nullable` column with `CONSTRAINT ... CHECK isNotNull(col)` (checked for every inserted row, [CREATE TABLE: Constraints](https://github.com/ClickHouse/ClickHouse/blob/v26.10.2.103-stable/docs/reference/statements/create/table.mdx)); a non-Nullable column cannot reject, since an omitted or `NULL` value becomes the type default (`input_format_defaults_for_omitted_fields`, `input_format_null_as_default`). Rejections mapped by server error code (469 VIOLATED_CONSTRAINT and the parse codes 6, 27, 53, 70, 72, 117). Unique: **not supported** (no unique constraint; the primary key sorts, ReplacingMergeTree only collapses duplicates in later merges). Describe: `system.columns` (`is_in_primary_key`), `system.data_skipping_indices` (Explicit) and `system.constraints`, 3 round trips; no unique or foreign-key facts exist to report. Changes ([ALTER COLUMN](https://github.com/ClickHouse/ClickHouse/blob/v26.10.2.103-stable/docs/reference/statements/alter/column.mdx)): `MODIFY COLUMN ... Nullable(String)` (a mutation), `RENAME COLUMN` (metadata), `ADD COLUMN ... DEFAULT 'basic'` plus `ADD CONSTRAINT ... CHECK isNotNull` ([ALTER CONSTRAINT](https://github.com/ClickHouse/ClickHouse/blob/v26.10.2.103-stable/docs/reference/statements/alter/constraint.mdx)); each waits until `system.mutations` has no unfinished mutation of the table and raises on `latest_fail_reason` ([system.mutations](https://github.com/ClickHouse/ClickHouse/blob/v26.10.2.103-stable/docs/reference/system-tables/mutations.mdx)). Index: `ADD INDEX ... TYPE set(0)` then `MATERIALIZE INDEX` (a mutation), usable when that mutation is done ([Skipping indexes](https://github.com/ClickHouse/ClickHouse/blob/v26.10.2.103-stable/docs/reference/statements/alter/skipping-index.mdx)) | built-in (unique: not supported) |
| Write | Nested JSON: `JSONEachRow` inserts into a `JSON` column, one insert per batch. CSV: `clickhouse-client ... FORMAT CSVWithNames` inside the server container reading `/bench-data`. Rows: Native-format inserts; a single-row commit is one `INSERT` (ClickHouse is built for large batches; the docs recommend batching or async inserts for small writes) | built-in |
| Aggregations | SQL `GROUP BY`; count distinct is `uniqExact` (`uniq` is approximate). The trips table is sorted by `(vendor, payment, pickup_hour)`, the low-cardinality grouping columns, as the primary-key guide recommends | built-in |
| Traversals | Not supported (no graph model; recursive CTEs exist but the suite does not emulate traversals on an OLAP engine) | not supported |

**Durability:** `fsync_after_insert` is 0 by default: an acknowledged `INSERT` has written its part, but not fsynced it, so an OS crash can lose acknowledged data. Class C. Setting it to 1 is the documented route to class A ("so the data is durable when the INSERT query is acknowledged"); not set, since shipped defaults are measured.
