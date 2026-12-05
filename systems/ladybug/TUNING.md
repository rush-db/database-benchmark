# LadybugDB 0.23.1: tuning

**Package:** `ladybug==0.23.1` from PyPI (the official Python package, release v0.23.1, 2026-11-29, the newest release at least two weeks old on 2026-12-16) · **Licence:** MIT · **Durability class:** A · **Deployment:** embedded, in-process: **no network hop**

**Upgrade from 0.22.3 (2026-12-02).** Read against the [v0.23.0](https://github.com/LadybugDB/ladybug/releases/tag/v0.23.0) and v0.23.1 release notes: Python 3.10 is no longer supported (the suite uses 3.12); `debug_enable_multi_writes` is renamed `enable_multi_writes` and is on by default (above); WAL fixes (a checksum-setting mismatch now throws instead of dropping the WAL; a torn WAL tail throws instead of crashing); a COPY commits only once its checkpoint can run; MVCC versions are reclaimed in in-memory databases. The docs below were read at 0.22.3.

Docs read: [docs.ladybugdb.com](https://docs.ladybugdb.com/), source `LadybugDB/ladybug-docs` at commit `2a9f439` (2026-10-16; the docs repository has no release tags). Source read for durability: `LadybugDB/ladybug` at tag `v0.22.3`.

## Embedded, not client-server, and why

Ladybug is an embedded database: "a library you embed inside an application process and run as part of this application process, rather than as a separate process" ([Connections & Concurrency](https://docs.ladybugdb.com/concurrency)); "Ladybug does not require installing any external dependencies or managing it as a DBMS server" ([Overview](https://docs.ladybugdb.com/)). We looked for a server it ships itself, as every other system here runs one in a container:

| Candidate | Finding (2026-11-21) | Used |
|---|---|---|
| [`LadybugDB/api-server`](https://github.com/LadybugDB/api-server) (REST, Express.js), the server the concurrency page points to | Pins `lbug` 0.14.3 (`package.json`; GHCR tags `latest` and `0.14.3`), eight minor releases behind 0.22.3; last changes are dependency bumps. The same page warns that "there are potential performance implications of executing queries via a REST API server, because the HTTP protocol involves passing query results as JSON" and that embedding is faster | no: it cannot run the current release |
| [`LadybugDB/bolt4rs`](https://github.com/LadybugDB/bolt4rs) `server/` (Bolt) | `bolt4rs-server` 0.1.0, behind `unstable-bolt-protocol-impl-v2` feature flags, no releases, no licence file, not mentioned in the docs | no: not a released server |
| [`LadybugDB/ladybug-adbc-python`](https://github.com/LadybugDB/ladybug-adbc-python) (Arrow Flight) | A demo server with no licence file, not mentioned in the docs | no |

So Ladybug runs **in-process**, through its documented embedding (`ladybug.Database` and `ladybug.Connection`). Every request is a function call inside the harness process: there is no network, no serialization to a wire format and no server process. That is a real advantage on latency, so Ladybug is labelled **"embedded: no network hop"** in every table and chart (`system.label`, `env.json` and `summary.json` carry `deployment: embedded`) and is reported in its own **embedded class**, never ranked directly against the client-server systems (CHARTER §2).

## Resources

The harness process takes the database's place (CHARTER §2), because the database lives in it:

- `rbench` re-executes itself in a systemd scope with `MemoryMax` = `DB_MEM` + 4 GiB for the load generator (`RBENCH_EMBEDDED_HARNESS_MEM`), no swap, and `AllowedCPUs` = `DB_CPUSET` + `LOADGEN_CPUSET` (`rbench/cli.py`, `_embedded_scope`). The load generator shares the process and its cores with the engine, which a client-server system does not have to do.
- The engine's execution threads are `DB_CPUS` (`max_num_threads`), as every container's CPU set is.
- No container to sample: resource columns (CPU, memory, I/O from cgroups) are empty for Ladybug.

## Durability

Class A. A commit returns only after its WAL record is fsynced: `Transaction::commit` → `WAL::logCommittedWAL` → `waitForDurabilityNoLock`, a group commit that waits for `fsync` of the WAL file (`src/storage/wal/wal.cpp` lines 41-53 and 273-311 at v0.22.3). The docs: "once you commit a transaction successfully, all your changes will persist even if" the system crashes ([Transactions](https://docs.ladybugdb.com/cypher/transaction)). The database is on disk (`.embedded/ladybug/bench.lbdb`, the same SSD as the containers' volumes), not in-memory mode.

## Settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `buffer_pool_size` (`Database`) | 80% of the available memory | 80% of `DB_MEM` (9.6 GiB at 12g); `LADYBUG_BUFFER_POOL_SIZE` overrides | The vendor's 80% rule, applied to the database's budget instead of the host's memory, as Memgraph's 90% rule is applied to its container | [CLI](https://docs.ladybugdb.com/client-apis/cli), [Ladybug Explorer](https://docs.ladybugdb.com/visualization/lbug-explorer) ("a maximum buffer pool size of 80% of the available memory") |
| `max_num_threads` (`Database`) | the system's maximum threads | `DB_CPUS` (8) | Match execution threads to the database's CPU set | [Configuration](https://docs.ladybugdb.com/cypher/configuration) (`THREADS`) |

Everything else is at its default: compression on, auto-checkpoint at a 16 MiB WAL, checksums on, the default hash primary-key index, and `enable_multi_writes` at its default (off until 0.22.x as `debug_enable_multi_writes`; renamed and on by default since 0.23.0). The adapter still runs one write transaction at a time on one lock (below); whether the concurrent-writer series should drop that lock under the new default is re-checked at the dev run. The `RBENCH_PROFILE=defaults` series runs with neither setting changed.

Extensions are the official `vector` and `fts`, installed from the official extension server (`INSTALL vector; INSTALL fts`) and loaded on each connection ([Extensions](https://docs.ladybugdb.com/extensions)); their SHA-256 is recorded in `env.json` (`engine`): on 2026-11-21 `vector` `23da57e805fe…` and `fts` `8fcc16c1f26d…` (extension ABI directory `0.22.0`).

**Client encoding (CHARTER §12):** no wire. Bulk data goes in as Arrow tables (`COPY <table> FROM $df`, the documented in-process import, [Copy from dataframes](https://docs.ladybugdb.com/import/copy-from-dataframe)); vectors as Arrow `fixed_size_list<float32>` columns; query vectors as Python float lists in a parameter (the documented form, [Vector search](https://docs.ladybugdb.com/extensions/vector)). The no-op floor is `RETURN 1` through `Connection.execute`.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | Node table `bench(doc_id INT64 PRIMARY KEY, payload columns, embedding FLOAT[d])`, loaded by `COPY FROM` Arrow tables of 20,480 rows when the load finishes (see Write). HNSW from the `vector` extension, `CALL CREATE_VECTOR_INDEX(table, index, 'embedding', metric := 'cosine')` after the load, at the index defaults (`mu` 30, `ml` 60, `pu` 0.05, `efc` 200). Query: `CALL QUERY_VECTOR_INDEX(table, index, $q, k, efs := …)`; the sweep is `efs`, the documented search breadth. Exact: `ORDER BY array_cosine_similarity(embedding, $q)` over a `MATCH` | extension (exact: built-in) |
| Filtering | Pre-filter on a projected graph, the documented route for filtered vector search: `CALL PROJECT_GRAPH(name, {table: '<filter>'}, [])`, then `QUERY_VECTOR_INDEX(name, …)`. The projected graph belongs to the connection and is created once per filter, before the timed queries. Pure filter reads: `MATCH … WHERE … RETURN doc_id`. **No secondary property indexes exist** (only the primary-key index and automatic zone maps, [Indexes](https://docs.ladybugdb.com/cypher/indexes)), so the "indexed" series are **not supported**; the "no payload index" series run | extension / built-in; indexed: not supported |
| Text | `fts` extension: `CALL CREATE_FTS_INDEX(table, index, ['title', 'body'])` after the load, defaults (Snowball `english` stemmer, built-in English stop words); `CALL QUERY_FTS_INDEX(…, $q, TOP := k)`, BM25 with `k1` 1.2 and `b` 0.75. The default analyzer already stems English, so there is no separate "english" series | extension |
| Hybrid | Client-side: the harness fuses the FTS leg and the vector leg (RRF and DBSF). Ladybug has no built-in fusion | client-side |
| Schema | `CALL show_tables()` and `CALL table_info(<table>)` per node table, the catalog. Schema-first: the first batch of documents declares the table (column types from Arrow's inference), a field first seen later is added with `ALTER TABLE … ADD`, and a value of another type than its column's (a drifting feed) is cast to the declared type, so the catalog reports one type per field. Every table needs a primary key; document tables get `_rid SERIAL PRIMARY KEY`, which the catalog lists | built-in; drift handling: client-side |
| Schema (series 2-6) | Enforcement: `CREATE NODE TABLE` with typed columns and the key as `PRIMARY KEY`; a value that does not cast to its column's type fails ("Conversion exception: Cast failed") and a duplicate key fails ("… violates the uniqueness constraint of the primary key column"), both mapped to a rejection. Required and unique on other columns: **not supported**, a column takes a type and `DEFAULT` only and only the primary key is unique (`NOT NULL` and `UNIQUE(...)` are parse errors) ([Create table](https://docs.ladybugdb.com/cypher/data-definition/create-table)). Relations: `CREATE REL TABLE <name>(FROM <source> TO <target>)`. Clean describe: `show_tables()`, `table_info()` per node table (type, primary key), `show_connection()` per relationship table and `SHOW_INDEXES()`. Changes: type change by `ALTER TABLE … ADD` a new column, one `SET … = CAST(…)`, `DROP` and `RENAME` (no type change in place); rename by `ALTER TABLE … RENAME`; the new field by `ALTER TABLE … ADD tier STRING DEFAULT 'basic'`, which fills stored rows and later writes ([Alter](https://docs.ladybugdb.com/cypher/data-definition/alter)). Index: **not supported**, only primary-key HASH or ART indexes exist and ART "does not currently provide secondary indexes" ([art_index.md, v0.22.3](https://github.com/LadybugDB/ladybug/blob/v0.22.3/docs/art_index.md)); 0.22.3 accepts `CREATE ART INDEX` on another column and plans it as a primary-key scan, outside that documented scope, so it is not used | type, describe, rename, add field: built-in; type change: emulated; required, unique, index: not supported |
| Write | Nested JSON: one `Customer` row per document, scalar fields as typed columns and `orders` as a `STRUCT(order_id, status, items STRUCT(sku, qty, price)[])[]` column ([Data types](https://docs.ladybugdb.com/cypher/data-types)), one `UNWIND $rows AS r CREATE (…)` per batch. CSV: `COPY trips FROM '<file>' (HEADER=true)`, the bulk route. Schema-first rows: `CREATE NODE TABLE`, then one `UNWIND $rows … CREATE` per batch; single-record commits: `CREATE`, one transaction each. The docs give `COPY FROM` for bulk loads and `CREATE` for smaller additions ([Import](https://docs.ladybugdb.com/import)); a `COPY` per 500- or 1,000-row batch keeps buffer pool memory for each call (a probe: a dev-scale aggregation load filled the pool about a third of the way through, while `UNWIND … CREATE` stayed flat), so batches use `CREATE` and whole data sets use `COPY`. Vectors and documents arrive in batches and are loaded with `COPY` when the load finishes, inside the timed load, in slices of 20,480 rows (ten 2,048-row node groups): one `COPY` of 100,000 × 1536-d vectors needed more buffer pool for its post-commit checkpoint than the pool held, while 20,480-row slices of the same data finished within it (probe). Only one write transaction runs at a time and a second is refused, not queued ([Transactions](https://docs.ladybugdb.com/cypher/transaction)), so concurrent writers (8 and 32) take turns on a process lock | built-in |
| Aggregations | Cypher `count(*)`, `sum`, `avg`, `min`, `max`, `count(DISTINCT …)` | built-in |
| Traversals | `CREATE NODE TABLE Person(node_id INT64 PRIMARY KEY, …)` and `CREATE REL TABLE KNOWS(FROM Person TO Person)`, both loaded by `COPY FROM`. Neighbourhoods: `(s)-[:KNOWS* SHORTEST 1..h]-(m)`, each reachable node once at its shortest depth (the docs recommend `SHORTEST` "if paths are not needed", [Differences from Neo4j](https://docs.ladybugdb.com/cypher/difference)); shortest path: `* SHORTEST 1..6`, `length(e)`. Edges stored once, traversed in both directions | built-in |

Cold start (`RBENCH_COLD`) is **not supported**: there is no server process to restart.

## Vector series

| Series | Build | Sweep |
|---|---|---|
| `exact` | none (`array_cosine_similarity` over a scan) | — |
| `hnsw (index defaults: mu 30, ml 60, efc 200)` | `CREATE_VECTOR_INDEX` defaults | `efs` over the suite's ef values |

## Disclosed limits

- **Embedded class.** No network hop and no server process; the load generator shares the process. Latencies are not comparable with the client-server systems' and are never ranked against them.
- No secondary property indexes: the "indexed" filtering series are not supported.
- One write transaction at a time: concurrent writers serialize.
- **The `algo` extension is not used, and is listed as not supported.** No series needs it (traversals use Cypher `SHORTEST`, and filtered vector search uses `PROJECT_GRAPH`). On 0.22.3, `INSTALL algo` succeeds but `LOAD` fails because its shipped library needs `libnetworkit.so`. Projected graphs for filtered vector search work without it.
  - **TUNING (vendor reply, [LadybugDB/ladybug#1675](https://github.com/LadybugDB/ladybug/issues/1675), adsharma, 2026-11-21):** "https://github.com/LadybugDB/ladybug-adbc-rs/blob/main/.github/workflows/docker-publish.yml has the recipe to get it to work. It's a part of icebug." The issue was closed as completed with no linked change.
  - The recipe is not adopted, because it is not an official, pinned, reproducible route (read 2026-11-23):
    - It is the image-publish workflow of a different project (`ladybug-adbc-rs`, on `main`), and it does not mention the `algo` extension.
    - It installs `apache-arrow-apt-source-latest-noble.deb`, unversioned apt packages and the `stable` Rust toolchain, and pins its actions by major tag.
    - `libnetworkit.so` comes from `scripts/download-icebug.sh`, whose source and version we could not read (HTTP 503).
    - Ladybug's documentation does not describe it: the docs list `algo` as an official extension installed with `INSTALL algo`, and the Icebug page covers only the icebug storage formats.
  - It stays not supported until an official `algo` build loads on a stable release.
- No cold-start series.
- Filtered HNSW at very low selectivity reaches a recall ceiling: with about a hundred matching vectors of 100,000 (tenant 0.1%, dbpedia 1536-d), `QUERY_VECTOR_INDEX` on the projected graph returns 10 rows, but recall@10 stays well below the target whatever `efs` is, while the exact pre-filter (`MATCH … WHERE`, `array_cosine_similarity`) is exact. On random low-dimensional data the same route comes close to the target. Shown as measured; to be asked in the vendor packet at publication. TODO (greenfield smokes): re-measure and cite the values from that run's results directory.
  - **TUNING (vendor reply, [#1677](https://github.com/LadybugDB/ladybug/issues/1677), adsharma, 2026-11-21):** pointed to the vector extension's [search modes](https://github.com/LadybugDB/extensions/tree/main/vector#search-modes).
  - The README says `search_type` defaults to `auto`, and "filtered queries automatically use the NaviX adaptive-local heuristic". `adaptive_g` "uses global selectivity thresholds to choose between blind, directed, and one-hop filtered search", and `naive` / `use_knn := true` run "exact brute-force search".
  - **No mode is documented for selective filters.** The README recommends none, and the official docs (`extensions/vector`, last updated 2026-10-16) do not mention `search_type` at all. So the filtered series keep the default `auto`, which is already the NaviX adaptive-local route the README describes for filtered queries (default since extensions commit 42ab9ae, 2026-06-08, before 0.22.0).
  - The exact brute-force mode is what the exact series already measures, with `MATCH … WHERE` and `array_cosine_similarity`.
  - The named-argument form (`search_type := 'navix'`) is from the extension's own tests (`vector/test/test_files/filter.test`). It is not used.
- A `COPY FROM` of a small batch into a non-empty table holds buffer-pool memory that is not released, so batched writes use `UNWIND … CREATE`.
  - **TUNING (vendor reply, [#1676](https://github.com/LadybugDB/ladybug/issues/1676), adsharma, 2026-11-21):** "Is it possible to test main? Many fixes have gone in."
  - The suite pins stable releases only (CHARTER §1), so the pin stayed `ladybug==0.22.3`, the latest on PyPI and GitHub then (2026-11-06; checked 2026-11-23); its notes did not mention COPY memory. The pin is now `ladybug==0.23.1` (2026-12-02); its COPY memory is re-checked at the dev run.
  - When the next stable release ships, the pin moves to it, and the small-batch COPY slices are re-tested before the `UNWIND … CREATE` workaround is dropped.

## Vendor review

Not reviewed yet.
