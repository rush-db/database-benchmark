# DuckDB 2.0.1: tuning

**Package:** `duckdb==2.0.1` from PyPI (2026-11-20; a bug-fix release of 2.0), installed in its own virtual environment `.venv-duckdb` (`make setup`) · **Licence:** MIT (`LICENSE` at tag v2.0.1, unchanged since v2.0.0, Stichting DuckDB Foundation); no restriction on publishing benchmark results · **Durability class:** A (to be confirmed at the first smoke run) · **Deployment:** embedded: **no network hop**; one Unix-socket hop between harness and database process (below)

**Version:** 2.0.1 (2026-11-20) is the latest release at least two weeks old (checked 2026-12-02). Re-checked when the run is queued. Extensions (`vss`, `fts`, `json`) are installed from DuckDB's extension repository for that version at first start.

**Status:** smoked at the previous pin on 2026-11-29 (every area ran) and at this pin on 2026-12-02.

## Embedded, and how it is run here

DuckDB is an in-process database: there is no DuckDB server. It is reported in the embedded class with LadybugDB, labelled "embedded: no network hop", and never ranked against client-server systems (CHARTER §2).

The harness also uses `duckdb`, for its exact oracle. So that a version bump of one never moves the other, the measured DuckDB runs in a **worker process** from `.venv-duckdb`, with the pinned package, started by the adapter (`rbench/adapters/_duckdb_worker.py`). The harness sends SQL to it over a Unix socket (pickled request and reply); each adapter connection is its own DuckDB connection (cursor) in that one process, so parallel writers are DuckDB connections, as in an application. That local hop is the only difference from a library call, and the client floor (`SELECT 1` round trip) recorded next to every area measures it. `env.json` records both versions: `package.installed` (the measured DuckDB) and `package.harness_duckdb` (the oracle's).

Limits as for every embedded system (`cli._embedded_scope`): the harness runs in a systemd scope with the database's memory plus the load generator's allowance and the database's cores plus the load generator's; the worker is a child process, in the same scope.

## Settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `memory_limit` | 80% of the memory the process sees | 80% of `DB_MEM` (the database's budget) | The vendor rule applied to the database's share, not the host's | [Configuration](https://duckdb.org/docs/stable/configuration/overview) |
| `threads` | number of cores | `DB_CPUS` | The database's cores | same |
| `hnsw_enable_experimental_persistence` | `false` | `true` (`SET GLOBAL`: a plain `SET` is per connection in 2.0) | Required to create a vss HNSW index in a file-backed database; the vss docs mark this persistence experimental (the index is serialized whole at checkpoint and loaded whole on open; a crash between checkpoints can lose index updates, and WAL recovery for it is not supported) | [vss extension](https://duckdb.org/docs/stable/core_extensions/vss) |

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `FLOAT[d]` column. Exact: `ORDER BY array_cosine_distance(embedding, $q) LIMIT k` (full scan). HNSW: `CREATE INDEX ... USING HNSW (embedding) WITH (metric = 'cosine')` after the load, vss defaults (`M` 16, `ef_construction` 128), `hnsw_ef_search` swept (default 64). vss is an experimental extension: the series is labelled preview. Exact on an indexed table writes the distance as `<distance> + 0`, which the HNSW rewrite does not match, so the plan is a full scan; a plan check records it | built-in (exact), preview (vss) |
| Filtering | `WHERE` + distance sort. The vss index answers a top-k scan; with a `WHERE` clause the planner decides, and the plan check records per query shape whether `HNSW_INDEX_SCAN` was kept (post-filtering if it was). "Indexed" series add ART indexes on the payload columns | built-in |
| Text | `fts` extension: `PRAGMA create_fts_index(...)` over `title` and `body` after the load (defaults: `porter` stemmer, English stop words, so there is one analyzer series), `match_bm25` | extension |
| Hybrid | No built-in fusion: RRF and DBSF in the harness from a BM25 leg and an exact vector leg | client-side |
| Schema | Typed tables: `information_schema.columns`. Documents: one `JSON` column; `json_group_structure(doc)` reports the merged structure (a key whose types conflict is reported as `JSON`, i.e. mixed) | built-in |
| Schema (series 2-6) | Enforcement: column types (a value that does not cast fails with `ConversionException`), `NOT NULL`, `UNIQUE` / `PRIMARY KEY` (ART) and `REFERENCES` (`ConstraintException`) ([Constraints](https://github.com/duckdb/duckdb-web/blob/main/docs/2.0/sql/constraints.md)). Valid rows load through Arrow. Describe: `duckdb_columns()`, `duckdb_constraints()`, `duckdb_indexes()`, 3 round trips ([Metadata Functions](https://github.com/duckdb/duckdb-web/blob/main/docs/2.0/sql/meta/duckdb_table_functions.md)). Changes ([ALTER TABLE](https://github.com/duckdb/duckdb-web/blob/main/docs/2.0/sql/statements/alter_table.md)): `SET DATA TYPE VARCHAR USING ...`, `RENAME COLUMN`, `ADD COLUMN ... DEFAULT` then `SET NOT NULL`. DuckDB 2.0 refuses these (except `ADD COLUMN`) on a table that has a `CREATE INDEX` index, and documents "drop the index, alter the table, and then recreate the index": done in one transaction, the rebuild included in the change time. Index: `CREATE INDEX` (ART, returns when built), usable once listed in `duckdb_indexes()` ([Indexes](https://github.com/duckdb/duckdb-web/blob/main/docs/2.0/sql/indexes.md)); the planner uses an ART only for very selective predicates. Probes: a second connection (cursor) in the worker | built-in |
| Write | Nested JSON: rows of a `JSON` column, inserted through Arrow. CSV: `COPY t FROM 'file' (HEADER)` in the database process. Rows: Arrow inserts per batch (the documented bulk route, over `executemany`); a single-row commit is one `INSERT` | built-in |
| Aggregations | SQL `GROUP BY`; `count(DISTINCT ...)` is exact | built-in |
| Traversals | Node and edge tables (both directions for an undirected graph, an index on `src`); recursive CTEs for neighbourhoods, filtered neighbourhoods and shortest-path length. The DuckPGQ community extension is checked at the first smoke run on 2.0.0 and added as a series if it loads | emulated |
