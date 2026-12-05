# PostgreSQL 18 + Apache AGE 1.8.0: tuning

**Image:** `apache/age:release_PG18_1.8.0` (digest in `digests.lock`) · **Licence:** Apache-2.0 · **Durability class:** A

**Client:** psycopg 3, one connection per adapter, autocommit; every session runs `LOAD 'age'` and puts `ag_catalog` on the `search_path`, as the [setup guide](https://age.apache.org/age-manual/master/intro/setup.html#post-installation-setup) says.

**Client encoding (CHARTER §12):** psycopg 3; AGE takes part in no vector area, so no vector encoding applies.

This is the Cypher column for PostgreSQL: it takes part in traversals only. The other areas for PostgreSQL are in `systems/pgvector`, whose recursive-CTE traversals are the emulated alternative on the same engine.

## Settings changed from the shipped defaults

Apache AGE publishes no server tuning guide; the PostgreSQL settings follow the PostgreSQL wiki for a 32 GB / 8-core container. Durability settings are left at their defaults. `shared_preload_libraries = age` is the image's own command.

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `shared_buffers` | 128MB | 8GB | 25% of RAM | [PostgreSQL wiki: Tuning Your PostgreSQL Server](https://wiki.postgresql.org/wiki/Tuning_Your_PostgreSQL_Server) |
| `effective_cache_size` | 4GB | 24GB | 75% of RAM | same |
| `maintenance_work_mem` | 64MB | 2GB | GIN index build over vertex properties | [PostgreSQL 18: Resource Consumption](https://www.postgresql.org/docs/18/runtime-config-resource.html#GUC-MAINTENANCE-WORK-MEM) |
| `work_mem` | 4MB | 80MB | (RAM − shared_buffers) / (3 × max_connections), as for the other PostgreSQL columns | [ParadeDB: Write Throughput](https://docs.paradedb.com/operate/performance-tuning/writes) (formula) |
| `max_parallel_maintenance_workers` | 2 | 4 | CPUs / 2 | [PostgreSQL 18: Resource Consumption](https://www.postgresql.org/docs/18/runtime-config-resource.html) |
| `max_parallel_workers_per_gather` | 2 | 4 | CPUs / 2 | same |
| `max_wal_size` | 1GB | 16GB | Fewer checkpoints during the bulk load | [PostgreSQL 18: Populating a Database](https://www.postgresql.org/docs/18/populate.html#POPULATE-MAX-WAL-SIZE) |
| container `shm_size` | 64MB | 2GB | Parallel workers use `/dev/shm` | [postgres image: Caveats](https://hub.docker.com/_/postgres) |

The memory values are environment-overridable (`PG_SHARED_BUFFERS`, `PG_EFFECTIVE_CACHE_SIZE`, `PG_MAINTENANCE_WORK_MEM`, `PG_WORK_MEM`) for smoke runs on small hosts. `compose.defaults.yml` runs the image's own command.

**Extra mount.** AGE's CSV loaders read only below `/tmp/age/` (hard-coded as `AGE_BASE_CSV_DIRECTORY` in `src/backend/utils/load/age_load.c`, 1.8.0), so `compose.yml` mounts the shared data directory there read-only as well as at `/bench-data`.

## How the area is served

| Step | Route | Label |
|---|---|---|
| Load | `create_graph`, `create_vlabel('Person')`, `create_elabel('KNOWS')`, then [`load_labels_from_file`](https://age.apache.org/age-manual/master/intro/agload.html) (`load_as_agtype = true`, so numbers stay numbers) and `load_edges_from_file` from CSV files the adapter writes to the shared data directory. Each undirected edge is stored once. A GIN index on the vertex `properties`, then `ANALYZE` | extension |
| Neighbourhoods | `MATCH (a:Person {node_id: $s})-[:KNOWS*1..h]-(b:Person) RETURN DISTINCT b.node_id` | extension |
| Filtered | the same with `WHERE b.city = 'Lisbon'` (the filter applies to the end node) | extension |
| Shortest path | `age_shortest_path(graph, start, end, '"KNOWS"', NULL, NULL, 6)`: the unweighted breadth-first search over a cached adjacency that 1.8.0 adds ("Add shortest_path / all_shortest_paths SRFs (#2430)" in the [1.8.0 RELEASE notes](https://raw.githubusercontent.com/apache/age/PG18/v1.8.0-rc0/RELEASE); [apache/age#2430](https://github.com/apache/age/pull/2430)). A NULL direction is undirected. The endpoints are looked up by `node_id` with `cypher()` subqueries, as in the release's regression tests ([`regress/sql/age_shortest_path.sql`](https://github.com/apache/age/blob/PG18/v1.8.0-rc0/regress/sql/age_shortest_path.sql)); the path's length is its number of edges. The function is not yet in the AGE manual, so the release notes, the PR and the tests are its documentation. An earlier adapter widened an exact hop count (`[:KNOWS*d]`, d = 1, 2, …), which took seconds per pair on average and minutes in the worst case; that route is superseded | extension |

## Disclosed limits

- Edge endpoint indexes: since 1.8.0 `create_vlabel` / `create_elabel` create B-tree indexes on the label tables themselves (a unique index on the vertex `id`, non-unique indexes on the edge `start_id` and `end_id`, `graphid_ops`), and the CSV loaders maintain them ([apache/age#2117](https://github.com/apache/age/pull/2117), `create_index_on_column` in `src/backend/commands/label_commands.c` at `PG18/v1.8.0-rc0`). The B-tree indexes on `start_id` / `end_id` that the [Azure Database for PostgreSQL AGE performance guide](https://learn.microsoft.com/en-us/azure/postgresql/azure-ai/generative-ai-age-performance) tells users to add are therefore already there, so the adapter creates none of its own (checked with `pg_indexes` on a loaded smoke graph, 2026-11-11).
- `MATCH ... {node_id: x}` is translated to `properties @> '{"node_id": x}'` (`age.enable_containment = on`, the default), which the GIN index serves.
- Vertex ids in the CSV are `node_id + 1`, because the loader requires positive ids; the suite's `node_id` is a property and is what every query returns.
- The loader adds `id` and `__id__` properties to each vertex; queries never read them.
