# Chroma 1.5.9 (single node): tuning

**Image:** `chromadb/chroma:1.5.9` (digest in `digests.lock`) · **Licence:** Apache-2.0 · **Durability class:** A

**Areas:** vector search and metadata filtering only. Chroma's ranking API (Search API: `Knn`, `Rrf`, sparse ranking) is Chroma Cloud only, so self-hosted Chroma is not measured on text, hybrid, schema, write, aggregation or traversal workloads (CHARTER §11). 1.5.9 (2026-05-05) is the latest stable release; only `.dev` builds have been published since.

**Client:** `chromadb-client` 1.5.9 (`HttpClient`, HTTP API v2), embeddings supplied by the client (`embedding_function=None`), anonymised telemetry off in the client.

**Client encoding (CHARTER §12):** the official `chromadb-client` over HTTP, which sends embeddings as JSON; no other encoding is offered by the self-hosted client. The client round-trip floor is recorded next to every latency.

## Server settings changed from the shipped defaults

None. The container runs the image's own `run /config.yaml` (`persist_path: /data`). `compose.defaults.yml` is therefore empty; the defaults series differs only in the collection settings below.

## Collection settings applied by the adapter

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `configuration.hnsw.space` | `l2` | `cosine` (the dataset's metric) | Same metric as the oracle | [Configure collections](https://docs.trychroma.com/docs/collections/configure) |
| `configuration.hnsw.max_neighbors` | 16 | 16 | The suite builds every HNSW with M=16 | same |
| `configuration.hnsw.ef_construction` | 100 | 100 | Every system's HNSW is built with its vendor's defaults | same |
| `configuration.hnsw.ef_search` | 100 | one collection per value of the suite's sweep (16 … 512), set at creation | see below | same |

`RBENCH_PROFILE=defaults` creates one collection with the default HNSW configuration (`ef_construction` 100, `ef_search` 100).

### Why one collection per `ef_search`

`ef_search` is listed as modifiable after creation, and `collection.modify(configuration={"hnsw": {"ef_search": N}})` is accepted and reported back by the collection's configuration. In 1.5.9, however, recall did not change after a modify (random low-dimensional vectors: the same recall@10 at every `ef_search` after modify, while collections created with a low and a high `ef_search` differed widely). TODO (greenfield smokes): re-measure and cite the values from that run's results directory. So each point of the sweep is its own collection, created with that `ef_search` and loaded from scratch, and shown as its own series (`hnsw ef_search=N (set at creation)`). The load and time until queryable of every point are recorded. The behaviour is reported in [chroma-core/chroma#7963](https://github.com/chroma-core/chroma/issues/7963) (open, checked 2026-11-19), where a comment traces it to the cached HNSW reader (`get_hnsw_reader`, `rust/segment/src/local_hnsw.rs`) and reports that a new process picks the new value up. The same issue reports lower recall for vectors inserted while a collection was small once a much larger batch arrives; the suite loads every collection in equal 500-vector batches.

The filtering area builds its collection at the first ANN series' `ef_search` (the widest), so filtered search in Chroma is one point, not a curve.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `collection.query(query_embeddings=…, n_results=10)` on an HNSW collection, one collection per `ef_search` | built-in |
| Exact search | single-node Chroma has HNSW only and no exact mode | not supported |
| Filtering | `where` metadata filters (`$eq`, `$in`, `$gte`/`$lt`, `$and`) on `query`; pure filter reads with `collection.get(where=…)` | built-in |

**Filter strategy: pre-filter.** In the single-node executor (`rust/frontend/src/executor/local.rs`, 1.5.9), the `where` clause is first resolved to the set of matching ids in the SQLite metadata segment; the HNSW search (`rust/segment/src/local_hnsw.rs`) is then restricted to that allow-list, which hnswlib applies during graph traversal. Records not yet applied to the HNSW segment are searched by brute force from the log.

## Durability (class A)

Single-node Chroma writes every `add` to its SQLite database (`chroma.sqlite3`) before acknowledging it. The database runs in rollback-journal mode (file header bytes 18–19 = 1, no `-wal` file) with SQLx's default `synchronous=FULL` (`rust/sqlite/src/config.rs` sets no journal or synchronous pragma; [SQLx SqliteConnectOptions](https://docs.rs/sqlx/latest/sqlx/sqlite/struct.SqliteConnectOptions.html)), so each commit is fsynced before it returns. HNSW segment files are rebuilt from that log after a crash. The write area is not run for Chroma, so the class is recorded for completeness.

## Disclosed limits

- **Metadata indexes:** single-node Chroma always indexes metadata (SQLite indexes on `(key, value)` for every key, `rust/sqlite/migrations/metadb/00004-metadata-indices.sqlite.sql`). There is no unindexed configuration, so the "no payload index" filtering series is not supported rather than run twice.
- **Exact search:** not supported, so filtered recall is reported for HNSW only.
- `max_batch_size` reported by the server (5,461 at smoke) caps each `add`; larger suite batches are split.
