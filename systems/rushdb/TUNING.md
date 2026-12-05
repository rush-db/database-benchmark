# RushDB 3.0.16: tuning

**Image:** `rushdb/rushdb:3.0.16` (digest in `digests.lock`), the latest published release (Docker Hub and GitHub release v3.0.16, 2026-11-29). The run checks that the running binary reports exactly 3.0.16 (anything else is another image and stops the run) and records the report in `env.json` (`binary_reported`). Runs before 2026-12-13, when 3.0.16 is two weeks old (METHOD: version selection), are internal dev evaluations: `env.json` records `not_publishable_until` and the summary marks them not publishable. Results are published only from a tagged, pullable image (CHARTER §1) · **Licence:** Apache-2.0 · **Durability class:** A

**Client:** the official Python SDK `rushdb` 3.4.2 in direct mode (`RushDB(token, direct=True, engine_url=...)`), sending native Protocol v1 operations through `client.engine`, which keeps one HTTP/1.1 keep-alive connection per thread, as `docs/manual/connectivity/http-api.md` recommends for SDKs and bulk loads. The SDK's transport timeout is raised from 120 s to the settle limit (METHOD.md §1), so no bulk request is cut off before the method's own limits. The schema area's response size is now measured as the compact JSON of each response (the SDK returns parsed responses), not the raw HTTP body. No statement language is enabled, so the server runs with its default language set.

**Client encoding (CHARTER §12):** the official SDK, which sends vectors as JSON arrays; the native protocol's binary form is used only with `RBENCH_VECTOR_WIRE=binary`, never in headline runs.

## Settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `RUSHDB_THREADS` | host CPU count | `DB_CPUS` (8) | Match the scheduler to the container's CPU set | [Configuration](https://docs.rushdb.com/operations/configuration), `--threads` |
| `RUSHDB_STORAGE_CACHE` | 128 MiB | 8 GiB | Use the 32 GB container budget for the page cache | [Capacity planning](https://docs.rushdb.com/operations/capacity-planning) |
| `RUSHDB_VECTOR_CACHE_BYTES` | engine default | 8 GiB | Keep the HNSW graph resident at 1M × 1536-d (otherwise `fallback: budget`) | [Vector search](https://docs.rushdb.com/indexes-and-search/vector-search), "Exact versus approximate" |
| `RUSHDB_MANAGED_LIMIT` | 512 MiB | 24 GiB | The managed envelope must hold the caches above with headroom | [Configuration](https://docs.rushdb.com/operations/configuration) |
| `RUSHDB_DISK_SPACE_THRESHOLD_PERCENT` | 10 | 10 (1 only for smoke runs on a nearly full dev disk) | Unchanged for published runs | `rushdb serve --help` |
| `RUSHDB_VECTOR_GRAPH_SCALAR` | `i8` | `i8`; `f16` only for the F16 graph series, on its own new stack | The documented graph precision option, run as its own labelled series | Vector search, "Graph precision"; configuration reference, vector indexes ([vector search, graph precision](https://github.com/rush-db/rushdb/blob/v3.0.16/docs/manual/indexes-and-search/vector-search.md#graph-precision); [configuration reference](https://github.com/rush-db/rushdb/blob/v3.0.16/docs/manual/reference/configuration-reference.md), both at v3.0.16) |

`compose.defaults.yml` removes every row above for the "defaults" series.

## Settings tested and kept at the default

Each setting below is tried at dev scale on the pinned release before the first run, one repetition each; it is set only if it improves a ranked result without leaving the durability class. The measured values are recorded here before the run.

| Setting | Tried | Result |
|---|---|---|
| `RUSHDB_VECTOR_EXACT_MAX_POOL` | 1000 (default 5000) | to be measured on 3.0.16 |
| `RUSHDB_CHECKPOINT_INTERVAL_SECONDS` | 60 (default 5) | to be measured on 3.0.16 |
| `RUSHDB_TENANT_BULK_CONCURRENCY` + `RUSHDB_MAX_GROUP_DELAY_MS` | 0 (unlimited) + 1 ms (defaults 2 + 0) | to be measured on 3.0.16 |
| `RUSHDB_DURABILITY` | `async` (measurement only) | to be measured on 3.0.16; not usable for published runs, since class A requires the fsync per commit |

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `index.createVector` (cosine), vectors inline with `ingest.documents` (`$vectors`), `query.vector` with `mode: exact` or `mode: ann` + `ef`. Vectors are sent as JSON number arrays, as RushDB's SDKs send them; the protocol's binary `{"f32": base64}` form is used only with `RBENCH_VECTOR_WIRE=binary`, which env.json records, and is never a headline series | built-in |
| Filtering | `predicate` on `query.vector` (pre-filter: resolved to a candidate set before ranking); ordered indexes from `index.create` for the indexed series | built-in |
| Text | text index `property: "*"`, default `eventual` consistency, created after the load; `query.text` (BM25) with the default `syntax: "terms"` (the query is read as plain words, so it is sent unescaped) | built-in |
| Hybrid | `query.hybrid`, `fusion: rrf` (`rrfK: 60`) and `fusion: dbsf`, default prefetch 4 × limit | built-in |
| Schema | `describe.schema` (`detail: catalog`) plus `describe.properties` per label | built-in |
| Schema, series 2-6 | **Enforcement:** unique through a unique index (`index.create` with `kind: "unique"`, declared before the load; a write that repeats a value is refused with `409 conflict`, capability `uniqueIndexes`, [Indexes: unique indexes](https://docs.rushdb.com/indexes-and-search/indexes#unique-indexes)). Type and required: not supported, since records are schemaless and "no write is rejected for a type mismatch" ([LMPG layout](https://docs.rushdb.com/architecture/lmpg-layout)); Cypher `IS NOT NULL` and type constraints fail ([Cypher](https://docs.rushdb.com/languages/cypher)). **Keys:** an ordered index on each entity's key (`index.create`, declared before the load, as a primary key elsewhere), so point reads and key-range statements read the index instead of walking the label ([Indexes](https://docs.rushdb.com/indexes-and-search/indexes)). **Changes:** every change runs as key-range statements of 20,000 records (`WHERE "id" >= lo AND "id" < hi`), each one atomic commit: type change with SQL `UPDATE … SET f = CAST(f AS VARCHAR)` ([SQL: writing data](https://docs.rushdb.com/languages/sql#writing-data)); rename with a `putRecord` merge giving one record the new property (SQL sets existing columns only), `UPDATE … SET new = old` per range and `deleteProperty` ([Writing data](https://docs.rushdb.com/query/writing-data)); required field with a default with Mongo-syntax `updateMany` `$set` per range ([Mongo](https://docs.rushdb.com/languages/mongo)). A single statement over the whole label is not usable at 1M records: a DML statement holds its write plan (ids and new values) in the response budget, the 16 MiB body limit (SQL, Limits), and the 2026-11-30 dev run failed with "response would exceed the response size limit"; a long statement also fails the snapshot check against any concurrent write (the probe writes every 50 ms), which is how add-required-field failed there with `serializable_conflict` after 20 attempts. Each statement is retried on the snapshot conflict with jittered backoff (up to 50 attempts; the retries are recorded as `conflict_resends`). All three changes are labelled emulated: batches driven by the harness, and later writes are not required to carry a new field. **Clean describe:** `describe.schema` (`detail: catalog`: labels, properties with their catalog type, relationship types with source and target labels) plus `describe.indexes`. The catalog type `number` does not tell integers from floats, so it gives no type fact. Relations: one typed link per record with `linkRecordsPairs`. **Index lifecycle:** `index.create` on loaded records, usable when `describe.indexes` reports `ready`. To check at the first smoke run: a user property named `id` next to the record id; the unique-conflict error text | unique built-in; type, required not supported; changes emulated; index built-in |
| Write | `ingest.documents` (nested objects become linked child records), `ingest.csv` in 8 MiB chunks, `putRecord` for single commits | built-in |
| Aggregations | `query.records` with `select` + `groupBy`; count distinct = number of groups of a `groupBy` | built-in; count distinct emulated |
| Traversals | `$relation` with `hops: {min, max}`, `direction: both`; shortest path by widening `hops` until reached | built-in; shortest path emulated |

## Disclosed limits

- HNSW `M` and `ef_construction` are fixed at the engine's defaults and cannot be tuned (none is documented at 3.0.16) (every system's HNSW is built with its vendor's defaults). Only the search breadth `ef` is swept. At the pinned 3.0.16 the default ANN graph stores 8-bit (I8) codes and every candidate is re-scored against the stored 32-bit vector, so the default series is labelled quantized (`int8`); F16 graphs (`resources.vector-graph-scalar: f16`, `RUSHDB_VECTOR_GRAPH_SCALAR`) run as a second labelled series (`f16`). The setting is a server setting that applies to segments built after it, so the vector area runs the F16 series on a new, empty stack started with it and brings the default stack back afterwards; its rows record `server_env`. After each ANN build the adapter reads the index stats (`describe.vectorIndex`, `annLifecycle.graphScalars`: resident graph segments counted by precision) and checks that every segment holds the series' precision (`i8` or `f16`); a mixed or other result, or no resident graph, fails the method check, so the series is not verified and its numbers are marked wrong. The counts are recorded on the load row (`build_info.graph_scalars`). Both are placed with the other quantized series; RushDB has no full-precision ANN series.
- `mode: auto` (the default) answers exactly below 5,000 vectors and while the ANN graph is warming (`fallback: annWarming`); the suite sets `mode` explicitly so each series is what its label says.
- One writer per node: concurrent writers share one commit pipeline (`docs/manual/operations/capacity-planning.md`).
- Text search has one analyzer, with no stemming or stop words, so the "english analyzer" series is not supported.
