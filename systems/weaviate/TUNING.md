# Weaviate 1.41.0: tuning

**Image:** `semitechnologies/weaviate:1.41.0` (digest in `digests.lock`) · **Licence:** BSD-3-Clause · **Durability class:** C

**Upgrade from 1.40.5 (2026-12-02).** 1.41.0 (2026-11-23) lists no breaking change. New and not used: "Alter Schema - Reindex property" (a preview, so the schema area's changes keep their routes) and HFresh. The async indexing queue now replays a failed batch on its next turn instead of blocking the workers (`ASYNC_INDEXING` is on, below).

**Client:** `weaviate-client` 4.24 (Python v4 client), gRPC for imports and queries, REST only for `GET /v1/schema` and `GET /v1/nodes`. Vectors are supplied by the client (`Configure.Vectors.self_provided`); no vectorizer module is enabled. `DEFAULT_QUANTIZATION` is left unset: a new collection then has every quantizer (`pq`, `bq`, `sq`, `rq`) disabled, which the run record keeps in the collection config; the RQ series enables RQ per collection. Pinned to 1.40.5 (2026-11-10), the current stable release; the [1.40.4](https://github.com/weaviate/weaviate/releases/tag/v1.40.4) and [1.40.5](https://github.com/weaviate/weaviate/releases/tag/v1.40.5) notes list no breaking changes or new features.

**Client encoding (CHARTER §12):** the official v4 client over gRPC for imports and queries, packed float32 vectors.

## Server settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `GOMEMLIMIT` | unset | 28 GiB (of the 32 GB container budget; `WEAVIATE_GOMEMLIMIT` for other budgets) | Weaviate recommends a soft Go memory limit 10–20% below the memory available | [Resource planning](https://docs.weaviate.io/weaviate/concepts/resources), [Environment variables](https://docs.weaviate.io/deploy/configuration/env-vars) |
| `QUERY_MAXIMUM_RESULTS` | 10000 | 1000000 | Pure filter reads return up to half the collection in one request | [Environment variables](https://docs.weaviate.io/deploy/configuration/env-vars) |
| `DISK_USE_READONLY_PERCENTAGE` | 90 | 90 (100 only for smoke runs on a nearly full dev disk) | Unchanged for published runs | [Environment variables](https://docs.weaviate.io/deploy/configuration/env-vars) |
| `DISABLE_TELEMETRY` | `false` | `true` | No outbound calls; no effect on queries or writes | [Environment variables](https://docs.weaviate.io/deploy/configuration/env-vars) |
| `ASYNC_INDEXING` | `false` | `true` (`WEAVIATE_ASYNC_INDEXING=false` for a check run) | The import guide: "To maximize import speed, enable asynchronous indexing by setting the `ASYNC_INDEXING` environment variable to `true`" ([Import](https://docs.weaviate.io/weaviate/manage-objects/import)); the dynamic index requires it. See *Asynchronous indexing* below | [Environment variables](https://docs.weaviate.io/deploy/configuration/env-vars), [Vector indexing: asynchronous indexing](https://docs.weaviate.io/weaviate/concepts/vector-index), [Vector index: dynamic](https://docs.weaviate.io/weaviate/config-refs/indexing/vector-index) |

`PERSISTENCE_DATA_PATH`, `AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED`, `DEFAULT_VECTORIZER_MODULE=none`, `ENABLE_MODULES=""` and `CLUSTER_HOSTNAME` are the minimum for a single node with client-supplied vectors, as in Weaviate's Docker Compose examples. `compose.defaults.yml` removes `GOMEMLIMIT` and `QUERY_MAXIMUM_RESULTS` and sets `ASYNC_INDEXING` back to `false`.

## Collection settings applied by the adapter

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `vectorIndexConfig.maxConnections` | 32 | 32 | Unchanged: every HNSW is built with the vendor's defaults | [Vector index](https://docs.weaviate.io/weaviate/config-refs/indexing/vector-index) |
| `vectorIndexConfig.efConstruction` | 128 | 128 | Unchanged | same |
| `vectorIndexConfig.rq` | disabled | enabled in the RQ series only, at its defaults (`bits` 8, `rescoreLimit` 20 on HNSW, `centering` off, `trainingLimit` 10000) | RQ is the compression Weaviate marks *recommended*, and 8-bit RQ "generally recommended for most use cases as the default quantization techniques" | [Compression](https://docs.weaviate.io/weaviate/configuration/compression), [RQ compression](https://docs.weaviate.io/weaviate/configuration/compression/rq-compression), [Vector index: RQ parameters](https://docs.weaviate.io/weaviate/config-refs/indexing/vector-index) |
| `vectorIndexConfig.ef` | -1 (dynamic ef: 100–500, factor 8) | swept (16 … 512); `ef` is a mutable collection setting, so the adapter updates it before each sweep point | Recall against QPS needs a search-breadth sweep | same |
| `vectorIndexConfig.filterStrategy` | `acorn` (since 1.34) | `acorn` for the main filtered series; `pathseer` (since 1.40) as its own series over the same `ef` sweep (`hnsw + pathseer ef=N`); it is a mutable collection setting, switched before a series' warm-up | Weaviate's [filtering concepts](https://docs.weaviate.io/weaviate/concepts/filtering) say PathSeer "was the fastest strategy, or within a few percent of the fastest" in its benchmarks and ACORN "remains faster for sparse filters that are negatively correlated with the query"; nothing recommends `sweeping`, which is not run | same |
| `vectorIndexConfig.flatSearchCutoff` | 40000 | 40000 | Unchanged: a filter matching fewer objects is answered by a flat scan of the allow-list | same |
| Payload properties | auto-schema | declared up front for vectors and rows: categorical strings as `text` with `tokenization: field`, numbers as `int`/`number` with `indexRangeFilters`, booleans as `boolean`; `indexFilterable` on for the "indexed" series and off for the "no payload index" series | Filters and range filters need the inverted index | [Inverted index](https://docs.weaviate.io/weaviate/config-refs/indexing/inverted-index), [Filters](https://docs.weaviate.io/weaviate/search/filters) |
| Text properties | — | `title` and `body` as `text`, `tokenization: word`, collection stop-word preset `en` (the default), BM25 `k1`=1.2, `b`=0.75 (defaults) | BM25F over both fields | [Collection definition: tokenization](https://docs.weaviate.io/weaviate/config-refs/collections), [Keyword search](https://docs.weaviate.io/weaviate/search/bm25) |

`RBENCH_PROFILE=defaults` uses the default HNSW with dynamic `ef` and no `ef` sweep, and synchronous indexing.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `near_vector`. Series: `flat` (exact brute force), `hnsw` with `ef` swept, `dynamic` (flat until `threshold` = 10,000 objects, Weaviate's default switch point, then HNSW), `hnsw + rq (8-bit, rescoreLimit 20, vendor defaults)` with `ef` swept (quantized, labelled). Time until queryable waits until every shard reports `vectorIndexingStatus: READY` and `vectorQueueLength: 0` (`GET /v1/nodes?output=verbose`) | built-in |
| Filtering | `filters` on `near_vector` (`acorn`, flat scan below `flatSearchCutoff`); pure filter reads with `fetch_objects` | built-in |
| Text | `bm25` over `title` and `body` (BM25F) | built-in |
| Hybrid | `hybrid` with `alpha=0.5`. The suite's "rrf" is `rankedFusion`; its "dbsf" is `relativeScoreFusion` (Weaviate's default fusion since 1.24) | built-in (see below) |
| Schema | one `GET /v1/schema`, auto-schema on for the drifting set | built-in |
| Schema (series 2-6) | Typed properties (key = object UUID, `id` is reserved; relations = cross-reference properties; filterable/range indexes only on declared secondary indexes). Type rule: a mismatched value is refused with `422 invalid object: invalid integer property ...` (`usecases/objects/validation` at v1.40.5); auto-schema stays on server-wide (`AUTOSCHEMA_ENABLED`) for the drift series, and it also throws on "a property that conflicts with an existing schema type" ([collections reference, auto-schema](https://docs.weaviate.io/weaviate/config-refs/collections)), so the rule is enforced either way. Required and unique: not supported (no such property setting). Clean describe: `GET /v1/schema` plus `GET /v1/aliases`; the UUID key is not in the response, so no key fact. Changes: property `name` and `dataType` are not mutable ([collections reference](https://docs.weaviate.io/weaviate/config-refs/collections)), so a type change or rename is a new collection, copied by the harness (iterator + batch import, 1,000 objects), and the entity name becomes an [alias](https://docs.weaviate.io/weaviate/manage-collections/collection-aliases) switched to it (the first switch drops the original before the alias exists, a short gap the probes see); add-with-default is `add_property` then a harness backfill (batch re-import with the same UUID). Index: not supported. The runtime reindex endpoint `PUT /v1/schema/{class}/properties/{prop}/index/filterable` is in the OpenAPI spec at [v1.40.5](https://github.com/weaviate/weaviate/blob/v1.40.5/openapi-specs/schema.json), but 1.40.5 refuses every submission unless `RUNTIME_REINDEX_ENABLED` is set ("runtime reindex is disabled; enable with RUNTIME_REINDEX_ENABLED=true"; off by default, `usecases/config/config_handler.go` at v1.40.5). The setting is in no configuration doc ([environment variables](https://docs.weaviate.io/deploy/configuration/env-vars)), the prose [inverted-index page](https://docs.weaviate.io/weaviate/config-refs/indexing/inverted-index) still calls a re-indexing API planned, and the feature is first released as a preview in v1.41.0, so the suite does not turn it on | type built-in; required, unique not supported; describe built-in; type change, rename, add-with-default emulated; index not supported (runtime reindex is off by default and its setting undocumented at 1.40.5) |
| Write | client batch import (`batch.fixed_size` with the suite's batch size); a single-record commit is `data.insert`. Nested JSON goes in as auto-schema `object` / `object[]` properties. CSV is parsed in the client | built-in; CSV client-side |
| Aggregations | Aggregate API: `total_count`, `sum`/`mean`/`minimum`/`maximum` per property, `groupBy` on one property; count distinct = number of groups | built-in; count distinct emulated; two-key group-by not supported |
| Traversals | not run (see below) | not supported |

## Asynchronous indexing

The tuned stack runs with `ASYNC_INDEXING=true`. With it, every vector index operation goes through a persistent on-disk queue: the object store is updated and the import is acknowledged first, and the vector index catches up in the background, so a new object is missing from vector search for a short time ([Vector indexing: asynchronous indexing](https://docs.weaviate.io/weaviate/concepts/vector-index)). The environment-variable reference describes it as "useful for importing large amounts of data" and gives no maturity label ([Environment variables](https://docs.weaviate.io/deploy/configuration/env-vars)).

Why it is on for every area rather than a separate series: it is the route Weaviate documents for bulk imports, the dynamic index cannot be created without it, and the adapter's clock already waits for the queue. On 100K × 1536 vectors (1.40.3, `probes/weaviate-dynamic-index.py`) HNSW reached queryable sooner with it than without, at the same recall. TODO (greenfield smokes): re-measure and cite the values from that run's results directory.

How results are disclosed:

- **Vector, hybrid (vector field):** `load_s` is the time until the import is *acknowledged*, before the vectors are indexed. The comparable number is "time until queryable", which stops only when every shard reports `vectorIndexingStatus: READY` and `vectorQueueLength: 0`.
- **Write:** the write area's objects carry no vectors, so nothing is queued and the count check is answered from the object store as before; the setting does not change what a write result means. Durability is unchanged (class C, below): the queue does not change when the LSM write-ahead log is synced.
- `WEAVIATE_ASYNC_INDEXING=false` runs the synchronous route as a check (the dynamic series is then not supported). The value used is in each run's `env.json` overrides.

## Fusion definitions

- **rankedFusion** scores each result `weight / (60 + rank)` with ranks counted from 0 (`usecases/traverser/hybrid/hybrid_fusion.go`, unchanged from v1.40.3 to v1.40.5). The constant is fixed (not configurable). In the suite's `1 / (k + rank + 1)` form that is k = 59, and with `alpha=0.5` both legs get weight 0.5, which does not change the order.
- **relativeScoreFusion** rescales each leg's scores to [0, 1] by that leg's minimum and maximum, then sums them weighted by `alpha`. The suite's DBSF (Qdrant's definition) rescales by mean ± 3 standard deviations instead. They are close but not identical, so Weaviate's "dbsf" cell is labelled relativeScoreFusion.
- How many candidates each leg ranks before fusion is Weaviate's internal default, not the suite's 4 × limit.

## Durability (class C)

Each LSM bucket writes a write-ahead log. Before a batch is acknowledged, the log buffer is written to the file (`Memtable.writeWAL` → `flushBuffers`, i.e. a `write` to the page cache); `fsync` (`commitLogger.sync`) runs in the bucket's background flush cycle (`getAndUpdateWritesSinceLastSync`), not before the acknowledgement (`adapters/repos/db/lsmkv/memtable.go`, `bucket.go`, `commitlogger.go` at v1.40.3; `memtable.go` and `commitlogger.go` are unchanged in v1.40.5, and the `bucket.go` changes only touch failed-flush handling). Acknowledged writes survive a process crash but can be lost on power loss until the next cycle, so the suite files Weaviate under class C. The suite found no setting in 1.40 that makes the acknowledgement wait for `fsync`. The vendor is asked to confirm this in review.

**Re-derived 2026-11-19 (1.40.5), suite rule: use a documented class A or B setting as the headline write series if one exists.** None exists. The [environment variable reference](https://docs.weaviate.io/deploy/configuration/env-vars) lists `PERSISTENCE_DATA_PATH`, `PERSISTENCE_HNSW_MAX_LOG_SIZE`, `PERSISTENCE_LSM_ACCESS_STRATEGY`, `PERSISTENCE_LSM_MAX_SEGMENT_SIZE` and the deprecated `PERSISTENCE_HNSW_SNAPSHOT_*`, and says nothing about fsync or durability; none of the undocumented `PERSISTENCE_*` variables in `usecases/config/environment.go` changes when the WAL is synced either. In the source the commit log is synced in the flush cycle (`memtable.go`, `getAndUpdateWritesSinceLastSync` → `commitlog.sync()`), whose interval backs off from 100 ms after a cycle with writes to 5 s when idle (`entities/cyclemanager/interval.go`). Under sustained writes the loss window is therefore about 100 ms, which is close to class B; the worst case is 5 s and nothing acknowledges after a sync, so the class stays **C**. The packet asks Weaviate to confirm; the answer becomes "configuration reviewed by vendor: yes" and, if it changes the class, a re-run, not a blocker.

## Disclosed limits

- **Exact search on an HNSW collection:** Weaviate has no per-query exact mode, so the filtering area's "exact" cells on the HNSW collection are not supported; the `flat` index is the exact series in the vector area.
- **Unindexed filters:** a property with `indexFilterable: false` cannot be filtered, so the "no payload index" filtering series is not supported (it is not a slow path in Weaviate; there is none).
- **English analyzer:** Weaviate's tokenizers (`word`, `lowercase`, `whitespace`, `field`, `trigram`, `gse`, `kagome_*`) have no stemming. The default already removes English stop words (`en` preset), so the "english analyzer" series is not supported and the default is the closest match.
- **Drifting JSON:** auto-schema fixes a property's type from its first value. Documents whose value later has another type (the drifting `customer_id`) are rejected by Weaviate; the schema area reports how many documents were stored.
- **Traversals:** cross-references are followed one hop per reference in the query shape, so multi-hop neighbourhoods and shortest paths would have to be computed in the harness from repeated one-hop queries. The suite does not run that emulation, so the area is not supported.
- The import guide recommends "server-side batching as the starting point"; the suite's write and load routes use client-side `batch.fixed_size` with the suite's batch sizes. A server-side batching route is not yet a series.
- The `HFresh` index (config reference since 1.36) is not measured.
