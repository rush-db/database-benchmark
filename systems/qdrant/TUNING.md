# Qdrant 1.20.3: tuning

**Image:** `qdrant/qdrant:v1.20.3` (digest in `digests.lock`; compose.yml runs it by that digest) · **Licence:** Apache-2.0 · **Durability class:** C

**Upgrade from 1.20.2 (2026-12-02).** 1.20.3 (2026-12-01) is a patch release: faster sparse-vector search and BM25 scans, and a cluster fix. No default changes.

**Client:** `qdrant-client` 1.20 over gRPC (`prefer_grpc=True`), which the client documentation recommends for throughput. Raw introspection responses (schema area) are read over REST so their size can be measured.

**Client encoding (CHARTER §12):** the official client over gRPC, packed float32 vectors.

**Version:** 1.20.2 (2026-11-16) is the latest release (checked 2026-11-19). It turns PiPNN graph building off again by default ([#11553](https://github.com/qdrant/qdrant/pull/11553), [release](https://github.com/qdrant/qdrant/releases/tag/v1.20.2)): in 1.20.1 segments of 30,000 points or more were built with PiPNN, which does not use `ef_construct`, so the vendor-default `ef_construct` below applied only to smaller segments on 1.20.1. With 1.20.2 every HNSW segment is built with `m` and `ef_construct`.

## Server settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `QDRANT__TELEMETRY_DISABLED` | `false` | `true` | No outbound calls from the benchmark host; no effect on queries or writes | [Usage statistics](https://qdrant.tech/documentation/guides/usage-statistics/) |

Everything else in `config/config.yaml` is as shipped: `max_search_threads: 0` and `optimizer_cpu_budget: 0` auto-select from the CPUs the container sees (its `cpuset`), `flush_interval_sec: 5`, `indexing_threshold_kb: 10000`.

## Collection settings applied by the adapter

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `optimizers_config.indexing_threshold` during a bulk load | 10000 KB | `0` during the load, then restored to the collection's default | "create the collection with `indexing_threshold` set to `0`, upload, and then set it back"; the clock stops when the collection is green | [Bulk data import](https://qdrant.tech/documentation/operate-and-maintain/bulk-data-import/) |
| Payload indexes | none | one per filtered field (`keyword`, `integer`, `float`, `bool`), created **before** the upload for the "indexed" filtering series | Filterable HNSW adds filter-aware links only for indexes that exist when the graph is built | [Indexing: payload index](https://qdrant.tech/documentation/concepts/indexing/#payload-index), [Bulk upload](https://qdrant.tech/documentation/manage-data/bulk-upload/) |
| `hnsw_config` (`m`, `ef_construct`) | 16, 100 | 16, 100 | Every system's HNSW is built with its vendor's defaults | [Indexing: vector index](https://qdrant.tech/documentation/concepts/indexing/#vector-index) |
| `hnsw_config.m` for the exact series | 16 | 0 | No graph is needed when every query runs with `exact: true` | [Indexing: vector index](https://qdrant.tech/documentation/concepts/indexing/#vector-index) |
| Text index (text and hybrid areas) | none | `text` index on one field holding title + body, `tokenizer: word`, `scoring: true` (BM25, `k`=1.2, `b`=0.75 at query time); the "english" series adds `stemmer: snowball/english` and `stopwords: english` | Ranking needs a text index with scoring; stemming and stop words are off by default | [Indexing: full-text index](https://qdrant.tech/documentation/concepts/indexing/#full-text-index), [Hybrid queries](https://qdrant.tech/documentation/concepts/hybrid-queries/) |

**Quantized series are placed separately** from full-precision ones (CHARTER §6): every vector series records a `quantization` field (`none`, `int8`, `binary`, `f16`, `sq8`, …), and the comparison places each system once on its fastest full-precision series and once on its fastest quantized series that reach recall@10 0.95. A quantized index re-scored against full-precision vectors still counts as quantized.

`RBENCH_PROFILE=defaults` runs the defaults series: default `hnsw_config` (m=16, ef_construct=100) and indexing left on during the load. Payload indexes are still created, since filtering on an unindexed field is measured separately.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `query_points` with `search_params.exact=true` (exact series) or `hnsw_ef` swept (hnsw series); a third series adds int8 scalar quantization (`always_ram`, query-time `rescore=true`, `oversampling=2.0`); a fourth adds binary quantization (`always_ram`, `rescore=true`, `oversampling=3.0`), which the [quantization guide](https://qdrant.tech/documentation/manage-data/quantization/) recommends for 1536-d OpenAI embeddings ("We recommend using binary quantization with rescoring enabled", oversampling from 3). The guide also calls 4-bit TurboQuant "a good default choice for many use cases"; it is not yet a series | built-in |
| Filtering | `query_filter` on `query_points`; Qdrant's query planner chooses a payload-index scan or a filtered HNSW search from the estimated cardinality ("filterable HNSW"). Pure filter reads use `scroll` | built-in |
| Text | `TextQuery` (`{"text": ...}`, `using` the text field): BM25 over a scored text index, new in 1.20's text index options | built-in |
| Hybrid | Query API: two prefetches (text and dense, 4 × limit each), fused with `RrfQuery(Rrf(k=60))` and `FusionQuery(fusion=DBSF)`. RRF `k` is settable since 1.16 (the default is 2), so it is set to the suite's 60 | built-in |
| Schema | `GET /collections/{name}` (its `payload_schema` lists indexed fields only) plus one `sample: random` query of 1,000 points; field types are inferred from those payloads in the adapter | emulated |
| Schema (series 2-6) | Enforcement of type, required and unique: not supported (the [payload](https://qdrant.tech/documentation/concepts/payload/) is schemaless JSON; a [payload index](https://qdrant.tech/documentation/concepts/indexing/#payload-index) does not reject a value of another type, and [strict mode](https://qdrant.tech/documentation/ops-configuration/administration/#strict-mode) has no type, required or unique check). One vectorless collection per entity, the key as point id. Clean describe: `GET /collections`, `GET /collections/{name}` (`payload_schema`: indexed fields and index types) and one `sample: random` query of 1,000 payloads per collection (fields and types read from the sample, `schema_sample` recorded); no key, required, unique or relation facts exist to read. Changes ([update payload](https://qdrant.tech/documentation/concepts/payload/#update-payload)): type change and rename as one `set_payload` per distinct value over a `FilterSelector` matching that value (the values read first by a scroll over the points that carry the field; there is no server-side cast or rename), per-point `set_payload` operations in `batch_update_points` ([batch update](https://qdrant.tech/documentation/concepts/points/#batch-update)) only for float values or more than 1,000 distinct values, the rename then one `delete_payload` over an empty filter. Until the GCP fixes the change sent one operation per point (about 75 points/s, 3.7 h per change at 1M points in the 2026-11-30 dev run); add-with-default one `set_payload` over the points where the key `is_empty`. Index: `create_payload_index` on the loaded collection (`wait=false`), usable once the field is listed in `payload_schema` and the collection is green ([collection info](https://qdrant.tech/documentation/concepts/collections/#collection-info)) | enforcement not supported; describe emulated (sampled); type change and rename emulated; add-with-default emulated (filled by one set_payload, not required for later writes); index built-in |
| Write | vectorless collection (`vectors_config={}`), one point per record with a random UUID id, batched `upsert` with `wait=true`; nested JSON is stored as the point's payload; CSV is parsed in the client | built-in; CSV client-side |
| Aggregations | `count` (exact) for count(*); `facet` with `exact=true` for a count per value of one key (needs a keyword/integer index, so the schema-first table gets one per column); count distinct = number of facet values | count built-in, count distinct emulated, sum/avg/min/max and multi-key groups not supported |
| Traversals | Qdrant has no relationships between points | not supported |

## Filtering series: ACORN

`hnsw + ACORN (max_selectivity 0.4) hnsw_ef=512` runs every filter of the indexed collection with `search_params.acorn = {enable: true, max_selectivity: 0.4}` at the widest ef of the sweep. ACORN is "an extension to the regular HNSW search algorithm, based on the ACORN-1 algorithm" that explores neighbours of neighbours during the graph search, for "multiple strict filters"; it is off by default and, once enabled, is used only when the estimated filter selectivity is below `max_selectivity` (default 0.4), and the docs warn it is "approximately 2-10x" slower in typical scenarios. 0.4 is the documented default. Available since 1.16 ([Search: ACORN search algorithm](https://qdrant.tech/documentation/search/search/#acorn-search-algorithm)); `AcornSearchParams` is in qdrant-client 1.20. The route is the adapter's `filter_routes()` entry, so it is measured only on the indexed collection.

## Write series: `upload_points batch=128 parallel=4`

The [bulk-upload guide](https://qdrant.tech/documentation/manage-data/bulk-upload/) recommends "64–256 points per batch", "two to four concurrent threads", and for Python `upload_points` with `batch_size` and `parallel` (its example: `batch_size=128, parallel=4`). The adapter lists this as a write route (`write_routes()`): the CSV bulk and nested JSON series load the same records through `client.upload_points(points=…, batch_size=128, parallel=4)` (the client's default `wait=false`; the write area's count check stops the clock once every point is visible), one nested JSON run since the suite's batch sizes do not apply. The guide's other items are already in place or do not apply to vectorless write-path collections: payload indexes are created before the upload (schema-first table), there is no HNSW graph to defer, and one node takes no extra shards (the guide suggests 2 to 4 shards per machine for throughput; `shard_number` stays at the default 1, as in every other series). The route's results are labelled `… | upload_points batch=128 parallel=4`.

A probe (`probes/write-routes.py`, a 200,000-row CSV and 20,000 nested customers) found `upload_points` clearly faster than the default route (500-point upserts, one stream) for CSV, and no gain for nested JSON. Below a few thousand points the worker processes' start-up dominates. TODO (greenfield smokes): re-measure and cite the values from that run's results directory.

## Durability (class C)

Qdrant appends each update to its write-ahead log before applying it, and an upsert with `wait=true` returns once it is applied. The WAL segments are memory-mapped files: they survive a process crash, but they are flushed to disk by a background flush worker every `flush_interval_sec` (5 s by default), not before each acknowledgement (`lib/collection/src/update_workers/flush_workers.rs` and `lib/shard/src/wal.rs` at tag v1.20.0). On power loss, acknowledged writes from up to the last flush interval can be lost, so the suite files Qdrant under class C (relaxed persistence). The [storage documentation](https://qdrant.tech/documentation/manage-data/storage/) says a change in the WAL "will not be lost even if a power loss occurs"; the class here follows the flush behaviour in the source, and the vendor is asked to confirm it in review.

**Re-derived 2026-11-19 (v1.20.2), suite rule: use a documented class A or B setting as the headline write series if one exists.** None exists. The [configuration file](https://github.com/qdrant/qdrant/blob/v1.20.2/config/config.yaml) offers `wal_capacity_mb`, `wal_segments_ahead`, `wal_retain_closed` and `optimizers.flush_interval_sec` ("Interval between forced flushes", default 5), and no fsync, sync or per-write flush setting; `storage.performance` covers threads and rate limits only. `wait=true` means "the API will return the result only after the operation is finished" ([Points](https://qdrant.tech/documentation/manage-data/points/)), i.e. applied, not synced. The docs also say that once an operation is in the WAL "the service will not lose the data, even if the machine loses power supply" ([Points](https://qdrant.tech/documentation/manage-data/points/), [Storage](https://qdrant.tech/documentation/manage-data/storage/)), while the source appends to the memory-mapped segment without a sync (`lib/wal/src/lib.rs`, `append`; `lib/shard/src/wal.rs`) and flushes it in the background flush worker (`flush_async` on the `flush_interval_sec` cycle). The class stays **C** (power-loss window up to `flush_interval_sec`); lowering `flush_interval_sec` would shorten the window but is not documented as a durability setting, so it is not used. The packet asks Qdrant which reading is right; the answer becomes "configuration reviewed by vendor: yes" and, if it changes the class, a re-run, not a blocker.

## Disclosed limits

- At smoke scale (2,000 × 32-d, about 256 KB) the collection stays below `indexing_threshold` and `full_scan_threshold`, so Qdrant answers "hnsw" queries by full scan. That is its designed behaviour for small segments; smoke numbers are never published.
- The default write route uses the suite's batch sizes (100, 500, 5,000) with one stream; the bulk-upload guide's 128-point batches over 4 streams are the separate `upload_points` series above.
- Write-path points get random UUID ids, since rows have no id the suite assigns.
