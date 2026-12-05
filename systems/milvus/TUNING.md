# Milvus 3.0.7 (standalone): tuning

**Images:** `milvusdb/milvus:v3.0.7`, `quay.io/coreos/etcd:v3.5.25`, `milvusdb/minio:RELEASE.2024-12-18T13-15-44Z` (digests in `digests.lock`; compose.yml runs each by its digest) · **Licence:** Apache-2.0 · **Durability class:** B

**Deployment:** the official `milvus-standalone-docker-compose.yaml` attached to the [v3.0.6 release](https://github.com/milvus-io/milvus/releases/tag/v3.0.6) (it pins the same etcd and MinIO images as 3.0.5; only the Milvus tag changed): etcd (metadata), MinIO (object storage) and the standalone process, which embeds the Woodpecker write-ahead log (`mq.type: default`, `woodpecker.storage.type: minio`). No separate Woodpecker, Pulsar or Kafka service is needed, so the stack is three long-running services plus the one-shot `milvus-volume-init` from the same file. Changes from the official file: MinIO's host ports are dropped, the Milvus ports are bound to 127.0.0.1 (9091 as 19091), bind-mounted `./volumes` become named volumes, healthchecks poll every 5 s, and the resource limits below.

**Upgrade from 3.0.6 (2026-12-02).** Read against the [v3.0.7 release notes](https://github.com/milvus-io/milvus/releases/tag/v3.0.7). etcd v3.5.25 and MinIO RELEASE.2024-12-18 still match the vendor's standalone compose at v3.0.7. Default changes that touch the suite: Bounded consistency's staleness (`common.gracefulTime`) rises from 5 s to 60 s, and the filter-only route reads with `Bounded` (the point reads and aggregations use `Strong`), so a filter-only query right after a load may not see the newest rows for up to 60 s; the outcome check catches that, and the smoke and dev run show whether it does. `common.arrow.ioThreadPoolCoefficient` now defaults to 1 (one Arrow I/O thread per core), SVS is enabled in x86-64 builds (not used: the suite's index types are unchanged), and Import V3 is on by default (not used: loads are inserts).

Milvus 3.0.7 (2026-11-30) is the newest stable 3.0 release at least two weeks old on 2026-12-16 (checked 2026-12-02; the 3.0.6 pin was checked 2026-11-19; v2.6.27 is the older 2.6 line). Its GitHub release says "Release note is coming soon" and the [release notes page](https://milvus.io/docs/release_notes.md) still ends at 3.0.5, so the changes were read from the 73 commits `v3.0.5..v3.0.6`. Those touching the suite: BM25 IDF lock contention reduced (#55127; text, hybrid), empty hybrid results return TopK 0 (#55286), import routing and binlog import (#55076, #55055), growing filter cursors stop at batch boundaries (#55201), one warm-up policy for sealed indexes (#54771), high priority for search and retrieve lazy loads (#55026). No default changed: `configs/milvus.yaml` keeps `targetVecIndexVersion: 8`, `targetScalarIndexVersion: -1`, `queryNode.enableDisk: false` and the Woodpecker `segmentSyncPolicy.maxInterval: 200ms`, so the opt-in index versions below are still opt-in.

**Client:** `pymilvus` 3.0.2 (`MilvusClient`, gRPC). The server version string is recorded in each run's results.

**Client encoding (CHARTER §12):** the official `pymilvus` client over gRPC, packed float32 vectors.

## Resources

| Service | Memory | CPU |
|---|---|---|
| standalone | `MILVUS_MEM` (28 GiB) | `DB_CPUSET` |
| etcd | `MILVUS_ETCD_MEM` (2 GiB) | `DB_CPUSET` |
| MinIO | `MILVUS_MINIO_MEM` (2 GiB) | `DB_CPUSET` |

Total 32 GiB, the suite's budget. Milvus does not publish a fixed memory split for Docker standalone; etcd holds only metadata and MinIO serves segment files, so almost all of the budget goes to the process that holds the indexes. The split is sent to the vendor for review. The harness exports only `DB_MEM`, so a run with a different budget must set the three variables to match.

## Settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `queryNode.enableDisk` (`user.yaml`) | `false` | `true` | DISKANN is disabled by default; Milvus's DISKANN page says to set this to `true` | [DISKANN](https://milvus.io/docs/diskann.md), `configs/milvus.yaml` v3.0.5 |
| `mem_limit` per service | none | as above | Equal total budget (CHARTER §2) | [Allocate resources](https://milvus.io/docs/allocate.md) |

`compose.defaults.yml` drops `user.yaml`, so the DISKANN series is not supported in the defaults series.

### Opt-in index versions (separate series)

Milvus 3.0's new index algorithms are opt-in: the [release notes](https://milvus.io/docs/release_notes.md) (v3.0.0) say they take effect only after `dataCoord.targetVecIndexVersion` is raised to 10 and `dataCoord.targetScalarIndexVersion` to 4, and that a later release will enable them by default. With the new vector index version, SINDI becomes the default for sparse IP search and MaxScore (with Block-Max WAND / Block-Max MaxScore) the default for BM25, so the same switch covers the text and hybrid areas. Both keys are cluster-level `dataCoord` settings (shipped: 8 and -1, `configs/milvus.yaml` v3.0.5); neither the docs nor the index parameters offer a per-collection or per-index choice, so the opt-in is a separate stack configuration, not a series inside one run.

`compose.yml` passes them through Milvus's environment-variable configuration source (`DATACOORD_TARGETVECINDEXVERSION`, `DATACOORD_TARGETSCALARINDEXVERSION`, the same mechanism as the official file's `ETCD_ENDPOINTS`; `pkg/config/env_source.go` v3.0.5) from `MILVUS_TARGET_VEC_INDEX_VERSION` (default 8) and `MILVUS_TARGET_SCALAR_INDEX_VERSION` (default -1). The opt-in run sets them to 10 and 4 for both `rbench up` and `rbench run`; the run's `env.json` records them, and the adapter appends `[index version 10, scalar 4]` to its vector series labels. Text, hybrid and filtering results from that run are told apart by its `env.json`. Checked on the smoke stack (2026-11-11): `GET :9091/api/v1/_cluster/configs` reports `datacoord.targetvecindexversion` 8 / `targetscalarindexversion` -1 by default and 10 / 4 with the variables set, and every area passed its checks with both.

`MILVUS_ETCD_VOLUME` may point etcd's data at a tmpfs directory for smoke runs on a development disk whose `fsync` stalls for seconds (etcd stalls longer than `common.session.ttl` = 15 s make Milvus exit). Published runs use the named volume.

## Collection settings applied by the adapter

| Setting | Value | Why | Source |
|---|---|---|---|
| Load order | create collection → `insert` (batches of the suite's size) → `flush` → `create_index` (vector + scalar) → wait until every index is `Finished` with no pending rows → `load_collection` | Milvus builds indexes over flushed segments and serves only loaded collections; the clock stops after `load` | [Insert entities](https://milvus.io/docs/insert-update-delete.md), [Index vector fields](https://milvus.io/docs/index-vector-fields.md), [Load & release](https://milvus.io/docs/load-and-release.md) |
| FLAT | no build parameters | exact series | [FLAT](https://milvus.io/docs/flat.md) |
| HNSW | no build parameters: Milvus's defaults, `M` 30, `efConstruction` 360; search `ef` swept | every HNSW is built with the vendor's defaults | [HNSW](https://milvus.io/docs/hnsw.md) ("Default value: 30", "Default value: 360") |
| HNSW_SQ | its documented defaults (`M` 30, `efConstruction` 360, `sq_type` SQ8, `refine` false); search `ef` swept. Milvus's quantized HNSW, placed separately from full-precision series. The docs make no size-based recommendation for quantization when data fits in memory | [HNSW_SQ](https://milvus.io/docs/hnsw-sq.md), [Index explained](https://milvus.io/docs/index-explained.md) |
| IVF_FLAT | `nlist` = 4·√n (computed at build time from the row count), clamped to Milvus's recommended range 32…4096 (default 128); search `nprobe` = ef/8 over the sweep | Milvus says to size `nlist` to the dataset without a formula; 4·√n is the low end of Faiss's guideline (4·√n to 16·√n); `nprobe` is the search breadth | [IVF_FLAT](https://milvus.io/docs/ivf-flat.md), [Faiss: guidelines to choose an index](https://github.com/facebookresearch/faiss/wiki/Guidelines-to-choose-an-index) |
| DISKANN | default build parameters; search `search_list` swept (≥ 16, ≥ k) | | [DISKANN](https://milvus.io/docs/diskann.md) |
| Scalar indexes (indexed filtering series) | `BITMAP` for fields with ≤ 500 distinct values (category, active), `INVERTED` otherwise (tenant, price) | Milvus recommends BITMAP for low-cardinality fields and INVERTED for general filtering | [Scalar index](https://milvus.io/docs/scalar_index.md), [BITMAP](https://milvus.io/docs/bitmap.md), [INVERTED](https://milvus.io/docs/inverted.md) |
| Text | `VARCHAR` with `enable_analyzer`, `analyzer_params` `{"type": "standard"}` (default series) or `{"type": "english"}` (stemming + English stop words); BM25 `Function` into a `SPARSE_FLOAT_VECTOR`, `SPARSE_INVERTED_INDEX` with `metric_type: BM25` | Milvus's full-text search | [Full text search](https://milvus.io/docs/full-text-search.md), [Analyzer overview](https://milvus.io/docs/analyzer-overview.md) |
| Consistency | default (`Bounded`) for searches, all of which run after `flush` + `load`; `Strong` for `count(*)` and aggregations | counts must include every acknowledged insert | [Consistency](https://milvus.io/docs/consistency.md) |

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | `search` with FLAT / HNSW (`ef`) / IVF_FLAT (`nprobe`) / DISKANN (`search_list`), each its own series | built-in |
| Filtering | boolean `filter` expression on `search` (evaluated into a bitset before the ANN search), with scalar indexes for the indexed series; pure filter reads with `query` without a limit at `Bounded` ([Query](https://milvus.io/docs/get-and-scalar-query.md): limit is optional). `query_iterator` had a large fixed cost per call at every selectivity (it first fetches an MVCC timestamp and reads at it); plain `query` was much faster (`probes/milvus-filter-only.py`) | built-in |
| Text | `search` on the BM25 sparse field | built-in |
| Hybrid | `hybrid_search` with two `AnnSearchRequest`s (BM25 and dense, 4 × limit each) and `RRFRanker(60)` | RRF built-in; DBSF client-side |
| Schema | `describe_collection` for declared fields; the drift set goes into the dynamic field (`enable_dynamic_field`), whose keys are not in the schema, so the adapter samples 1,000 entities with `query` and infers their types | emulated |
| Schema (series 2-6) | One collection per entity: the key as INT64 primary key, typed fields, nullable unless required ([nullable and default](https://milvus.io/docs/nullable-and-default.md)), the 2-d placeholder vector, `INVERTED` indexes on declared secondary indexes ([scalar indexes](https://milvus.io/docs/index-scalar-fields.md)). Type and required: pymilvus checks each row against the collection schema it reads from the server and raises `DataNotMatchException` (wrong type, missing non-nullable field), mapped to a rejection. Unique: not supported (no unique setting on a field; even for primary keys the docs say "Handle ID conflicts and duplicate detection yourself", [primary field](https://milvus.io/docs/primary-field.md)). Clean describe: `list_collections`, `describe_collection` (types, primary key, nullable, aliases), `list_indexes` + `describe_index`; no foreign keys. Changes: field names and types cannot be altered (`alter_collection_field` changes properties only), so a type change or rename is a new collection, copied by the harness (`query_iterator` pages of 1,000, batched insert, indexes rebuilt), with the entity name switched by [alias](https://milvus.io/docs/manage-aliases.md) (first switch: drop, then `create_alias`, a short gap; later `alter_alias`); add-with-default is one `add_collection_field(nullable=True, default_value=...)`, and existing entities "return the default value" ([add fields](https://milvus.io/docs/add-fields-to-an-existing-collection.md); added fields must be nullable, so an explicit null is still accepted). Index: `create_index` on the loaded collection (only altering an index needs a release, `internal/proxy/ddl/task_index.go` at v3.0.6), usable at `describe_index` state `Finished` with no pending rows | type, required client-side (pymilvus refuses the row against the server's schema before sending it; server-side refusal checked at the first smoke run); unique not supported; describe built-in; type change and rename emulated; add-with-default built-in; index built-in |
| Write | batched `insert`; nested JSON as dynamic-field keys; CSV parsed in the client; a payload-only table gets a 2-d placeholder vector (Milvus requires a vector field) with a FLAT index, loaded at creation so inserts are queryable as growing segments | built-in; CSV client-side |
| Aggregations | query aggregation, new in 3.0: `group_by_fields` with `count(*)`, `sum`, `avg`, `min`, `max` in `output_fields`; count distinct = number of groups | built-in; count distinct emulated |
| Traversals | Milvus has no relationships between entities | not supported |

RRF: `RRFRanker(k)` scores 1/(k + rank) with ranks from 1, the suite's definition with k = 60. DBSF: Milvus has no DBSF. `WeightedRanker` normalises each leg's scores with a fixed function per metric rather than by the leg's score distribution, so it is a different method; the "dbsf" cell is fused in the harness from Milvus's own BM25 and dense scores and labelled client-side. `WeightedRanker` is not measured.

Query aggregation is described in [From retrieval to structured results: aggregation and ORDER BY in Milvus 3.0](https://milvus.io/blog/from-retrieval-to-structured-results-aggregation-and-order-by-in-milvus-30.md).

## Durability (class B)

An insert is written to the Woodpecker WAL, which batches entries and syncs them to object storage (MinIO) at most `woodpecker.logstore.segmentSyncPolicy.maxInterval` = 200 ms apart (`configs/milvus.yaml`, v3.0.5). In smoke runs a single-row insert is acknowledged well within that interval, so the acknowledgement does not wait for the sync (TODO (greenfield smokes): re-measure and cite the values from that run's results directory.): an acknowledged insert can be lost if the process stops within the batching window. The suite files Milvus under class B. This is inferred from the configuration and the observed latency, not from the Woodpecker source, and the vendor is asked to confirm it. etcd (metadata) fsyncs each commit; MinIO's own fsync behaviour is not examined here.

## Disclosed limits

- **Exact search on an ANN index:** Milvus has no per-query exact mode on HNSW, so the filtering area's "exact" cells are not supported; FLAT is the exact series in the vector area.
- **IVF sweep:** `nprobe` = ef/8 maps the suite's sweep onto IVF's search breadth (2…64 at full scale).
- **The vector leg of hybrid search** uses HNSW (default build) with `ef` = max(128, 4 × limit).
- `bulk_insert` from Parquet/JSON files in object storage is not yet a series.
