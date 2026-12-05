# Redis 8.12.0: tuning

**Image:** `redis:8.12.0` (Docker official image; digest in `digests.lock`; compose.yml runs it by that digest) · **Licence:** tri-licence RSALv2 / SSPLv1 / AGPLv3, at the user's choice (`LICENSE.txt` at tag 8.12.0, unchanged since 8.10.3); none of the three restricts publishing benchmark results · **Durability class:** B

**Client:** `redis-py` (installed with the FalkorDB client), raw `FT.*` commands through `execute_command`, RESP2 (set explicitly: redis-py 8 defaults to RESP3), one connection per adapter.

**Client encoding (CHARTER §12):** vectors as raw little-endian FLOAT32 bytes in a HASH field and as query parameters (`PARAMS ... vec <bytes>`), the encoding the Query Engine stores.

**Version:** 8.10.3 (2026-10-26) is the latest release at least two weeks old (checked 2026-11-26; 8.12.0 came out on 2026-11-22). Re-checked when the run is queued. 8.12 adds SQ8 compression for HNSW, which would be a quantized series then.

**Status:** smoked at the previous pin on 2026-11-29 (every area ran) and at this pin on 2026-12-02.

**Upgrade from 8.10.3 (2026-12-02).** Read against the 8.12.0 and 8.12-rc1 to rc3 release notes: no default the suite relies on changes. New and not used: SQ8 compression for HNSW fields (an opt-in index option; a candidate series once the method takes it), `EXPLAINSCORE` for `FT.HYBRID`. `FT.ALTER ... SCHEMA ADD` no longer reindexes unnecessarily and no longer crashes concurrent queries with `search-workers` > 0.

## Server settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `appendonly` | `no` | `yes` | Persistence is set explicitly, so the write results have a durability class: every write is logged | [Persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) |
| `appendfsync` | `everysec` | `everysec` (stated) | The documented default and recommended policy; durability class B: up to 1 s of acknowledged writes can be lost | same |
| `save` | RDB snapshots on a schedule | `""` (off) | The AOF is the persistence; a snapshot fork during a timed series would add a pause no other class-B system pays | same |
| `requirepass` | none | a fixed benchmark password | Not reachable without it; no effect on speed | [Security](https://redis.io/docs/latest/operate/oss_and_stack/management/security/) |

| `search-workers` | `0` (queries and index builds on the main thread) | `6` = floor(0.8 × `DB_CPUS`) (`REDIS_SEARCH_WORKERS`) | "The number of worker threads to use for query processing and background tasks." Redis's sizing for vertical scaling of Redis Search leaves 20% of the CPUs to Redis itself and gives the rest to search workers, floor(0.8 × CPUs), with 8 CPUs → `WORKERS 6` as its worked example. Every profile gives the database 8 CPUs | [Configuration: search-workers](https://redis.io/docs/latest/develop/ai/search-and-query/administration/configuration/#search-workers), [Query performance factor](https://redis.io/docs/latest/operate/oss_and_stack/stack-with-enterprise/search/query-performance-factor/) |

`io-threads` stays at its default of 1. `redis.conf` recommends threaded I/O "only if you actually have performance problems, with Redis instances being able to use a quite big percentage of CPU time, otherwise there is no point in using this feature"; the suite's measured series are single-client latencies and a few concurrent writers, and on 8 CPUs the search workers already take 6 ([redis.conf, threaded I/O](https://github.com/redis/redis/blob/8.12.0/redis.conf)). Decided 2026-12-02 (before, both were left at their defaults pending this check).

`compose.defaults.yml` removes the persistence rows above and `search-workers` for the "defaults" series (AOF off, RDB snapshots on the default schedule), so its write results have no durability class.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | One HASH per vector (`<collection>:<id>`, field `embedding`), one `FT.CREATE ... ON HASH` index declared before the load (records are indexed as they arrive; the clock stops when `FT.INFO` reports indexing done). Exact series: a `FLAT` vector field (the engine's brute-force index). HNSW at the documented defaults (`M` 16, `EF_CONSTRUCTION` 200), `EF_RUNTIME` swept per query (`KNN k @embedding $vec EF_RUNTIME n`, `DIALECT 2`) | built-in |
| Filtering | Payload fields declared in the same index as `NUMERIC` (int, float) or `TAG` (str, bool as `true`/`false`, `CASESENSITIVE`); the filter is the KNN query's pre-filter (`(@tenant:[0 99])=>[KNN ...]`). An `IN` over integers is sent as one range per run of consecutive values. Pure filter reads: `FT.SEARCH ... NOCONTENT`. A field outside the index cannot be filtered on, so the "no payload index" series is not supported. The exact filtered series runs on the HNSW collection with `HYBRID_POLICY ADHOC_BF` in the KNN clause: brute force over the keys the filter selects (vector search docs, "Runtime query parameters") | built-in |
| Text | `TEXT` fields `title` and `body`; `FT.SEARCH ... SCORER BM25STD` (the default scorer since 8.4). The query is the disjunction of its words (`(w1 \| w2 \| ...)`), since the query language intersects terms by default. The default analyzer already stems English, so there is one analyzer series | built-in |
| Hybrid | `FT.HYBRID` (since 8.4): `SEARCH` leg (BM25STD) and `VSIM ... KNN K 40` leg, `COMBINE RRF CONSTANT 60 WINDOW 40`. DBSF is fused in the harness (`COMBINE LINEAR` is a weighted sum, not DBSF). The document collection's vector field is `FLAT` (exact) | built-in (RRF), client-side (DBSF) |
| Schema | No catalog for JSON documents: a `SCAN` of up to 1,000 JSON keys per key prefix, then `JSON.OBJKEYS` and `JSON.TYPE` per field, pipelined | emulated |
| Schema (series 2-6) | Records are JSON documents `<entity>:<key>` (`JSON.SET`, which keeps value types; hash fields are untyped strings). Enforcement of type, required and unique: not supported (keys and JSON documents are schemaless; an FT index counts values it cannot index, `hash_indexing_failures` in [FT.INFO](https://redis.io/docs/latest/commands/ft.info/), and never refuses a write). Declared secondary indexes: `FT.CREATE <entity> ON JSON PREFIX 1 <entity>: SCHEMA $.f AS f TAG|NUMERIC`. Clean describe: `FT._LIST` and `FT.INFO` per index (prefix and attributes: the indexes), then a `SCAN` of JSON keys and `JSON.GET` of up to 1,000 documents per prefix (fields and types from the sample, `schema_sample` recorded). Changes: `SCAN MATCH <entity>:*` pages with pipelined `JSON.GET` and `JSON.SET` (type change), `JSON.SET` + `JSON.DEL` (rename; an FT index on the old path is dropped and created on the new one) or `JSON.SET ... NX` (add-with-default; not indexed, so no `FT.ALTER`). Index: [FT.CREATE](https://redis.io/docs/latest/commands/ft.create/) over the existing keys, usable when `FT.INFO` reports `indexing` 0 and `percent_indexed` 1 | enforcement not supported; describe emulated (sampled); changes emulated; index built-in |
| Write | Nested JSON: one `JSON.SET` per customer (orders and items embedded), pipelined per batch. CSV: parsed in the harness, one `HSET` per row, pipelined in batches of 1,000 (Redis has no server-side CSV loader). Rows: pipelined `HSET`s; a single-row commit is one `HSET` | built-in / client-side (CSV) |
| Aggregations | Schema-first: `create_table` declares an index over the table's key prefix, every column `SORTABLE` `NUMERIC` or `TAG`; queries are `FT.AGGREGATE ... GROUPBY ... REDUCE` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, exact `COUNT_DISTINCT`) | built-in |
| Traversals | Not supported (no graph model in Redis Open Source 8; RedisGraph reached end of life) | not supported |

**Quantized series (METHOD.md §4):** HNSW with `TYPE FLOAT16` (vectors stored and sent as half precision; f16), and SVS-VAMANA (Redis 8.2+) with `COMPRESSION LVQ8` at default build parameters, the search window `SEARCH_WINDOW_SIZE` swept like `EF_RUNTIME`. In Redis Open Source, Intel's LVQ and LeanVec are not available and `COMPRESSION` falls back to 8-bit scalar quantization ([Vectors](https://redis.io/docs/latest/develop/ai/search-and-query/vectors/)), so the series is labelled sq8. HNSW `COMPRESSION SQ8` arrives in 8.12, after the pin.

**Not measured:** `SVS-VAMANA` (8.2+): its LVQ/LeanVec compression is not in Redis Open Source and falls back to 8-bit scalar quantization; a candidate quantized series. Vector sets (`VADD`/`VSIM`): a separate data type without payload filtering through the Query Engine; an optional extra series later.
