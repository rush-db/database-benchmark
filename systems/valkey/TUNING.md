# Valkey 9.1.3 (valkey-bundle 9.1.4): tuning

**Image:** `valkey/valkey-bundle:9.2.0` (Valkey 9.2.0 with valkey-search 1.3.0 and valkey-json 1.1.0, as `INFO` and `MODULE LIST` report them in the image; digest in `digests.lock`; compose.yml runs it by that digest) · **Licence:** BSD-3-Clause (Valkey `COPYING` at 9.1.3, valkey-search `LICENSE` at 1.2.1); no restriction on publishing benchmark results · **Durability class:** B

**Client:** `redis-py` (installed with the FalkorDB client; Valkey speaks the same protocol), raw `FT.*` commands through `execute_command`, RESP2 (set explicitly: redis-py 8 defaults to RESP3), one connection per adapter. The module version is read from `MODULE LIST`, where valkey-search packs it as `major << 16 | minor << 8 | patch` (`ValkeyVersion`, valkey-search `vmsdk/src/utils.h`; 66049 is 1.2.1).

**valkey-search 1.2.1 grammar** (`docs/commands/ft.search.md`, `ft.aggregate.md`, `docs/topics/search-query.md` at tag 1.2.1), which changes a route from Redis: KNN replies come in distance order and `SORTBY` takes index fields only, so the KNN query sends no `SORTBY` on the distance alias; a non-vector query has no match-all (`*` exists only in the pure-vector form), so "every key" is the negation of a tag match no key holds (`-@<tag>:{rbench_matches_no_key}`; "negative queries return all keys that don't match the query", keys without the field included); `FT.AGGREGATE` works on the fields it `LOAD`s, so every grouped or reduced field is loaded; `GROUPBY` needs a property, so an aggregate over all rows groups on a constant (`APPLY "1" AS __all GROUPBY 1 @__all`).

**Client encoding (CHARTER §12):** vectors as raw little-endian FLOAT32 bytes in a HASH field and as query parameters (`PARAMS ... vec <bytes>`), the encoding valkey-search stores.

**Version:** valkey-bundle 9.2.0 (2026-11-19: Valkey 9.2.0, valkey-search 1.3.0, valkey-json 1.1.0) is the latest bundle at least two weeks old on 2026-12-16, the planned run date (checked 2026-12-02). valkey-search 1.3.0 adds BM25STD relevance scoring, `FT.HYBRID`, FLOAT16 vectors and lower memory per vector. The adapter reads the module version at connect: on 1.2.x text and hybrid are not supported, because a 1.2 text query is a filter with no ranking ("Relevance scoring requires Valkey Search 1.3.0 or later", [search scoring](https://valkey.io/topics/search-scoring/)).

**Status:** smoked at the previous pin on 2026-11-29 (every area ran) and at this pin on 2026-12-02.

**Upgrade from bundle 9.1.4 (2026-12-02).** Valkey 9.2.0, valkey-search 1.3.0 (GA 2026-11-18), valkey-json 1.1.0. valkey-search 1.3 brings what the adapter waited for: BM25STD relevance scoring (the text area is now served, ranked), `FT.HYBRID` (the hybrid area on the server), `FLOAT16` vectors (the f16 series, METHOD §4) and filtered-KNN execution strategies. FT.SEARCH results without `SORTBY` are now ranked by score. The minimum Valkey core is 9.1.0. `COPYING` was reformatted at 9.2.0 and is still BSD-3-Clause.

## Server settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `appendonly` | `no` | `yes` | Persistence is set explicitly, so the write results have a durability class: every write is logged | [Persistence](https://valkey.io/topics/persistence/) |
| `appendfsync` | `everysec` | `everysec` (stated) | The documented default and recommended policy; durability class B: up to 1 s of acknowledged writes can be lost | same |
| `save` | RDB snapshots on a schedule | `""` (off) | The AOF is the persistence; a snapshot fork during a timed series would add a pause no other class-B system pays | same |
| `requirepass` | none | a fixed benchmark password | Not reachable without it; no effect on speed | [Security](https://valkey.io/topics/security/) |

| `search.reader-threads`, `search.writer-threads` | the physical CPU cores of the machine | `DB_CPUS` (8) | The documented default sizes each pool to the host's physical cores, which on a host with more cores than the container's cpuset oversubscribes the database's CPU budget (32 threads on 8 CPUs on a 16-core VM). The pools are set to the CPUs the database may use, the default's intent for a machine of that size; both pools are resized at runtime by the module | [valkey-search configurables](https://github.com/valkey-io/valkey-search/blob/1.3.0/docs/topics/search-configurables.md) |

| `search.max-nonvector-search-results-fetched` | `100000` | `20000000` | A non-vector query keeps at most this many matches per shard and "drops the additional matches without returning an error"; `SORTBY`, `LIMIT`, aggregation stages and reducers "operate on the retained keys and cannot recover dropped matches". At the default, an aggregation over the 1M-row dev table (10M at full scale) groups 100,000 rows and returns wrong counts. The value covers the full-scale table twice | [valkey-search configurables](https://github.com/valkey-io/valkey-search/blob/1.3.0/docs/topics/search-configurables.md), [query language: result limit](https://github.com/valkey-io/valkey-search/blob/1.3.0/docs/topics/search-query.md) |
`io-threads` stays at its default of 1, as for Redis (whose `redis.conf` guidance Valkey's keeps): threaded I/O pays off only for an instance CPU-bound on client traffic, and the measured series are single-client latencies and a few concurrent writers. Decided 2026-12-02 (before, all three were left at their defaults pending this check). The bundle's entrypoint loads every bundled module (search, JSON, bloom, LDAP); bloom and LDAP are unused.

`compose.defaults.yml` removes the persistence rows above and the thread-pool row for the "defaults" series (AOF off, RDB snapshots on the default schedule), so its write results have no durability class.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | One HASH per vector (`<collection>:<id>`, field `embedding`), one `FT.CREATE ... ON HASH` index declared before the load (records are indexed as they arrive; the clock stops when `FT.INFO` reports indexing done). Exact series: a `FLAT` vector field (the engine's brute-force index). HNSW at the documented defaults (`M` 16, `EF_CONSTRUCTION` 200), `EF_RUNTIME` swept per query (`KNN k @embedding $vec EF_RUNTIME n`, `DIALECT 2`) | built-in |
| Filtering | Payload fields declared in the same index as `NUMERIC` (int, float) or `TAG` (str, bool as `true`/`false`, `CASESENSITIVE`); the filter is the KNN query's pre-filter (`(@tenant:[0 99])=>[KNN ...]`). An `IN` over integers is sent as one range per run of consecutive values. Pure filter reads: `FT.SEARCH ... NOCONTENT`. A field outside the index cannot be filtered on, so the "no payload index" series is not supported. The exact filtered series is not supported: it runs on the HNSW collection, and valkey-search 1.2.1 documents exact KNN only as a `FLAT` index, with no brute-force query policy | built-in |
| Text | `TEXT` fields `title` and `body`; `FT.SEARCH ... SCORER BM25STD` (valkey-search 1.3+; the only scorer, and the default). The query is the disjunction of its words (`(w1 \| w2 \| ...)`), since the query language intersects terms by default. The default analyzer already stems English, so there is one analyzer series | built-in on 1.3, not supported on 1.2 |
| Hybrid | `FT.HYBRID` (valkey-search 1.3+; grammar as Redis, `LIMIT` after `PARAMS`): `SEARCH` leg (BM25STD) and `VSIM ... KNN K 40` leg, `COMBINE RRF CONSTANT 60 WINDOW 40`. DBSF is fused in the harness (`COMBINE LINEAR` is a weighted sum, not DBSF). The document collection's vector field is `FLAT` (exact) | built-in (RRF), client-side (DBSF); not supported on 1.2 |
| Schema | No catalog for JSON documents: a `SCAN` of up to 1,000 JSON keys per key prefix, then `JSON.OBJKEYS` and `JSON.TYPE` per field, pipelined | emulated |
| Schema (series 2-6) | As Redis (shared route, `adapters/_redisearch.py`): JSON documents, no rule enforced (schemaless keys; FT indexes count `hash_indexing_failures`, [FT.INFO](https://valkey.io/commands/ft.info/)), declared indexes as `FT.CREATE ... ON JSON`, clean describe from `FT._LIST`/`FT.INFO` plus a 1,000-document `SCAN` sample per prefix, changes as `SCAN` + pipelined `JSON.SET`/`JSON.DEL` (valkey-search has no `FT.ALTER`, so an index on a renamed path is dropped and created again). Index: [FT.CREATE](https://valkey.io/commands/ft.create/) backfills existing keys; usable when `FT.INFO` reports `backfill_in_progress` 0 and `state` `ready` (valkey-search reports no `percent_indexed`) | enforcement not supported; describe emulated (sampled); changes emulated; index built-in |
| Write | Nested JSON: one `JSON.SET` per customer (orders and items embedded), pipelined per batch. CSV: parsed in the harness, one `HSET` per row, pipelined in batches of 1,000 (no server-side CSV loader). Rows: pipelined `HSET`s; a single-row commit is one `HSET` | built-in / client-side (CSV) |
| Aggregations | Schema-first: `create_table` declares an index over the table's key prefix, every column `SORTABLE` `NUMERIC` or `TAG`; queries are `FT.AGGREGATE ... GROUPBY ... REDUCE` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, exact `COUNT_DISTINCT`) | built-in |
| Traversals | Not supported (no graph model) | not supported |

**Quantized series (METHOD.md §4):** none in valkey-search 1.2.1 ("currently only FLOAT32 is supported", `FT.CREATE` at 1.2.1). The shared adapter declares HNSW `TYPE FLOAT16`, which valkey-search 1.3 adds; on 1.2.1 it is recorded as not supported. There is no SVS-VAMANA index.

**Not measured:** FLOAT16 vectors (valkey-search 1.3), a candidate series after the re-pin.
