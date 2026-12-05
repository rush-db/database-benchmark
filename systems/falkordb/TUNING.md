# FalkorDB 6.2.1: tuning

**Image:** `falkordb/falkordb:6.2.1` (digest in `digests.lock`; the bare version tag runs Valkey 9.2.0 since 6.2.0, `-redis` tags run Redis 8.10.2; tags have no `v` prefix) · **Licence:** SSPLv1 or AGPLv3, at the user's choice (since 6.2.0; earlier releases SSPLv1 only) · **Durability class:** B

**Upgrade from 6.0.4 (2026-12-02).** Read against the [v6.2.0](https://github.com/FalkorDB/FalkorDB/releases/tag/v6.2.0) and [v6.2.1](https://github.com/FalkorDB/FalkorDB/releases/tag/v6.2.1) release notes and the 6.2.1 image's `run.sh`. What changes for the suite:
- The image's server is now Valkey 9.2.0 (the vendor default; Redis 8.10.2 only on `-redis` tags). The suite takes the default. The server's arguments are passed in `VALKEY_ARGS` (the entrypoint also reads `REDIS_ARGS` when `VALKEY_ARGS` is unset); persistence, password and the healthcheck's `redis-cli` (shipped in the Valkey images) are unchanged, and every option the suite sets is a Valkey option too. The suite starts every series on an empty volume, so the Redis-to-Valkey data migration does not apply.
- The image's `FALKORDB_ARGS` default (`MAX_QUEUED_QUERIES 25 TIMEOUT 1000 RESULTSET_SIZE 10000`) is unchanged, so `compose.defaults.yml` is unchanged apart from the variable name.
- Licence: dual SSPLv1 / AGPLv3 from 6.2.0 (`LICENSE`, `LICENSE-SSPL`, `LICENSE-AGPL`).
- Planner fixes: a `MATCH` after `UNWIND` seeks per row again (6.2.1), which the adapter's `UNWIND` batches use, and anchored variable-length patterns start from the bound node (6.2.0). Write and traversal numbers from 6.0.4 are not comparable.
- Still open in 6.2.1 ([#3375](https://github.com/FalkorDB/FalkorDB/issues/3375), listed as a known issue in the release): with two or more grouping keys an aggregate can return another aggregate's value; the aggregations row below still applies, and the documented workaround (`WITH` first) is what the adapter does.
- Full-text scoring: the release notes do not mention the scorer; whether 6.2.1 still sets TF-IDF at module load is re-checked at the smoke (the text rows below were measured on 6.0.4).

**Upgrade from 4.22.3 (2026-11-11).** Read against the [v6.0.0](https://github.com/FalkorDB/FalkorDB/releases/tag/v6.0.0) to [v6.0.4](https://github.com/FalkorDB/FalkorDB/releases/tag/v6.0.4) release notes and the v6.0.4 source. Same Redis module (`graph`), `GRAPH.*` commands, Cypher and client; full-text and vector indexes now run on RediSearch 8.6.1 (was 2.6.23), with full-text scoring still TF-IDF. What changed for this adapter:

- `db.idx.fulltext.createNodeIndex` does not create an index on 6.0 (the [full-text index page](https://docs.falkordb.com/cypher/indexing/fulltext-index) warns that the procedure form fails; with one map argument it is accepted and does nothing, `graph/src/runtime/functions/procedures.rs`). The adapter uses the DDL form, `CREATE FULLTEXT INDEX FOR (n:L) ON (n.title, n.body) OPTIONS {language, stopwords}`.
- On 6.0 a label's language and stop words are fixed by its first index: with a range or vector index already on the label, custom `stopwords` are dropped without an error (same page; `graph/src/index/indexer.rs`). The text collection therefore gets no index before the load, and after it the full-text index first, then the `doc_id` range index, then the vector index.
- Configuration (`THREAD_COUNT`, `OMP_THREAD_COUNT`, `TIMEOUT*`, `RESULTSET_SIZE`, `IMPORT_FOLDER`, `MAX_QUEUED_QUERIES`), `vecf32`, `CREATE VECTOR INDEX`, `db.idx.vector.queryNodes`, `LOAD CSV` and `allShortestPaths` are unchanged. New on 6.0: undirected `shortestPath()` (now the shortest-path route, see Traversals). The image's `FALKORDB_ARGS` is unchanged (`MAX_QUEUED_QUERIES 25 TIMEOUT 1000 RESULTSET_SIZE 10000`); the tuned stack no longer keeps its queue cap (see `MAX_QUEUED_QUERIES` below). `redis-server` now runs as the unprivileged `falkordb` user (v6.0.2), so the read-only data mount must be world-readable (it is).

**Client:** the official `falkordb` Python client over the Redis protocol, one connection per adapter. All suite data lives in one graph key (`rbench`); `reset()` deletes it, which drops its nodes, edges and indexes.

**Client encoding (CHARTER §12):** FalkorDB documents vectors as `vecf32([...])` ([Vector index](https://docs.falkordb.com/cypher/indexing/vector-index.html)), and the official client sends parameters as a `CYPHER k=v ...` text header (`falkordb/helpers.py`, v1.8.1), so vectors travel as text; there is no binary path. The client round-trip floor is recorded next to every latency.

## Persistence and durability

FalkorDB is a Redis module and keeps the graph in memory. Redis' defaults (RDB snapshots only, AOF off) would be class C. The run follows FalkorDB's own "balanced" production profile instead ([Data durability](https://docs.falkordb.com/operations/durability/)), which the page recommends for most production use:

```conf
save 900 1
save 300 10
save 60 1000
appendonly yes
appendfsync everysec
```

With `appendfsync everysec` the AOF is fsynced once a second, so up to one second of acknowledged writes can be lost on a crash (the page's own figure). That is batched commit, class B; the window is about one second rather than milliseconds, which is stated next to every write result. The vendor's "maximum durability" profile (`appendfsync always`, class A) is not part of this configuration.

## Settings changed from the shipped defaults

| Setting | Default (image) | Benchmark value | Why | Source |
|---|---|---|---|---|
| Redis `appendonly` / `appendfsync` | `no` / — | `yes` / `everysec` | Vendor's balanced production profile (above) | [Data durability](https://docs.falkordb.com/operations/durability/) |
| Redis `save` | Redis default | `900 1 300 10 60 1000` | Same profile | as above |
| Redis `requirepass` | none | `rbench-password` | Fixed benchmark credentials (via `REDIS_ARGS`) | [Configuration](https://docs.falkordb.com/getting-started/configuration) |
| `THREAD_COUNT` | system logical cores | `DB_CPUS` (8) | "equivalent to the maximum number of queries that can be processed concurrently"; set to the container's CPU set | [Configuration](https://docs.falkordb.com/getting-started/configuration) |
| `OMP_THREAD_COUNT` | defined by GraphBLAS | `DB_CPUS` (8) | Parallelism inside one query, tuned separately from `THREAD_COUNT` as the page advises; set to the container's CPU set | as above |
| `TIMEOUT` | `1000` ms (set in the image's `FALKORDB_ARGS`) | not set (`TIMEOUT_DEFAULT` / `TIMEOUT_MAX` stay `0`, off) | Full-scale loads, scans and aggregations run longer than one second; `TIMEOUT` is deprecated in favour of `TIMEOUT_DEFAULT` / `TIMEOUT_MAX` | as above |
| `RESULTSET_SIZE` | `10000` (image) | `-1` (unlimited) | Pure filter reads at 50% selectivity and multi-hop neighbourhoods return more than 10,000 rows at full scale; a truncated result would be scored wrong | as above |
| `IMPORT_FOLDER` | `/var/lib/FalkorDB/import/` | `/bench-data/` (the read-only mount of the suite's data) | `LOAD CSV FROM 'file://…'` reads relative to this folder | as above, [LOAD CSV](https://docs.falkordb.com/cypher/load-csv) |
| `MAX_QUEUED_QUERIES` | `25` (set in the image's `FALKORDB_ARGS`) | not set: the documented default, "effectively unlimited (config value of `UINT64_MAX`)"; the 6.0.4 engine's own default is 10,000 (`src/config.rs`) | The cap counts queries waiting in the thread pool plus every graph's write queue, so 32 concurrent writers on one graph exceed 25 by design (`Max pending queries exceeded`, seen in every repetition). The 25 is an image setting, not a documented recommendation; the docs say the cap only "reduces the memory overhead of pending queries on an overloaded server" | [Configuration: MAX_QUEUED_QUERIES](https://docs.falkordb.com/getting-started/configuration) |
| `BROWSER` | `1` | `0` | The bundled browser UI is a separate Node.js process; the docs recommend the browser-less image for production | [Configuration](https://docs.falkordb.com/getting-started/configuration), [Docker](https://docs.falkordb.com/operations/docker) |

`maxmemory` is not set (Redis default: no limit); the container's `DB_MEM` limit applies. `compose.defaults.yml` restores the image's `FALKORDB_ARGS` (including `MAX_QUEUED_QUERIES 25`, so the 32-writer series is expected to fail there as shipped) and Redis persistence defaults for the "defaults" series, keeping only the password and the import folder.

The docs now point production users at the `falkordb/falkordb-server` image (no browser) ([Docker](https://docs.falkordb.com/operations/docker)); `falkordb-server:6.0.4` exists. The suite keeps `falkordb/falkordb:6.2.1` with `BROWSER=0`, which runs the same server binary; switching images is left for the vendor review.

The docs give `RESULTSET_SIZE` a default of 10,000, which is the image's value; the 6.0.4 engine's own default is -1 (unlimited). The suite sets -1 either way.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | Vectors stored with `vecf32()` in the batched `UNWIND` (a plain list is not indexed). `CREATE VECTOR INDEX FOR (n:L) ON (n.embedding) OPTIONS {dimension, similarityFunction: 'cosine'}` (HNSW build parameters left at the documented defaults) created after the load and awaited until `db.indexes()` reports `OPERATIONAL`. Query: `CALL db.idx.vector.queryNodes(label, 'embedding', n, vecf32($q)) YIELD node, score` (score is a distance). Exact series: `vec.cosineDistance` over a `MATCH`, ordered | built-in |
| Filtering | Post-filter: `queryNodes` returns n candidates, then `WHERE` on the node (the vector index page lists "No support for filtering"). Range indexes (`CREATE INDEX FOR (n:L) ON (n.field)`) for the indexed series and for pure filter reads | built-in |
| Text | `CREATE FULLTEXT INDEX FOR (n:L) ON (n.title, n.body) OPTIONS {language: 'english', stopwords: [...]}` (RediSearch), created after the load and before any other index on the label (above). Language English is FalkorDB's default; the stop-word list is RediSearch's default English list, which FalkorDB otherwise leaves empty (`db.indexes()` reports `stopwords: []` for an index created without the option). "default" and "english" are therefore the same configuration. Query: `db.idx.fulltext.queryNodes(label, $q)` with the query's terms as RediSearch optional terms (`~a ~b ~c`: any term matches, more matches rank higher), punctuation dropped; top k by score. Chosen by `probes/falkordb-text-query.py` on 4.22.3 and again on 6.0.4: stop words with optional terms scored best of the documented forms (union, intersection, optional terms, union plus optional terms, each with and without stop words); union plus optional terms was as good and slower, and one `content` property gave no gain. Optional terms with stop words stay the route | built-in |
| Hybrid | Client-side: the harness fuses the full-text leg and the vector leg, both with scores (RRF and DBSF; vector score = 1 − cosine distance). FalkorDB has no built-in fusion | client-side |
| Schema | No built-in procedure returns per-label properties with types (`db.labels()`, `db.propertyKeys()` and `db.meta.stats()` give names and counts only), so one Cypher scan reports them: `MATCH (n) UNWIND labels(n) AS label UNWIND keys(n) AS key RETURN label, key, collect(DISTINCT typeOf(n[key]))` | emulated |
| Schema (series 2-6) | Enforcement: `GRAPH.CONSTRAINT CREATE rbench UNIQUE NODE <label> PROPERTIES 1 <prop>` (and `MANDATORY`), each UNIQUE after its exact-match index, created asynchronously and awaited until `db.constraints()` says `OPERATIONAL` ([GRAPH.CONSTRAINT CREATE](https://docs.falkordb.com/commands/graph.constraint-create.html)); a violating write fails with "unique/mandatory constraint violation …" (`graph/src/runtime/pending.rs`, v6.0.4), mapped to a rejection. Type: **not supported**, there is no type constraint. Clean describe: `db.labels()`, `db.constraints()`, `db.indexes()` and, since no procedure gives per-label properties or relationship endpoints ([Procedures](https://docs.falkordb.com/cypher/procedures.html)), two full Cypher scans: `labels(n), keys(n), typeOf(n[k])` and distinct `labels(a), type(r), labels(b)`; five round trips. No primary key, so the key is reported as unique and required. Changes: harness-driven `MATCH … WITH n LIMIT 10000 SET …` batches until none is left (no `CALL … IN TRANSACTIONS`); the new field gets a MANDATORY constraint once filled. Index: `CREATE INDEX`, populated in the background, usable once `db.indexes()` says `OPERATIONAL` (`graph/src/runtime/functions/procedures.rs`, v6.0.4) | required, unique, index: built-in; describe, changes: emulated; type: not supported |
| Write | Nested JSON as a graph: customer node `-[:HAS_ORDER]->` order nodes `-[:HAS_ITEM]->` item nodes, one `UNWIND $rows` with nested `FOREACH` per batch. Rows: `UNWIND $rows AS r CREATE (x:trips) SET x = r`. CSV, two series: `CSV bulk` is `LOAD CSV WITH HEADERS FROM 'file://…'` with explicit `toInteger`/`toFloat`, one statement; `CSV bulk (falkordb-bulk-insert)` is the vendor's [bulk loader](https://docs.falkordb.com/integration/bulk-loader) (`falkordb-bulk-loader` 1.2.0 on PyPI, run by the harness as `falkordb-bulk-insert rbench -u redis://… -N trips trips.csv`), which parses the CSV on the client and sends binary `GRAPH.BULK` batches ([GRAPH.BULK spec](https://docs.falkordb.com/design/bulk-spec)). It only creates a new graph, so it loads into the graph key the series' `reset()` has just deleted. Its default (schemaless) mode infers each value's type, which gives the same types as the `LOAD CSV` casts for this file; buffer sizes are the tool's defaults. Its time includes the client-side CSV parsing | built-in |
| Aggregations | Cypher `count(*)`, `sum`, `avg`, `min`, `max`, `count(DISTINCT …)` | built-in |
| Traversals | `(s)-[:KNOWS*1..h]-(m) … RETURN DISTINCT`, filter on the end node. Shortest path: `MATCH (s …), (t …) WITH s, t, shortestPath((s)-[:KNOWS*1..6]-(t)) AS p RETURN length(p)`, undirected. 4.x accepted directed patterns only, so `allShortestPaths(...) LIMIT 1` was used; the 6.0 engine evaluates an undirected `shortestPath()` with a bidirectional breadth-first search over both edge directions (`eval_shortest_path` in `graph/src/runtime/eval.rs` at v6.0.4), and the [path functions](https://docs.falkordb.com/cypher/functions) page puts no direction restriction on the pattern. `probes/falkordb-shortest-path.py` (dev graph 100K nodes / 1.26M edges, the area's 200 pairs, every length checked against BFS): `shortestPath` and `allShortestPaths ... LIMIT 1` were both always correct, `shortestPath` far faster. `algo.SPpaths` (4.22.3) took seconds to minutes per pair. Edges stored once. Range index on `node_id` before the load | built-in |

Every label gets a range index on `doc_id` / `node_id` before its data is loaded ([Range index](https://docs.falkordb.com/cypher/indexing/range-index)). Sources for the routes: [Vector index](https://docs.falkordb.com/cypher/indexing/vector-index), [Full-text index](https://docs.falkordb.com/cypher/indexing/fulltext-index), [Indexing](https://docs.falkordb.com/cypher/indexing/), [Path functions](https://docs.falkordb.com/cypher/functions.html), [SPpaths](https://docs.falkordb.com/algorithms/sppath).

## Vector series

| Series | Build | Sweep |
|---|---|---|
| `exact` | none (brute force) | — |
| `hnsw (index defaults)` | `M 16`, `efConstruction 200`, `efRuntime 10`: the documented defaults, no option set ([Vector index](https://docs.falkordb.com/cypher/indexing/vector-index)) | candidates |

HNSW build parameters are FalkorDB's documented defaults (suite rule since 2026-11-11); the earlier `hnsw (M 16, efConstruction 128)` series is dropped. `efRuntime` is set when the index is created; the vector index page says it "can be adjusted per-query" but gives no syntax, and 6.0.4's `queryNodes` takes exactly four positional arguments (label, attribute, k, vector; `graph/src/runtime/ops/node_by_vector_scan.rs`). The HNSW search considers at least k candidates, so the sweep varies the k asked of `queryNodes` (the candidate count) over the suite's ef values and keeps the top 10.

## Disclosed limits

- Graph in memory; class B durability with a window of about one second (above).
- Vector search is post-filtered: at low selectivity fewer than 10 of the n candidates pass the filter, which shows as lower recall.
- Full-text scoring is TF-IDF; FalkorDB exposes no scorer option. RediSearch 8.6 defaults to BM25STD, but FalkorDB 6.0 sets the default scorer back to TFIDF at module load for score compatibility with 4.x (`src/module_init.rs`, `RediSearch_SetDefaultScorer("TFIDF")`), with no configuration parameter, index option or `queryNodes` argument to change it ([v6.0.0 notes](https://github.com/FalkorDB/FalkorDB/releases/tag/v6.0.0): "Full-text scoring still defaults to TFIDF"). Text results are labelled TF-IDF.
- Aggregations: FalkorDB 6.0.4 returned, and 6.2.1 still returns (known issue #3375), a wrong value for `RETURN n.a AS a, n.b AS b, count(*) AS c, min(n.x) AS m` (two grouping keys read from node properties and two aggregates): the second aggregate repeats the first (`min_fare` = the count; with the aggregates swapped, `n` = the minimum). One grouping key, one aggregate, or the keys projected in a `WITH` first give the right values. For queries with two grouping keys the adapter therefore projects the keys in a `WITH` first (`MATCH (n:trips) … WITH n, n.a AS a, n.b AS b RETURN a, b, count(*), min(n.x)`), plain Cypher that returns the right values (found 2026-11-11, smoke data; to be reported to FalkorDB).
- Schema introspection is a full scan (emulated), not a catalog lookup.
- Hybrid fusion is computed in the harness; its latency includes both round trips.

## Open issue for vendor review: full-text quality on sentence-long queries

On BEIR SciFact (5,183 documents, 300 queries), FalkorDB's full-text nDCG@10 was far below a reference BM25 computed in the harness over the same corpus and qrels, and below FalkorDB's own vector leg (first seen on 4.22.3, still so on 6.0.4). TODO (greenfield smokes): re-measure and cite the values from that run's results directory. Findings so far:

- Space-separated terms intersect (all must match), which returned almost nothing. A union, `a|b|c`, was barely better.
- FalkorDB creates full-text indexes with an empty stop-word list, so "of" matches every document. With the index `stopwords` option set to RediSearch's default English list and the terms sent as optional terms (`~a ~b ~c`), nDCG@10 improved but stayed far below the reference; this is now the adapter's route, on 4.22.3 and on 6.0.4 (RediSearch 8.6.1).
- Why a union ranks badly (from FalkorDB v4.22.3 and its RediSearch fork; 6.0.4 pins the same scorer): `queryNodes` always uses the `TFIDF` scorer, and TF-IDF divides a document's score by `slop`, the summed distance between consecutive matched terms. Documents that match more terms of a sentence usually have a larger slop.
- A union's score does not add up the per-term scores: adding `of|a` to `vitamin|homocysteine` drops the best relevant document below a non-relevant one. FalkorDB exposes no scorer option (`TFIDF`, `BM25`, ...), so this cannot be configured from Cypher.

Not tried, because they are client-side emulation rather than FalkorDB's search: one query per term with scores summed in the harness, or term weights. Until FalkorDB maintainers confirm the right query form, text results for FalkorDB are reported with this note and are not compared on quality.
