# Relate 1.5.0: tuning

**Binary:** `relate-linux-amd64` from the GitHub release [v1.5.0](https://github.com/relatedb/relate/releases/tag/v1.5.0) (2026-12-01, tag commit `ce27163e`, the newest release at least two weeks old on 2026-12-16), SHA-256 `fc4eec69a6bd1d6ece7a08fb058171d932aeee0ab4c53b6b8be194263a59dd1c`, the checksum in the release's `SHA256SUMS` and the asset digest GitHub reports (the SSHSIG signature of the manifest was verified for 1.2.0 and not re-verified for 1.5.0). · **Licence:** Apache-2.0 · **Durability class:** A · **Deployment:** client-server, `relate serve` in a container

Docs read: the docs at [relatedb.ai](https://relatedb.ai/) for 1.2.0 (the site's `softwareVersion` 1.2.0, modified 2026-11-20), and the reference docs in the repository at tag `v1.2.0` (`docs/`, commit `e0ea5364`): `README.md`, `docs/limitations.md`, `docs/reference/bolt-server.md`, `docs/reference/cli-flags.md`, `docs/reference/cypher-syntax.md`, `docs/api/cli/spec.md`, `docs/guides/storage-engine.md`, `docs/guides/vector-similarity.md`, `docs/guides/import-csv.md`. Source was read only to confirm full-text scoring (`relate/relate-executor/src/exec/fulltext.rs`).

**Upgrade from 1.2.0 (2026-12-02).** Read against the [v1.3.0](https://github.com/relatedb/relate/releases/tag/v1.3.0), [v1.4.0](https://github.com/relatedb/relate/releases/tag/v1.4.0) and [v1.5.0](https://github.com/relatedb/relate/releases/tag/v1.5.0) release notes; the docs listed above were read at 1.2.0 and are re-read before the run. What changes for the suite:
- 1.4.0: `serve` now has a default statement timeout of 30 s on the network surfaces (before, statements ran unbounded). The suite starts it with `--query-timeout-secs 0`, the vendor's documented setting for statements that legitimately need longer, so the server never cuts a statement off before the harness's own request timeout or settle limit, as for every system (row below).
- 1.4.0: large results stream over Bolt in bounded batches instead of buffering; explicit transactions still buffer.
- 1.5.0: vector coordinates are stored packed per family ("about 45% less memory" for 384-d vectors, vector `SEARCH` about 2× faster, bulk loads about 3× faster). The memory-per-vector limit below was measured on 1.2.0 and is re-measured at the first smoke; vector and filtering stay out of scope at full scale until a measurement shows 999,000 × 1536 fits.
- 1.5.0: the Bolt server now refuses writes in READ sessions; the adapter opens write sessions for writes (no change needed).
- 1.3.0: vector index `vector.quantization.type` accepts only `SCALAR`, `BINARY` and `NONE`; the suite sets no quantization.

Relate is by Neo4j ("Relate by Neo4j", announced 2026-11-11). It is a different engine from Neo4j Community, which the suite measures separately (`systems/neo4j`).

## Client-server, not embedded, and why

Relate is first an embedded engine (a Rust crate and Python/Node/WASM packages). It also ships **its own server process**: `relate serve` hosts "the network surfaces on one open store" (Bolt 4.4 and 5.4, the HTTP Query API v2, and MCP). It is the same product binary, and the vendor documents it for driver clients ([Bolt server](https://github.com/relatedb/relate/blob/v1.2.0/docs/reference/bolt-server.md): "runs the embedded engine behind a Bolt transport, so the official Neo4j drivers can connect"). The vendor's `Dockerfile` builds a container image of exactly that command. A server process of its own is what the suite needs to run a system like every other client-server system: same container limits, same network hop, same driver as Neo4j. So Relate runs in the **client-server class**, directly comparable to the other systems, and **not** in the embedded class next to LadybugDB (CHARTER §2).

The vendor's image is pushed only to a private registry (its release workflow publishes to Amazon ECR with repository secrets; Docker Hub has no `relatedb/relate` or `relatedb/relate-bolt` repository on 2026-11-23). The suite needs an image any reader can pull, so it runs the vendor's **signed release binary, unmodified**, in the public base image `gcr.io/distroless/cc-debian13` (glibc 2.41 and libgcc only, no shell; the binary needs glibc 2.39 or newer, so Debian 12 (2.36) does not run it). That base image is pinned by digest in `digests.lock`. The binary is mounted read-only. The harness downloads it once into `.bin/`, checks it against the SHA-256 in `system.toml` before every start, and records the checksum in `env.json`. A run whose binary does not match the pin is never published (CHARTER §1).

The vendor scopes Relate as "a single user or agent per process", "not a multi-tenant server" (README, `docs/limitations.md`). It also calls its container a dev/test image because `serve` is plaintext only. The suite runs it on loopback, where plaintext changes nothing. Concurrency limits from the docs are listed under "Disclosed limits".

## Resources

The same container limits as every system: `cpuset` = `DB_CPUSET`, `mem_limit` = `memswap_limit` = `DB_MEM` (no swap). Relate has no thread-count setting; the engine sees the container's CPU set. It has no buffer pool: "The live graph is in RAM … The working set must fit in memory. There is no paging, buffer pool, or spill-to-disk" (`docs/limitations.md`). The data set must therefore fit in `DB_MEM`, with no out-of-core fallback. The optional graph-size cap (`--logical-graph-size-limit`) stays unset, its default (unlimited). The container's memory limit is the only bound.

## Durability

**Class A.** The default `--durability-mode full` "append[s] WAL, wait[s] for the group durability barrier, appl[ies], then acknowledge[s]. Acknowledged commits survive a crash" (`docs/reference/cli-flags.md`, "Durability modes"). The import guide says the same thing: "Every write that autocommits pays one WAL durability barrier under the default `full` mode — the WAL is fsync'd before the statement is acknowledged" (`docs/guides/import-csv.md`). Concurrent commits share one barrier, which is group commit, but no acknowledged commit is outside an fsync. That is class A, as for PostgreSQL. The store is a native directory (`/data/graph`) on a named volume, on the same SSD as every other system's volumes. Checkpoints to Parquet run every 300 s (the default).

"In-memory" describes where the working set lives, not commit durability. `everysecond` (can lose about a second of acknowledged writes, class B) and `snapshot` (can lose everything since the last checkpoint, class C) are opt-in and not used. `:memory:` is not used.

## Settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `--host` | `127.0.0.1` | `0.0.0.0` | A container must bind all interfaces to be reachable; the port is published on the host's loopback only. The vendor's Dockerfile does the same | `Dockerfile` (CMD), `docs/api/cli/spec.md` (`serve`) |
| `--bolt`, `--http` | unset (no surface) | `7687`, `7474` | `serve` needs at least one surface; the vendor image's ports. MCP is not started | `Dockerfile`, `docs/api/cli/spec.md` |
| `RELATE_AUTH` | a generated token | `neo4j:rbench-password` | A fixed credential for the driver, as for Neo4j | `docs/api/cli/spec.md` (`--auth`) |
| `--query-timeout-secs` | `30` (since 1.4.0) | `0` (no server-side statement timeout) | The harness applies the suite's request timeout and settle limit to every system; a server that cut statements at 30 s would fail loads and changes no other system is cut off in. `0` is the vendor's documented setting for statements that need longer | [v1.4.0 release notes](https://github.com/relatedb/relate/releases/tag/v1.4.0), `docs/api/cli/spec.md` |
| `DO_NOT_TRACK`, `RELATE_TELEMETRY` | usage metrics on in the CLI | `1`, `0` | No outbound calls from the benchmark host, as for every system. The docs say served surfaces never send metrics; both variables are set anyway | `docs/reference/cli-flags.md` ("Anonymous usage metrics"), [privacy and telemetry](https://relatedb.ai/docs/reference/privacy-and-telemetry/) |

Everything else is at its default: durability `full`, checkpoints every 300 s, `--max-connections` 128, no graph-size cap, no workspace admission limit, the expression memory cap at 256 MiB, safe mode off, no preview features (`RELATE_PREVIEW` unset). There is no separate `RBENCH_PROFILE=defaults` series: none of the changes above is a performance setting.

**Client (CHARTER §12):** the official `neo4j` Python driver over Bolt, which the vendor names for Python (`pip install neo4j`, driver v6, in `docs/reference/bolt-server.md`). It is the same driver and transport as Neo4j's adapter. Query vectors are plain float lists: the driver's packed `Vector` type needs Bolt 6, and Relate speaks Bolt 4.4 and 5.4. The no-op floor is `RETURN 1` through the driver.

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | Vectors as list properties (`SET n.embedding = r.v`, the guide's form), `UNWIND` batches. Two series, both exact. `exact`: `MATCH … ORDER BY vector.similarity.cosine(…) DESC LIMIT k`. `vector index (exact scan, no ANN)`: `CREATE VECTOR INDEX … OPTIONS {indexConfig: {vector.dimensions, vector.similarity_function}}`, queried with `SEARCH n IN (VECTOR INDEX … FOR $q LIMIT k)`. **There is no ANN index:** "A vector index is schema metadata, not an ANN structure: top-k search is an exact scan over the indexed vectors … The Neo4j HNSW tuning keys are accepted for compatibility but do not change the scan" (`docs/guides/vector-similarity.md`, ADR-0256). So the HNSW / quantized series are **not supported**, and there is no search-breadth sweep | built-in (ANN: not supported) |
| Filtering | Filtered vector search: `SEARCH … WHERE` on properties the vector index declares `WITH [...]`, "applied before the ranking and the `LIMIT`, so the filter cannot be starved" (pre-filter inside the exact scan). Filter-only reads: `MATCH … WHERE … RETURN doc_id`. The "indexed" series create range indexes (`CREATE INDEX … FOR (n:Label) ON (n.prop)`) on the payload fields | built-in |
| Text | `CREATE FULLTEXT INDEX … ON EACH [n.title, n.body]` at the default analyzer; `SEARCH n IN (FULLTEXT INDEX … FOR $q LIMIT k) SCORE AS score`. Scoring is BM25 calibrated against Neo4j's Lucene index (k1 1.2, b 0.75; `fulltext.rs`). Analyzers "are not differentiated" for stored tokens, "never stop words or stemming" (`docs/reference/cypher-syntax.md`, `fulltext.rs`). The "english" (stemmed) series is **not supported** | built-in; english: not supported |
| Hybrid | Client-side fusion (RRF and DBSF) of the full-text leg and the vector-index leg. Relate's own `COMBINE … USING WRRF` is behind the `RELATE_PREVIEW=hybrid-search` preview gate, so it is not used | client-side |
| Schema | `CALL db.schema.nodeTypeProperties()`. Schemaless: a new property is written directly | built-in |
| Schema (series 2-6) | Enforcement: `REQUIRE (n.id) IS NODE KEY` on each entity's key, `IS UNIQUE`, `IS NOT NULL` and property type constraints `IS :: INTEGER/STRING/FLOAT/BOOLEAN` ([Cypher syntax, CREATE CONSTRAINT and type constraints](https://github.com/relatedb/relate/blob/v1.2.0/docs/reference/cypher-syntax.md)); constraints are checked per statement and at commit ([Limitations](https://github.com/relatedb/relate/blob/v1.2.0/docs/limitations.md)), a violation is `ConstraintValidationFailed`, mapped to a rejection. Clean describe: the Neo4j routes, `db.schema.nodeTypeProperties()`, `SHOW CONSTRAINTS`, `SHOW INDEXES` and `db.schema.visualization()`, all implemented at 1.2.0. Changes: the type constraint is dropped and redeclared around the change, and the stored nodes are rewritten in `MATCH … WITH n LIMIT 10000 SET …` batches sent until none is left: one `CALL … IN TRANSACTIONS` statement over a populated table exceeds the fixed 100,000-pass per-statement budget (ADR-0395, [Limitations](https://github.com/relatedb/relate/blob/v1.2.0/docs/limitations.md)); the new field gets `IS NOT NULL` once filled. Index: `CREATE INDEX` names an index in the catalog; the engine's property indexes are always on and `SHOW INDEXES` reports every index `ONLINE` (ADR-0040) | enforcement, describe, index: built-in; changes: emulated |
| Write | Nested JSON: customer node `-[:HAS_ORDER]->` order nodes `-[:HAS_ITEM]->` item nodes, one `UNWIND` + nested `FOREACH` per batch, as for Neo4j. Rows: `UNWIND $rows AS r CREATE (n:T) SET n = r` per batch. Single-record commits: one auto-commit statement each. **CSV:** local `LOAD CSV` reads at most 8 MiB per file ("Per-file byte limit is 8 MiB (cannot be raised via CLI)", `docs/api/cli/spec.md`), smaller than the suite's trip files. So the CSV is parsed by the client and sent as `UNWIND $rows … CREATE` statements of 5,000 rows, the import guide's route for driver clients ("batch rows into one parameterized statement every few thousand rows") | built-in; CSV: client-side parse |
| Aggregations | Cypher `count(*)`, `sum`, `avg`, `min`, `max`, `count(DISTINCT …)` | built-in |
| Traversals | `Person` nodes with a range index on `node_id`, `KNOWS` relationships. Neighbourhoods `-[:KNOWS*1..h]-` with `DISTINCT`; shortest path `SHORTEST 1 (…)-[:KNOWS]-{1,6}(…)`, as for Neo4j | built-in |

## Vector series

| Series | Build | Sweep |
|---|---|---|
| `exact` | none (`vector.similarity.cosine` over a `MATCH`) | — |
| `vector index (exact scan, no ANN)` | `CREATE VECTOR INDEX`, dimensions and similarity function only | — (no search-breadth parameter: the scan is exact) |

## Disclosed limits

- **No ANN vector index.** Every vector search is an exact scan, so recall is 1.0 and latency grows linearly with the number of vectors. It is compared with other systems' exact series, never placed with ANN series at a recall target.
- **No stemming in full-text search:** no "english" analyzer series.
- **Hybrid fusion in the engine is a preview feature** and is not used; fusion is client-side.
- **Whole graph in RAM.** No paging or spill to disk: a data set larger than `DB_MEM` cannot be loaded.
- **Memory per vector.** A probe (random 1536-d vectors, `relate serve` with a small memory limit) showed memory per coordinate well above the 4 bytes of a float32, the same whether the embedding is a list property (`LIST<FLOAT>`) or a typed `vector(r.v, 1536, FLOAT32)` (`VECTOR<FLOAT32>(1536)`), so the dev-scale vector set (100,000 × 1536) does not fit a 4 GB container. TODO (greenfield smokes): re-measure and cite the values from that run's results directory. Both forms return the same exact top 10. Vectors stay list properties, the form the vector guide shows.
- **Vector and filtering run at the dev profile's 12 GB**, like every system (`profiles/workstation-12g.env`). One 100,000 × 1536 collection needs a large share of it.
  - Each series starts from a reset. Deleted versions are freed by version GC after a checkpoint (ADR-0023). Checkpoints run on WAL size, commit count or every 300 s (ADR-0041).
  - So a reload that starts before the old collection is collected could hold both and be OOM-killed. That would be recorded as an error on that series, not retried with more memory.
  - At full scale (999,000 vectors) vector and filtering do not fit any profile, so they are out of scope at full scale (`[out_of_scope]` in system.toml): the run records them as out of scope with this reason instead of loading into an OOM kill.
- **Concurrency.** "Concurrent threads in that process may read together; overlapping writers get `write-write conflict` at WAL append (no silent retry)." Over Bolt that is `Neo.TransientError.Transaction.Outdated`. Concurrent statements are capped at 256 in-flight (and 128 connections by default) (`docs/limitations.md`). The suite's 8- and 32-writer series create disjoint nodes. Whether they conflict is recorded by the run, not hidden by retries.
- **Nested evaluation budget.** A statement may run at most 100,000 nested evaluations (`CALL`, `EXISTS`, `FOREACH`), a fixed limit with no setting (`docs/limitations.md`, ADR-0395). A per-row `CALL (n) { DETACH DELETE n } IN TRANSACTIONS` over more than 100,000 nodes exceeds it, so the adapter's reset between series deletes in statements of 10,000 nodes (`MATCH (n) WITH n LIMIT 10000 DETACH DELETE n`) until none is left. Reset is outside every timed interval.
- **`LOAD CSV` is capped at 8 MiB per file:** the CSV series is a client-side parse.
- **Not in a public registry.** The vendor's image is in a private registry, so the container is a public base image plus the vendor's signed binary (see above).

## Vendor review

Not reviewed yet.
