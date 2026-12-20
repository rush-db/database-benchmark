# Changelog

Configuration fixes from vendors are listed here with credit, together with the run they first apply to (CHARTER §9).

## method-v1.1 (draft, unreleased)

**Draft.** Not frozen and not tagged. Every change here applies from the first run on method-v1.1; method-v1.0 results are not ranked together with them (METHOD §10).

Method changes:

- **One system per VM at full scale (METHOD §8a; CHARTER §2 reads "one host type per run").** Every system runs on its own VM of the reference host type, results combined with `rbench merge`, which refuses sources that differ in scale, host profile, host statement, harness commit, method version or limits; a two-VM noise check is published with the run. Each system has a wall-clock cap from its projected full-scale time; areas not run within it are recorded as not run for the budget, never as slow.
- **Reference host (METHOD §8):** Google Cloud `n2-standard-16` in `us-central1` (`profiles/gcp-n2-standard-16.env`), minimum CPU platform Ice Lake, 1 TB `pd-ssd`: the databases get 8 vCPUs (4 whole cores) and 32 GB, the harness its own cores.
- **Traversal load** is measured as a load (`load_s`, nodes/s, edges/s, resource use) within the settle limit, not as one request under the 60 s request timeout. At method-v1.0 the whole graph load was timed as one request, so FalkorDB (84 s) and HelixDB (250 s) failed it at dev scale, and nearly every system would at SF100.
- **Schema changes** stop at the settle limit, as METHOD §1 already said a schema change should: an emulated change driven by the harness stops there (`Adapter.check_deadline`), and a change past it is an error of its series.
- **The change-under-load probe no longer grows the table.** After every change and index build the probe's own inserts are deleted (`delete_records`, not measured), so each series runs on the loaded row count whatever the speed of the series before it. At method-v1.0 a slow change ran on a table its own probe had grown (Qdrant: 273,332 extra rows after one 3.7 h change at 1M). `probe_rows_written` and `probe_rows_left` are recorded with each series.
- **Text and hybrid on BEIR SciDocs** (25,657 papers, 1,000 test queries, CC BY 4.0 at its source) instead of BEIR SciFact (CC BY-NC 2.0, non-commercial). Same scientific domain, five times the corpus and three times the queries; text and hybrid results on the two sets are not compared. Embedded with the same pinned bge-small model, once: the embedding files are pinned in `datasets/manifest.toml` (`[beir-scidocs.embeddings]`) and copied to every VM, which refuses others (ONNX inference on another CPU can differ in the last bits; at method-v1.0 each host embedded for itself).
- **Full-scale vector set:** 999,000 vectors, the 1M DBpedia set without its last 1,000 rows, which are the held-out queries. At method-v1.0 the full cut took all 1,000,000 rows, so the queries would have been inside the corpus (never run at full scale). A cut that overlaps the queries is refused.
- **Images run by digest.** Every `compose.yml` names its images as `tag@sha256:…` (written by `rbench lock`); the queue refuses an image named by tag alone. At method-v1.0 the digest was only checked after the run, so a vendor rebuilding a tag could make a run unpublishable after it was paid for.
- **Areas out of scope at one scale.** `[out_of_scope]` in `system.toml`; Relate's vector and filtering are out of scope at full scale (the whole graph in RAM; 999,000 × 1536 does not fit 32 GB), recorded as out of scope with the reason.

Harness:

- `SCALE=dev|full` in `scripts/dev-run.sh` and `scripts/queue.sh`; the prelude builds the scale's dataset cuts (`rbench.datasets.prepare`).
- Status lines go to `$OUT/queue.log` and, when set, to `NOTIFY_WEBHOOK` (JSON `{"text": …}`). `RESULTS_BUCKET` copies each phase's results directory off the host after every system (`gcloud storage rsync`).
- Full-scale run budget: `scripts/gcp-launch.sh` refuses a run whose expected cost exceeds `BUDGET` (default 900 USD, at the run's provisioning and disk), and `scripts/gcp-watch.sh` adds up the run's cost while it runs; at `BUDGET` every VM records its unfinished areas as not run (budget), copies its results and powers off. Spot VMs get GCE's own hard stop at their cap plus an hour, per boot, as on-demand VMs had. `DRY_RUN=1` prints the whole launch (every `gcloud` command, each VM's metadata, what it runs, where its results land, how it powers off) without calling Google Cloud, and checks that the VMs can check out the commit. The launch creates one VM first, checks that GCE accepted its scheduling and waits until its benchmark is running (`<system>.running` in the bucket), then creates the others.
- The memory wait before a system and the busy-host wait stop after `WAIT_MAX_S` (3 h) with a notification; at method-v1.0 they waited without limit (3 h before RushDB in the 2026-11-30 dev run).
- Contention also counts a load average above `CONTENTION_LOAD` (the host's CPU count) and a sampler more than a minute late; free disk under `DISK_STOP_GB` stops the running system.
- `scripts/queue-service.sh` runs the queue as a systemd user service that restarts after a crash; deliberate stops are not restarted. `RESUME_REPS=1` keeps completed repetitions of every system on resume.
- A stack that does not answer a no-op within 60 s is restarted on a new, empty stack before the repetition (recorded). `AREA_MAX_S` stops a repetition past a wall-clock limit with an error, the only way to stop a call hung inside an embedded database.
- `rbench merge OUT SRC...` (option A above).
- A host prepares and a VM fetches only the datasets its systems' areas read (`rbench.datasets.fetch_names`); a system whose adapter has no traversals records the traversal series as not supported without reading the graph (unchanged rows; SF100 is 26 GB).
- `scripts/dev-run.sh` no longer ends at the first system that fails or reaches `SYSTEM_MAX_S`: under `set -e` it exited before the cap was recorded as not run, and before the next system.

Adapter fixes (routes; credited where a vendor pointed them out):

- Qdrant: type change and rename as one `set_payload` per distinct value over a `FilterSelector`, not one operation per point (3.7 h per change at 1M in the 2026-11-30 dev run).
- HelixDB: a change statement that keeps losing a retryable conflict to the probe writer is halved (down to 100 nodes) instead of resent unchanged until the settle limit (600 s per change in the dev run); resends recorded as `conflict_resends`.
- RushDB: changes as key-range DML statements of 20,000 records on an ordered index of the key, each one commit, retried with backoff on the snapshot conflict. One statement over 1M records exceeded the 16 MiB response budget that holds a DML write plan (type change and rename in the dev run), and a long statement could not pass the snapshot check against the probe's writes (add-required-field failed with `serializable_conflict`). Labelled emulated, as every batched change.
- MongoDB: traversal aggregations pass `allowDiskUse` explicitly; a full-precision vector index above the vendor's 3 GB quantization guidance is labelled on its load row.
- pgvector family: the "hnsw graph no longer fits into maintenance_work_mem" notice is recorded on the load row.
- **Every area has a time limit (METHOD §8a).** `scripts/gcp-budget.py --area-limits` writes one limit per system and area: 3x the area's projected repetition (its dev time, times the area's scale factor at full scale) plus 10 minutes, at least 10 minutes, and 6 hours for an area without a dev timing. Each VM receives its system's limits (`rbench-area-limits`), the runner reads them from `RBENCH_AREA_LIMITS` (`AREA_LIMITS` in `dev-run.sh`). Past its limit an area is recorded as `timed out`, with the last series it recorded and the containers' CPU and memory, and whatever the cut-off area still writes is dropped. The first time, the stack is taken down (so the hung call fails) and the system goes on with its next area on a new, empty stack, since every area loads its own data; a second timeout, an embedded system (a call hung in-process cannot be interrupted) or a call that does not return within 2 minutes of the stack going down stops the system, and its later areas are recorded as `not run (timed out)`. A timed-out area gets no place and is never shown as fast or missing; series it finished before the limit keep their results. At method-v1.0 a hung call ran until the system's wall-clock cap.
- **A query that never becomes queryable now says why.** `wait_until` keeps the last error and reports it with the timeout, so a query the system rejects no longer reads as "not queryable after 600 s".

Settings decided from vendor guidance:

- Redis: `search-workers` = floor(0.8 × `DB_CPUS`) = 6, Redis's sizing for search worker threads; `io-threads` stays 1.
- Valkey: `search.reader-threads` and `search.writer-threads` = `DB_CPUS`; their default is the host's physical cores, which oversubscribes the container's CPUs on a large host. `io-threads` stays 1.
- ParadeDB: `max_wal_size=16GB` for bulk loads, as pgvector and AGE.
- Relate: `--query-timeout-secs 0`: 1.4.0 added a 30 s default statement timeout on the server; the suite's own limits apply instead, as for every system.

Pin changes (each is the newest stable release at least two weeks old on 2026-12-16; `published` in `system.toml`; licences re-checked in `LICENSES-CHECKED.md`; upgrade notes in each `TUNING.md`):

- ClickHouse 26.10.2.103 → 26.11.7.10 (2026-12-01).
- DuckDB 2.0.0 → 2.0.1 (2026-11-20).
- Elasticsearch 9.5.6 → 9.5.7 (2026-11-23).
- FalkorDB 6.0.4 → 6.2.1 (2026-11-24): the image's server is Valkey 9.2.0 (the vendor default; arguments in `VALKEY_ARGS`); licence SSPLv1 or AGPLv3.
- HelixDB v0.0.16 → v0.0.19 (2026-11-26, the default of CLI v3.8.0): index builds no longer wait on storage per step (#1310).
- LadybugDB 0.22.3 → 0.23.1 (2026-11-29): `enable_multi_writes` on by default.
- LanceDB 0.41.0 → 0.42.1 (2026-11-30).
- Milvus 3.0.6 → 3.0.7 (2026-11-30): Bounded consistency staleness 5 s → 60 s by default.
- MongoDB Search (mongot) 1.79.0 → 1.79.1 (2026-11-18).
- ParadeDB 0.27.0 → 0.27.1 (2026-11-24).
- Qdrant 1.20.2 → 1.20.3 (2026-12-01).
- Redis 8.10.3 → 8.12.0 (2026-11-22).
- Relate 1.2.0 → 1.5.0 (2026-12-01): packed vector storage; the base image `gcr.io/distroless/cc-debian13:latest` was rebuilt upstream and is re-locked by digest.
- Valkey (valkey-search 1.3.0): `search.max-nonvector-search-results-fetched` raised from 100,000 to 20,000,000. At the default a non-vector query keeps 100,000 matches and drops the rest without an error, so aggregations over the 1M-row dev table (10M at full scale) grouped a tenth of it (found at dev scale, 2026-12-06). Text and hybrid queries leave out valkey-search's English stop words, which it rejects inside an OR ("Missing OR term", "Invalid Query Syntax"); the text and hybrid areas failed on them before.
- Relate 1.5.0: full-text queries go as the default analyzer's tokens (`Valve-Point` as `Valve Point`), not as Lucene-escaped words. Relate 1.5.0 refuses an escaped word its analyzer splits ("a literal term the analyzer reads as several is a phrase, which is not supported"), so the text series and the hybrid text legs failed on the first query with a hyphen (sizing, 2026-12-05). Juxtaposed terms are OR in Relate, as Lucene reads the escaped word for Neo4j, so the query keeps the same terms and the same OR (METHOD §4 Text, systems/relate/TUNING.md).
- Schema changes over Bolt (Neo4j, Relate): the harness-driven backfill checks the deadline before every batch, and while a change runs each statement carries the time left before the settle limit as its transaction timeout (Bolt `tx_timeout`, at least 1 s); a statement the server ends at the deadline is recorded as a timeout. Before, neither the batch loop nor one statement was bounded over Bolt: the neo4j driver has no read timeout and Relate runs with `--query-timeout-secs 0`, and Relate's add-required series ran for 9 h in sizing (2026-12-06) until stopped. Memgraph sends no transaction timeout (not confirmed to honour it) and keeps its server's own limit.
- RushDB 3.0.16 → 3.0.21 (2026-12-16; 3.0.17 to 3.0.20, 2026-12-06 to 2026-12-15, were pinned during preparation only): two weeks old only on 2026-12-30, so results from it carry `not_publishable_until` and are published from then. Schema changes finish within the settle limit (3.0.16 stopped at it on snapshot conflicts); an equality or `$in` filter on values no record holds is answered from the value dictionary; `$sum` and `$avg` use compensated float sums. 3.0.21: text index builds over a large backlog take 20,000 records a step; top-k text search without a filter prunes blocks (results and scores unchanged); counting text matches no longer scores them; `ORDER BY col LIMIT k` over indexed filters reads an ordered page. The suite's text queries use the plain-terms syntax, which 3.0.21 leaves unchanged.
- Valkey bundle 9.1.4 → 9.2.0 (2026-11-19): Valkey 9.2.0, valkey-search 1.3.0 (BM25STD text ranking, `FT.HYBRID`, `FLOAT16`: the text, hybrid and f16 series now run), valkey-json 1.1.0.
- Weaviate 1.40.5 → 1.41.0 (2026-11-23).
- Clients: pymilvus 3.0.3 → 3.0.4, weaviate-client 4.25.0 → 4.25.1.

## method-v1.0 (frozen at the tag `method-v1.0`)

The first frozen method (`METHOD.md`). Results start with the RushDB 3.0.16 series; every system runs from one harness commit at this tag, each on its latest stable release.

Vendor advice folded in before the freeze:

- ParadeDB: version, `max_probe` sweep as an integer budget, filter-aware vector search with the filtered fields in the ParadeDB index, as the maintainer advised (philippemnoel, [discussion #7611](https://github.com/paradedb/paradedb/discussions/7611)). The recall baseline (a PostgreSQL scan and distance sort, with flat vector storage as its own series) and the method checks (`paradedb.vector_info` after every build and after `VACUUM`, `TopKScanExecState` in the plan, one statement per query vector) follow the community reply by apovalov on the same discussion.

Systems added before the freeze (code only until their first smoke run; versions are the latest releases at least two weeks old and are re-checked when the run is queued):

- Elasticsearch 9.5.6, single node, Basic licence (AGPLv3 / SSPLv1 / ELv2). The vendor-default `bbq_hnsw` index plus full-precision `hnsw` and `int8_hnsw` series, exact via `script_score`; hybrid fused in the harness, since the `rrf` and `linear` retrievers need an Enterprise licence. Class A (translog fsync per request).
- ClickHouse 26.10.2.103 (Apache-2.0), an OLAP engine: `vector_similarity` HNSW (default `bf16` and an `f32` series), the `prefilter` strategy as an extra filtered route, `JSON` columns for documents. No ranked text search (the text index has no relevance score), so text and hybrid are not supported. Class C (no fsync after insert by default; confirmed at the first smoke run).
- Redis 8.10.3 (RSALv2 / SSPLv1 / AGPLv3) with the Query Engine, and Valkey 9.1.3 with valkey-search 1.2.1 (BSD-3-Clause, the valkey-bundle image), one shared adapter over `FT.*`. AOF `appendfsync everysec`, set explicitly: class B. Valkey's text and hybrid need valkey-search 1.3 (BM25STD, `FT.HYBRID`); the adapter supports both and reads the module version.
- DuckDB 2.0.0 (MIT), embedded: vss HNSW (experimental persistence, a preview series), fts BM25, recursive-CTE traversals (emulated). It runs in a worker process from its own environment (`.venv-duckdb`), so the harness's oracle keeps its own duckdb; `env.json` records both versions.
- LanceDB OSS 0.41.0 (Apache-2.0), embedded: `IVF_PQ` and `IVF_HNSW_SQ`, prefilter, native FTS, built-in RRF; no aggregation API. Class C (confirmed at the first smoke run).
- Harness: an embedded system may run its package from its own environment (`package_python` in `system.toml`); `package` in `env.json` then also records the harness's own copy.

Pin changes that change a default:

- RushDB 3.0.16: new segments build an 8-bit (I8) ANN graph by default, re-ranked against the stored f32 vectors (3.0.15 built F16 graphs). The default series is labelled `int8`. F16 graphs, selected with the documented `resources.vector-graph-scalar: f16` (`RUSHDB_VECTOR_GRAPH_SCALAR`), run as a second labelled series on their own stack. Each series checks the precision of the graph it built (`annLifecycle.graphScalars` in the index stats) and records it on its load row; a series whose graph holds another precision is not verified. Applies from the first method-v1.0 run; checked against the published 3.0.16 docs.
- RushDB 3.0.15 → 3.0.16 (`rushdb/rushdb:3.0.16`, published 2026-11-29, pinned by digest). The run checks that the binary reports 3.0.16 and records it (`binary_reported` in `env.json`). A pin may give its publication date (`published` in `system.toml`); a run within two weeks of it records `not_publishable_until` in `env.json` and its summary is not publishable (METHOD: version selection). Runs on 3.0.16 before 2026-12-13 are internal dev evaluations.

Harness, before the freeze:

- `rbench report RESULTS_DIR --html` writes `report.html`, one self-contained page (inline CSS and JS, no network) from `summary.json` alone: a section per area, the scale and host statement above every table, embedded systems in their own table, failed outcome checks shown as wrong, filters and grouping by category, workload and deployment, light and dark. Smoke runs and mixed scales are refused; an unpublishable run shows its reasons. Charts, inline SVG drawn by the page's own script (`rbench/harness/viz.py` shapes the data): a support matrix (systems x areas: native, client-side, emulated, not supported, out of scope, wrong, error, each named in text), recall@10 against QPS per vector and filtering scenario (each system's Pareto frontier, log QPS), bars of each area's headline metrics with min-max whiskers, and a place grid (places counted within a class: embedded systems are never ranked with servers). A scoreboard (one headline metric per area, place within class, sortable) opens the overview; matrix cells open the series list and show the first errors. Every chart follows the category, workload and deployment filters; by default one chart per area holds every client-server system, and grouping by category uses each system's `primary_category` (in `system.toml`, the first category unless stated). Each system keeps its colour and marker (seven palette slots and four marker shapes cycling together) and carries a category tag; the scale and host statement is shown once in full and as a one-line pill above each chart and table; recall axes start at 0.8 (lower points counted on the edge; a toggle shows the full range); every chart has a table under it. `scripts/queue.sh` writes it at the end of each phase and `make report` writes it too.
- Every `system.toml` classifies its system from the vendor's own description (cited in a comment): `categories` (graph, vector, multimodel, document, search, relational, key-value, analytical) and `workload` (oltp, olap, htap). Recorded in `env-<system>.json` and `provenance`; runs recorded before take them from the tree. Classification filters and groups the report; it never ranks.
- A stack that died during a repetition (for example a container killed for running out of memory) no longer ends the system: before each repetition the runner checks the containers, records the state (status, exit code, OOM kill) as an error of that repetition and starts a new, empty stack.
- `RBENCH_FRESH_STACK=area` starts every area after the first on a new, empty stack.
- `env.json` records the free space on Docker's data disk when each system starts (`disk_at_start`), since a system's own free-space threshold depends on it. Settings a smoke on a nearly full dev disk may lower (RushDB's `RUSHDB_DISK_SPACE_THRESHOLD_PERCENT`) are refused for dev and full runs: measured runs use the vendor default.
- An area with no route on a system (for example hybrid without a ranked text search) is recorded as not supported rather than as an error.
- The settle limit is set per scale (`settle_s`: 600 s at smoke and dev, 7,200 s at full) and recorded in `env.json` next to the request timeout. Every adapter wait (index builds, background tasks and schema changes, settings, server restarts) and every database client's transport timeout uses it, as do stack startup and recovery after a kill (both measured in operational demand); no fixed cap remains. The only fixed limits are infrastructure ones outside every measured series (the DuckDB worker's start and close), recorded in `env.json` (`limits.infrastructure`).
- `rbench ops` takes `--scale` and writes an `env-<system>.json` per system and a `summary.json` with `ops.json`, so `rbench report` and `make verify` check operational demand like every area.
- `make test`, pytest (`tests/conftest.py`) and `scripts/capped.sh` refuse to start while a busy flag named in `~/.config/rbench/busy-flags` or `RBENCH_BUSY_FLAGS` exists, and a running pytest stops before its next test.
