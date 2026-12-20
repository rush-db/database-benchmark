# Method

**Version: method-v1.1** (draft: not frozen, no tag yet; method-v1.0 is frozen at the git tag `method-v1.0`, and the changes since are listed in `CHANGELOG.md` under method-v1.1). Every run records the method version it ran under (`method_version` in `env.json`), and a summary is only built from runs of one method version.

[CHARTER.md](CHARTER.md) says what may be published. This page says how each result is measured and compared, in one place. Each area's full specification is in `disciplines/<area>/spec.md`; where this page and a spec disagree, the spec is a bug and is fixed in a new method version.

## 1. What a run is

- **One harness commit.** Every system in a run is measured from the same committed harness. The queue (`scripts/queue.sh`) refuses to start on a dirty tree, and refuses to start the next system if the harness commit changed since the run began. `rbench run` refuses an uncommitted harness unless `--allow-dirty` is given, and such a run is marked `harness_dirty: true` and never published.
- **Pinned systems.** Images by digest (`systems/<name>/digests.lock`; every `compose.yml` names its images as `tag@sha256:…`, written by `rbench lock`, so a fresh host pulls the locked image even when a vendor rebuilds the tag, and the queue refuses an image named by tag alone), vendor binaries by SHA-256, embedded systems by package version. The queue refuses to start while any `digests.lock` says `pending-make-lock`.
- **Version selection.** When a run is queued, every system is pinned to its latest stable release that is at least two weeks old (release candidates, betas and previews are not stable). The pinned versions are recorded in each `env.json`, and every change of pin is listed in `CHANGELOG.md` with the run it first applies to. A release that appears while a run is in progress is not taken: no pin changes during a run (the harness-commit guard above stops the queue if one does), and the release waits for the next run.
- **One system at a time** on one host, under the limits of one host profile (`profiles/`); at full scale each system has its own VM of the reference host type (§8a). Before each system the queue waits until no build process and no foreign container is running and the load average is below `MAX_LOAD`.
- **Contention and memory.** A sampler logs host state every 30 s to `<run>/host.log` and marks contended samples. `scripts/mem-guard.sh` pauses the run's containers when the host runs short of memory and logs every pause. After each system, every area whose time span holds a contended sample or a memory-guard pause is set aside (`<system>.contended-<time>.jsonl`) and re-run, at most `MAX_RERUNS` times.
- **Request timeout.** Every measured request has a timeout of 60 s (`RBENCH_REQUEST_TIMEOUT_S`), the same for every system and recorded in `env.json` (`limits`). A request that runs past it is recorded as an error of its series, with its duration: that series is shown with the error and gets no place, and it is never drawn as slow. There is no time budget per series: a slow but correct series runs to completion and is measured. Every wait has one settle limit per scale (`settle_s` in `SCALES`): 600 s at smoke and dev, 7,200 s at full, where documented index builds over 1M vectors or 10M rows can legitimately take longer than 600 s. It covers waiting after a load for indexes to become usable and the data queryable, for a background build or schema change to finish, for a setting to apply and for a restarted server to answer, and the database clients' own transport timeouts are set to it, so no client cuts a call off sooner. It is the same for every system and recorded in `env.json` (`limits`) next to the request timeout; running past it is an error of that series, never a slow result. Stack startup and recovery after a kill are measured (operational demand), so they wait within the settle limit too. These two are the only limits on anything measured. Infrastructure limits, outside every measured series and the same at every scale, are recorded in `env.json` (`limits.infrastructure`): the DuckDB worker process gets 120 s to open its socket and 60 s to exit after close, after which it is killed. A report refuses systems that ran with different request timeouts or settle limits.
- **A stack that dies** during a repetition is recorded as an error of that repetition (container status, exit code, OOM kill) and replaced by a new, empty stack before the next repetition.
- **Three repetitions** (CHARTER §8); the summary takes the median, with min and max.
- **Phases:** `main` (every system, every area, the tuned configuration), `cold` (the first ANN series of each system, warm sweep then cold start; CHARTER §5) and `defaults` (shipped defaults, `RBENCH_PROFILE=defaults`, for systems with a `compose.defaults.yml`; CHARTER §3). Each phase writes its own results directory. Systems without a `compose.defaults.yml` change no performance setting from what they ship, so their tuned run is also their defaults run: SereneDB, Relate, Elasticsearch, ClickHouse and LanceDB (only access, networking and single-node settings), LadybugDB and DuckDB (only memory and threads set to the database's budget, CHARTER §2). Each one's `TUNING.md` lists those settings.

## 2. Datasets and scale

| Area | Data | smoke | dev | full | Queries (warm-up) |
|---|---|---|---|---|---|
| Vector | DBpedia entities embedded with OpenAI `text-embedding-ada-002`, 1536-d, cosine | synthetic 2,000 × 32-d | 100,000 | 999,000 (the 1M set without its last 1,000 rows, the held-out queries) | 1,000 (50) per sweep point |
| Filtering | the vector set plus deterministic payload columns (tenant, category, price, active; seeded) | synthetic | 100,000 | 999,000 | 1,000 (50) per filter and sweep point |
| Text | BEIR SciDocs, 25,657 documents, qrels (CC BY 4.0) | synthetic 300 docs | SciDocs | SciDocs | the 1,000 test queries (50) |
| Hybrid | SciDocs embedded with bge-small 384-d (fastembed; model hash recorded) | synthetic | SciDocs | SciDocs | the 1,000 test queries (50) |
| Schema | seeded: drifting customer documents; the enforcement, commerce and populated tables; 50 labels × 10 fields (`disciplines/schema/spec.md`) | 200 docs; 1,000 commerce records; 2,000 rows | 10,000 docs; 10,000 commerce records; 1,000,000 rows | 50,000 docs; 100,000 commerce records; 10,000,000 rows | describe calls and probes as in the spec |
| Write | deterministic nested customers; taxi-trip-shaped rows (seeded) | 200 / 2,000 rows | 20,000 / 1,000,000 rows | 100,000 / 1,000,000 rows | 50 / 1,000 / 2,000 single commits; 1, 8, 32 writers |
| Aggregations | taxi-trip-shaped rows (seeded) | 2,000 | 1,000,000 | 10,000,000 | per task as in the spec |
| Traversals | the Person-KNOWS graph of LDBC SNB Interactive v1 data (CsvBasic, pre-generated by LDBC) | synthetic 500 nodes | scale factor 10 (about 73,000 persons, 2.4M KNOWS) | scale factor 100 | 200 start nodes (10 at smoke) |

Traversal results carry the notice "Uses data generated by the LDBC SNB Datagen. These are not LDBC Benchmark Results, and they have not been audited." (CHARTER §10).

Public datasets are downloaded by `make datasets` and checked against the SHA-256 in `datasets/manifest.toml` before use; a mismatch stops the run. Generated data comes from `rbench/datasets/synthetic.py` with fixed seeds, so every system gets the same records. Scale presets (sizes, sweeps, warm-up counts) are in `rbench/disciplines/common.py` (`SCALES`), and each area's spec gives the details. Smoke scale is never published.

## 3. Classes: who is compared with whom

A system is only placed among systems of the same class:

- **Deployment.** Client-server systems and embedded systems (`deployment = "embedded"`: LadybugDB, DuckDB, LanceDB; no network hop) are separate classes and are never ranked together (CHARTER §2). DuckDB is measured in a worker process from its own environment, reached over a local Unix socket, so the harness's own `duckdb` (its exact oracle) never moves with the measured one; the client round-trip floor recorded in every area (§5) includes that hop.
- **Scale and host.** Results of different scales or host profiles are never ranked together.
- **Durability** (write area only). Write results are placed within the system's durability class (A, B or C; CHARTER §4). The class is set from the vendor's documentation and source at the pinned version, recorded in `system.toml`, and confirmed at the system's first smoke run.

## 4. Series rules

- **Vector.** Every approximate result is a recall@10 against QPS curve over the system's search-breadth sweep. Exact search is its own series. Each series records its `quantization` (`none`, or the scheme: int8, binary, PQ, SQ, f16, bf16, RaBitQ…). Full-precision and quantized series are placed separately, so a system with a documented quantized index is compared with other quantized indexes, and a system without one is simply absent from that table. Every system with a documented quantized or reduced-precision ANN index runs it, as in the table below (checked against the vendor documentation at the pinned version; a new documented option is added in the next method version).

  | System | Quantized or reduced-precision series run | Documentation |
  |---|---|---|
  | RushDB | the default at the pinned version: 3.0.21 builds 8-bit (I8) graphs re-ranked against f32; F16 graphs (`resources.vector-graph-scalar: f16`) as a labelled series; after each build the graph's precision is read back from the index stats (`annLifecycle.graphScalars`), and a series whose graph holds any other precision fails its method check | `systems/rushdb/TUNING.md` |
  | PostgreSQL + pgvector | `halfvec` HNSW index (f16); HNSW on `binary_quantize(embedding)` with re-ranking (binary) | pgvector README at v0.8.7 |
  | ParadeDB | the vendor-default index, which pre-scores with quantized codes (labelled) | `systems/paradedb/TUNING.md` |
  | SereneDB | sq8 | `systems/serenedb/TUNING.md` |
  | Neo4j | `vector.quantization.type` binary (the default) and scalar | Cypher manual, vector indexes |
  | Memgraph | `scalar_kind` f16 | Memgraph vector search |
  | FalkorDB | none documented | FalkorDB vector index |
  | Qdrant | scalar int8 and binary, with rescoring | Qdrant quantization |
  | Weaviate | rotational quantization (rq8) | Weaviate compression |
  | Milvus | `HNSW_SQ` (SQ8) and `DISKANN` (PQ codes) | Milvus index types |
  | Chroma (single node) | none documented for single-node Chroma | Chroma collection configuration |
  | MongoDB | `quantization` scalar (int8) and binary | MongoDB vector search type |
  | SurrealDB | HNSW `TYPE F16`; DISKANN `TYPE F32` (8-bit codes, re-ranked) | `DEFINE INDEX` |
  | HelixDB | none documented | HelixDB vector indexing |
  | Relate | no ANN index (exact scan only) | Relate vector similarity guide at v1.2.0; the 1.3.0-1.5.0 release notes add none |
  | LadybugDB | none documented | LadybugDB vector extension |
  | Elasticsearch | `bbq_hnsw` (binary, the default) and `int8_hnsw` | Elasticsearch dense vector |
  | ClickHouse | `vector_similarity` with `bf16` (the default) | ClickHouse vector similarity index |
  | Redis | `TYPE FLOAT16` HNSW (f16); SVS-VAMANA with `COMPRESSION LVQ8`, which falls back to 8-bit scalar quantization in Redis Open Source (sq8) | Redis vectors |
  | Valkey | `TYPE FLOAT16` HNSW (f16), valkey-search 1.3.0 (FLOAT32 only up to 1.2) | valkey-search `FT.CREATE` |
  | DuckDB | none documented (vss stores FLOAT only) | DuckDB vss extension |
  | LanceDB | `IVF_PQ` and `IVF_HNSW_SQ` | LanceDB indexing |

  A series that needs a documented server setting (rather than an index option) runs on a new, empty stack started with that setting, after the system's other series, and its rows record the setting (`server_env`); the default stack is brought back afterwards. The table describes each system's documented options at its pinned version. A pin change that changes a default is listed in `CHANGELOG.md` with the run it applies to; that is not a method change.

- **Filtered vector search.** For each filter, the ANN search runs at every point of the system's sweep under the filter, plus the exact filtered search and a pure filter read, each with and without payload indexes. Vendor-documented alternative routes (for example in-index filtering, ACORN, routed pre-filtering) are their own labelled series. A system is placed per filter on its fastest correct route that reaches recall@10 0.95, exact routes included. Series that depend on knowing the data in advance (query hints naming an index chosen for the filter) are shown, not placed.
- **Text.** One series per analyzer the system offers: its default, and its closest match to English stemming with stop words where it has one. Quality is shown and placed both on the default analyzer and on the best analyzer the system offers. A scorer that is not BM25 (TF-IDF, `ts_rank`) is labelled; a system whose relevance cannot be brought within reach of BM25 with documented options is labelled "not compared on quality". Every system gets the same natural-language query text as a bag of terms joined by OR; query-syntax characters are escaped or dropped as the system's parser requires. Two adaptations go further, each only where the parser refuses a form the others accept, and each keeps the OR of the same terms: Valkey leaves its default stop words out of a query (valkey-search rejects a stop word inside an OR, and its index never stores them), and Relate gets each word as its analyzer's tokens (Relate 1.5.0 refuses an escaped word its analyzer splits, such as `Valve\-Point`, as an unsupported phrase, where Lucene reads it as an OR of the tokens). Both are listed in the systems' TUNING notes.
- **Hybrid.** Built-in fusion where the system has it, otherwise fusion in the harness (labelled client-side; its latency includes both round trips). The suite's fusion definitions are RRF (`k = 60`, rank from 1) and DBSF (mean ± 3σ per leg). Each leg fetches 4 × the page (40 for a top-10). That depth is the suite's rule, applied to every system, not a vendor recommendation. The best fused series per system is placed.
- **Schema, write, aggregations, traversals** follow their specs; every answer is checked against the oracle (`rbench/oracle.py`), and a failed check makes the result **wrong** whatever its speed (CHARTER §6).

## 5. Clients

Every adapter uses the vendor's documented route for a Python application that wants throughput, on the transport and encoding the vendor's clients use, and no adapter gets an encoding its vendor's clients do not use (CHARTER §12). Each area also records each client's round-trip floor (the cheapest request the adapter can send on its connection), published next to the area's latencies and never placed.

## 6. Places

The rule is applied to every system in the same way by `scripts/rank-places.py`:

- One headline metric per comparable task:
  - vector: exact p50, and ANN p50 at recall@10 ≥ 0.95, separately for full precision and quantized;
  - filtering: the top-10 p50 and the filter-only p50 per filter;
  - text: nDCG@10 on the default analyzer and on the best analyzer, and the p50 on the default analyzer;
  - hybrid: the nDCG@10 and p50 of the best fused series;
  - schema, placed per series with no blended score: drift (type accuracy, describe p50); enforcement per rule (valid rows/s, rejection p50; a rule the system cannot enforce is not supported, and one that lets a violating write through is wrong); clean describe (fact F1, describe p50); describe at scale (field recall, type accuracy, describe p50); each change (time to complete and availability during it); index build (time until usable and availability). Bytes and tokens are shown, never placed;
  - write: nested JSON documents/s, CSV rows/s, single commits/s and the writers' rows/s;
  - aggregations and traversals: p50 per task.
- A system is placed among the systems of its class that measured that task. Its place is 1 + the number of systems **clearly better** on that task: a better median, min–max ranges over the three repetitions that do not overlap, and, once the area's noise floor has been measured (back-to-back runs of the same system), a gap at least that large. Systems that are not clearly apart share the better place, so a 1% difference inside the run-to-run spread is not a place.
- "Not supported", errors (a request timeout included) and failed outcome checks get no place.
- Places are averaged within an area only. **There is no overall rank or average across areas**: areas have different numbers of competitors, and a system that does not serve a task gets no place in it. A place shows order, not the size of a gap, so every place is published next to the values it comes from.

## 7. Publication checks

`rbench report` marks a summary `publishable: false`, with the reasons, and the page refuses it, when any of these holds: a smoke-scale or unrecorded scale; systems at different scales, hosts or host profiles; an uncommitted or unrecorded harness, or systems on different harness commits; a release-check run; an image not pinned by a registry digest, or a digest the registry did not resolve at run time; a vendor binary or embedded package that is not its pin; a host profile that was not recorded. `make verify` recomputes `summary.json` from the raw JSONL and checks every pin and digest against `systems/`, without Docker. Operational demand (`rbench ops --scale`) has the same provenance: it writes an `env-<system>.json` per system (scale, limits, method version, pins) and a `summary.json` carrying `ops.json`, and the same report and verify checks apply to it.

## 8. Reference host

Dev scale runs on the workstation profile `workstation-12g`. Full scale runs on Google Cloud `n2-standard-16` VMs in `us-central1` (`profiles/gcp-n2-standard-16.env`): 16 vCPUs, 64 GB, minimum CPU platform fixed (Intel Ice Lake) so every VM has the same CPU, Ubuntu LTS image, one 1 TB `pd-ssd` data disk. The databases get 8 vCPUs (4 whole cores) and 32 GB, the compose files' defaults (no scaled sizes; the profile unsets every dev override); the harness gets 2 cores of its own. The disk class is stated with the results, since write and durability results depend on it. Every result states its host profile next to the numbers (CHARTER §2).

## 8a. Full-scale runs: one system per VM

A full run is split by system: every system runs on its own VM of the reference host type (§8), all created from the same image, disk class and zone, all with the same host profile, harness commit and method version (`scripts/gcp-launch.sh`). Results are combined with `rbench merge`, which refuses sources that differ in scale, profile, host statement (CPU model, cores, memory, disk), harness commit, method version or limits, or that repeat a system. Before the run, one short series (the client round-trip floor and one vector sweep of one system) runs on two VMs; the merged run is published only if the two agree within the noise the three repetitions already show on one VM, and that check is published with it.

Budget guard: each system has a wall-clock cap, its projected full-scale time (dev-scale area times × the per-area scale factor in `scripts/gcp-budget.py`) × a safety margin. Past the cap the run stops, every completed area is kept, and the areas not run are recorded as not run for the budget, with no place (they are never shown as slow). Each VM copies its results to the run's bucket after the system and before it shuts itself down, whether the system finished or hit the cap. The estimate of VM-hours and cost is printed before any VM is created.

## 9. Maintainer neutrality

The suite is maintained by the RushDB team. RushDB gets no setting, route, encoding, retry, timeout, dataset or warm-up that these rules do not give every system, and its `TUNING.md` follows the same sourcing rule as every other system's: each setting changed from the shipped defaults links to RushDB's published documentation. RushDB is measured only from published releases (CHARTER §1).

## 10. Changing the method

The method changes only in a new version (`method-v1.1`, …), with the change listed in `CHANGELOG.md`. Results of different method versions are never ranked together. A vendor's configuration fix is not a method change: it is re-run on the same terms and credited (CHARTER §9).

## Method review before the freeze

Points raised in the review of the method before v1.0, and how this version settles each:

| Point | Settled by |
|---|---|
| Publication rules were not enforced in code | §7: `rbench report` refuses unpublishable runs; `make verify` |
| Filtered vector search measured at one point | §4: the full sweep under every filter; placed on the fastest route at recall@10 ≥ 0.95 |
| Quantized and full-precision series placed together; documented quantized indexes missing for some systems | §4: separate places; every system runs its documented quantized index where it has one |
| Text placed on the default analyzer only | §4: both the default and the best analyzer are shown and placed |
| An overall average mixed areas, competitor counts and durability classes | §6: no overall rank; places per area and per class |
| Uneven client encodings | §5 and CHARTER §12: each vendor's documented route and encoding for every adapter, plus a round-trip floor per client |
| Hybrid candidate depth stated as a vendor recommendation | §4: 4 × the page is the suite's own rule |
| The shipped-defaults and cold-cache series were never run | §1: both are phases of every run |
| Rows from several harness states, contention monitored on some days only | §1: one harness commit per run, contention sampler and memory guard on every run |
| Durability classes derived from source contradicted vendor docs | §3: class from docs and source at the pinned version, confirmed at the first smoke run, open questions sent to the vendor |
| Specs that no longer matched the adapters | specs and `TUNING.md` files checked against the adapters at this version |
| A tie rule was not defined, so a difference inside the noise could be a place | §6: clearly better = non-overlapping ranges plus the noise floor |
| The schema area was built around one system's catalog: one drifting dataset, with metrics that favour schemaless stores | §6 and the schema spec: six series of equal standing (drift, enforcement, clean describe, changes under load, describe at scale, index build), each placed on its own |
| No stated request timeout | §1: 60 s per request, an error of the series when hit, never "slow" |
