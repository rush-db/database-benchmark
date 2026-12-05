# Charter

These rules decide what this suite may publish. Every published result links here. If a result breaks a rule, it is withdrawn, not footnoted.

**Version:** method-v1.0. How each result is measured and compared (series, classes, places, publication checks) is in [METHOD.md](METHOD.md); the charter and the method change together, in a new version.

This suite is maintained by the RushDB team, and RushDB is one of the systems it measures. Some workloads come from what RushDB was built for. That is why the rules below are strict, why the areas where RushDB is expected to lose are published too, and why every vendor is sent its configuration and invited to correct it at any time.

## 1. Pinned versions

Every system runs from an image pinned by version tag in `systems/<name>/compose.yml` and by digest in `systems/<name>/digests.lock` (`make lock`). A system whose vendor publishes no image to a public registry runs the vendor's release binary, unmodified and pinned by SHA-256 in `system.toml`, inside a public base image pinned by digest; the harness checks the binary against its pin before every start (today Relate). Each run writes `env.json`: image digests, binary checksums, kernel, CPU, memory, disk, Docker version, client library versions and the harness commit. A run from a dirty working tree is marked `harness_dirty: true` and is never published. Each re-run pins every system, RushDB included, to its latest stable release at the time of the re-run; RushDB's version history during the suite's development is disclosed in the README.

## 2. Equal resources

One host type per run: at full scale each system runs on its own VM of one machine type, image and disk class, with one host profile (METHOD §8a). Every database container gets the same cgroup limits: `DB_CPUSET` (default `0-7`), `DB_MEM` (default `32g`). The load generator runs on cores no database uses (`LOADGEN_CPUSET`). A system that needs several services (MongoDB with mongot, Milvus with etcd and MinIO) gets the same total budget, split as its vendor recommends; the split is in its `TUNING.md`.

### Embedded systems are their own class

A system that ships no server of its own runs in-process, through its documented embedding (`deployment = "embedded"` in `system.toml`; today LadybugDB, DuckDB and LanceDB). Its requests are function calls with no network hop, so it is labelled "embedded: no network hop" in every table and chart and reported in its own embedded class, never ranked against client-server systems. It is pinned by its package version (the installed version must be the pinned one and PyPI must serve it) instead of an image digest. The harness process takes the database's place under the same limits: a systemd scope with `DB_MEM` plus the load generator's allowance and the database's cores plus the load generator's, and the engine's threads set to `DB_CPUS`. The system's `TUNING.md` says why it is embedded.

### Scale and host are stated

Results are published at the scale they were measured at, on the host they were measured on. Dev scale (`--scale dev` with a host profile from `profiles/`, e.g. `workstation-12g`: a shared 32 GB workstation giving each database 4 performance cores and 12 GB) is publishable when every result states its scale and host profile prominently, next to the numbers: CPU model, the cores and memory each database gets, the host's total cores and memory, and the disk. `summary.json` carries that statement (`provenance.host`) and the page shows it above every table. Full scale on a dedicated host is a future series and is labelled as one until it has been run. Results of different scales or host profiles are never ranked together. Smoke runs are never published.

## 3. Vendor tuning is applied and cited

`compose.yml` is each system's tuned configuration. `systems/<name>/TUNING.md` lists every setting changed from the shipped defaults, each with a link to the vendor's own guide. Shipped defaults are run as a separate, labelled series (`RBENCH_PROFILE=defaults`, which applies `compose.defaults.yml`). The defaults series is never the headline number.

## 4. The same durability for everyone

Each write result states its durability class:

- **A:** fsync on every commit before it is acknowledged
- **B:** group or batched commit (acknowledged writes can be lost in a window of milliseconds)
- **C:** in-memory or relaxed persistence

Write results are compared only within one class. A system's class and the settings behind it are in its `system.toml` and `TUNING.md`.

## 5. Load, index, settle, warm, then measure

Indexes are built the way each vendor recommends: after loading where that is the guidance. The clock stops only when the system reports ready and an outcome check passes: Qdrant green, mongot READY, Weaviate's async indexing queue empty, Milvus collection loaded with its index built, RushDB indexes `ready` and text backlog empty. That interval is published as "time until queryable". Each measurement is preceded by warm-up queries; cold-cache results are a separate series.

## 6. No speed without quality

- Every approximate vector result is a recall@10 against QPS curve from a search-breadth sweep (`ef`, `nprobe`, `search_list`), never a single latency number.
- Text and hybrid search report nDCG@10 against relevance judgements.
- Filters, counts, aggregations and traversals are checked against an oracle (`rbench/oracle.py`).
- A result whose outcome check fails is shown as **wrong**, whatever its speed.

## 7. Native features are labelled

Every cell is marked **built-in**, **extension** (pgvector, ParadeDB, Apache AGE), **client-side** (computed in the harness, e.g. fusion; its latency includes the extra round trips), **emulated** (expressed with a general mechanism, e.g. recursive CTEs for traversals), **preview**, or **not supported**. "Not supported" is never drawn as 0 or as slow.

## 8. Three repetitions

Published results are the median of three repetitions, with min and max. Raw JSONL with every request's latency is published next to the summary.

## 9. Vendor review is an open invitation

Vendor review is an invitation, not a gate before publishing. When results are published, every vendor is sent its packet (adapter, `TUNING.md`, results, how to reproduce) and is invited to send pull requests with configuration fixes at any time, before or after publication. Accepted fixes are re-run on the same terms as every other system and credited in `CHANGELOG.md`. Every result shows whether the system's configuration has been reviewed by its vendor (`vendor_reviewed` in `systems/<name>/system.toml`, recorded in `env.json` at run time): **yes** or **no**.

## 10. Names and datasets

- **These are not LDBC Benchmark Results.** The traversal area uses data generated by the LDBC SNB Datagen (the Person-KNOWS graph) for its own tasks; it implements no LDBC SNB workload, its results have not been audited, and they are never called LDBC benchmark results. Every traversal result carries the notice "Uses data generated by the LDBC SNB Datagen. These are not LDBC Benchmark Results, and they have not been audited." The data is used under the LDBC Dataset license; LDBC SNB is credited under CC-BY 4.0.
- No TPC names.
- No MS MARCO (non-commercial licence). Every dataset's licence is in `datasets/manifest.toml`.

## 11. What is left out, and why

- **ArangoDB:** its Community License forbids commercial use, and running it to produce comparison material plausibly counts. It returns only with ArangoDB's written permission.
- **MonkDB:** proprietary and licence-keyed, with no public terms on running one node without a key or publishing results. It returns only with MonkDB's written terms.
- **TuringDB** (excluded 2026-11-21): the Additional Use Grant of its BSL 1.1 Community Edition excludes "using the Licensed Work to create a work or solution which competes (or might reasonably be expected to compete) with the Licensed Work", and its Enterprise Licence (TEL) forbids conducting competitive analysis or publishing the results of tests without TuringDB's prior written consent (`turing-db/turingdb`, `licenses/BSL.txt` and `licenses/TEL.txt` at 28c38b2fc0). It returns only with TuringDB's written permission.
- **Cloud-only services** (Neo4j Aura, MongoDB Atlas, Weaviate Cloud, Zilliz Cloud, Chroma Cloud): the suite compares self-hosted systems on equal hardware. Self-hosted Chroma takes part only in vector search and metadata filtering, because its ranking API is Chroma Cloud only.

None of the included self-hosted licences forbids published benchmarks. The licence texts and the date they were checked are in `LICENSES-CHECKED.md`.

## 12. Clients: the vendor's documented route, the same policy for all

Every adapter talks to its system the way the vendor documents for a Python application that wants throughput:

- Where the vendor ships an official Python client, the adapter uses it, on the transport and encoding its documentation recommends (gRPC, binary protocol, binary vector encoding, bulk-load routes such as `COPY`).
- Where the vendor ships no Python client, or documents a wire protocol as the route for applications, the adapter speaks that protocol directly with a keep-alive connection, in the encoding the vendor's own SDKs send.
- No adapter gets an encoding its vendor's clients do not use. Each system's route and encoding, with links to the vendor's documentation, is in its `TUNING.md` under **Client**.

Client and encoding costs still differ between systems, so every area also records each client's **round-trip floor**: the cheapest request the adapter can send on its own connection (`SELECT 1`, `RETURN 1`, a ping), timed at the start of every area and repetition. It is published next to that area's latencies and is never placed.
