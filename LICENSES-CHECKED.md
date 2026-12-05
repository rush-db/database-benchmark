# Licence check record

Checked 2026-11-02 against each project's licence text. This record is a reading of the licences for running and benchmarking the software, not legal advice. It is re-checked whenever a pinned version changes licence.

| System | Licence | Benchmark clause | Notes |
|---|---|---|---|
| RushDB | Apache-2.0 | none | |
| PostgreSQL | PostgreSQL Licence | none | |
| pgvector | PostgreSQL Licence | none | |
| ParadeDB `pg_search` | AGPL-3.0 | none | AGPL obligations apply to distributing modified versions or offering them over a network; the suite runs the unmodified image. 2026-12-02: `LICENSE` unchanged at v0.27.1. |
| Apache AGE | Apache-2.0 | none | |
| Neo4j Community | GPL-3.0 | none | Community edition only. Enterprise is under a commercial licence and is not used. |
| Memgraph | BSL 1.1 | none | The additional use grant restricts offering Memgraph as a database service; running and benchmarking it is not that. |
| FalkorDB | SSPL-1.0 or AGPL-3.0 (user's choice, from 6.2.0) | none | Checked 2026-12-02: `LICENSE` at tag v6.2.1 names both, with `LICENSE-SSPL` and `LICENSE-AGPL`; releases before 6.2.0 are SSPL-1.0 only. SSPL obligations apply to offering FalkorDB as a service, AGPL obligations to offering a modified version over a network; the suite runs the unmodified image. |
| Qdrant | Apache-2.0 | none | 2026-12-02: `LICENSE` unchanged at v1.20.3. |
| Weaviate | BSD-3-Clause | none | 2026-12-02: `LICENSE` unchanged at v1.41.0. |
| Milvus | Apache-2.0 | none | etcd (Apache-2.0) and MinIO (AGPL-3.0, unmodified image) run beside it. 2026-12-02: `LICENSE` unchanged at v3.0.7. |
| Chroma | Apache-2.0 | none | |
| MongoDB Community + Search | SSPL-1.0 | none | Community Search 1.70.x is GA per its release notes (the README inside the image still says preview; see `systems/mongodb/TUNING.md`). |
| SurrealDB | BSL 1.1 | none | The additional use grant restricts offering SurrealDB as a database service. |
| HelixDB | Apache-2.0 | none | 2026-12-02: `LICENSE` unchanged at CLI v3.8.0 (image v0.0.19). |
| SereneDB | Apache-2.0 | none | |
| LadybugDB | MIT | none | Checked 2026-11-21 at tag v0.22.3 (commit 6a3e04a8); 2026-12-02: `LICENSE` unchanged at v0.23.1; copyright Kùzu Inc. (2022-2025) and Ladybug Memory Inc. (2025-2026); the `LadybugDB/extensions` repository (fts, vector) carries the same MIT text; the PyPI package `ladybug` 0.22.3 declares MIT. Runs in-process (embedded class), see `systems/ladybug/TUNING.md`. |
| Relate (by Neo4j) | Apache-2.0 | none | Checked 2026-11-23 at tag v1.2.0 (commit e0ea5364); 2026-12-02 at v1.5.0 (commit ce27163e): the only change is the copyright line ("Neo4j, Inc." for "The Relate Authors"). `LICENSE` is the Apache License 2.0 text unchanged (identical to apache.org's LICENSE-2.0.txt apart from line wrapping and the filled-in copyright line "Copyright 2026 The Relate Authors"); `relate --version` reports "License: Apache 2.0 (binary)". No EULA, no separate terms for the binary, and no benchmark or publication clause: relatedb.ai has no terms page (only a privacy-and-telemetry page), and the release ships `THIRDPARTY-NOTICES.md` (bundled dependencies under 0BSD, Apache-2.0, BSD-3-Clause, BSL-1.0 (Boost), CC0-1.0, CDLA-Permissive-2.0, ISC, MIT, Unicode-3.0, Zlib). Runs as a server (`relate serve`) in a container, see `systems/relate/TUNING.md`. |
| Elasticsearch | AGPL-3.0 / SSPL-1.0 / Elastic License 2.0 (user's choice) | none | Checked 2026-11-26: `LICENSE.txt` and `licenses/AGPL-3.0+SSPL-1.0+ELASTIC-LICENSE-2.0.txt` at tag v9.5.6; `LICENSE.txt` unchanged at v9.5.7 (2026-12-02). No benchmark or publication clause in any of the three. The image runs the free Basic licence; ELv2 limits offering it as a managed service and circumventing licence keys, neither of which running and benchmarking it does. Native RRF fusion needs an Enterprise licence and is not used. |
| ClickHouse | Apache-2.0 | none | Checked 2026-11-26: `LICENSE` at tag v26.10.2.103-stable; unchanged at v26.11.7.10-stable (2026-12-02). |
| Redis Open Source 8 | RSALv2 / SSPL-1.0 / AGPL-3.0 (user's choice) | none | Checked 2026-11-26: `LICENSE.txt` at tag 8.10.3; unchanged at 8.12.0 (2026-12-02). RSALv2 and SSPL limit offering Redis as a service; running and benchmarking it is not that. |
| Valkey, valkey-search, valkey-json | BSD-3-Clause | none | Checked 2026-11-26: Valkey `COPYING` at 9.1.3, valkey-search `LICENSE` at 1.2.1. 2026-12-02: Valkey `COPYING` at 9.2.0 is reformatted and still BSD-3-Clause; valkey-search `LICENSE` unchanged at 1.3.0; valkey-json 1.1.0 is BSD-3-Clause as the bundle states. |
| DuckDB | MIT | none | Checked 2026-11-26: `LICENSE` at tag v2.0.0 (Stichting DuckDB Foundation); unchanged at v2.0.1 (2026-12-02). The vss and fts extensions are MIT too (duckdb/duckdb-vss, duckdb/duckdb-fts). |
| LanceDB OSS | Apache-2.0 | none | Checked 2026-11-26: `LICENSE` at tag v0.41.0; unchanged at v0.42.1 (2026-12-02). LanceDB Cloud and Enterprise (separate terms) are not used. |

## Datasets

| Dataset | Licence | Terms on results | Notes |
|---|---|---|---|
| LDBC SNB Interactive v1 data (scale factors 10 and 100) | LDBC Dataset license, 2022-03-15 (https://ldbcouncil.org/licensing/ldbc-data-set-license.txt); the generator is Apache-2.0 | results on it must not be called "LDBC benchmark" or anything equivalent; LDBC's Fair Use policy (https://ldbcouncil.org/benchmarks/fair-use-policies/) suggests "These are not LDBC Benchmark Results" and CC-BY 4.0 attribution | Checked 2026-11-28. The licence says nothing on redistributing the pre-generated files, so the suite does not mirror them; a mirror would hold data regenerated with the pinned Datagen. |

| BEIR SciDocs (text and hybrid areas) | CC BY 4.0 | attribution | Checked 2026-12-02: `LICENSE` of [allenai/scidocs](https://github.com/allenai/scidocs/blob/master/LICENSE), the dataset the BEIR copy is built from. It replaced BEIR SciFact (CC BY-NC 2.0, non-commercial). ArguAna, FiQA-2018 and NFCorpus were not used: no licence found at their sources. |

Other datasets and their licences are listed in `datasets/manifest.toml`.

**Not included:** ArangoDB (Community License forbids commercial use), MonkDB (proprietary, licence-keyed, terms not public) and TuringDB (checked 2026-11-21: the BSL 1.1 Additional Use Grant excludes creating a work that competes with it, and the Enterprise Licence forbids competitive analysis and publishing test results without written consent; `licenses/BSL.txt`, `licenses/TEL.txt` at 28c38b2fc0). See CHARTER.md §11.
