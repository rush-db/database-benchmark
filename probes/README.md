# Route probes

Standalone scripts that measure a system's current route next to the candidate routes its vendor documents, on a stack that is already up. A probe never starts or stops a stack, and its numbers are not results: they decide whether an adapter changes. When one does, the area is re-run with `rbench run` and the change is recorded in the run's `NOTES.md` and the system's `TUNING.md`.

Each probe states its routes and its run commands in its docstring. Other probes in this directory (Milvus, HelixDB, MongoDB, Weaviate) describe themselves the same way.

This page keeps the reasoning behind each adapter choice: what was probed, what was chosen and why, with the vendor documentation. It quotes no measured values. TODO (greenfield smokes): re-run every probe on the pinned versions during the first smoke pass, keep the output in that run's results directory, and cite those values here and in `TUNING.md`.

## Running a probe

The probes below use the shared SciFact helper `_scifact.py` (loads BEIR SciFact as the text and hybrid areas do, scores nDCG@10 and p50 latency over the 300 test queries after 50 warm-up queries). Each needs its stack up with the workstation profile, on the database cores, and the probe on the harness cores. Start one only when no other `rbench-*` stack is running (`docker compose ls`): `rbench up` takes `DB_CPUSET` 0-7, the cores of the main run.

```sh
set -a; . profiles/workstation-12g.env; set +a
.venv/bin/rbench up <system>
taskset -c 8-11 .venv/bin/python probes/<probe>.py | tee probes/<probe>.$(date -u +%Y%m%dT%H%M).log
.venv/bin/rbench down <system>
```

Each probe resets the system's benchmark data (`reset()`), so it runs on its own stack, not on one a run is using. Latencies come from one pass with one client: they show the order of magnitude of a route's cost, not a result.

---

## 1. ParadeDB: vector leg of the hybrid area (`paradedb-vector-recall.py`)

**Question.** The vector-only leg scored clearly below the other systems on the same SciFact vectors (5,183 documents, bge-small 384-d), and the score did not move with `paradedb.vector_cluster_max_probe`.

**Hypotheses and what the probe prints for each**

| Hypothesis | Check in the probe |
|---|---|
| The `SET` does not reach the query's session | `SHOW paradedb.vector_cluster_max_probe` on the adapter's connection after `set_guc`. The adapter is one psycopg connection in autocommit, and `SET` (not `SET LOCAL`) holds for the session, so this is expected to show 1 |
| The query falls back to a plain sort or a different plan | `EXPLAIN (ANALYZE, VERBOSE)` with `paradedb.vector_stats = on`: the pushed-down plan shows `Custom Scan (ParadeDB Base Scan)`, `TopKScanExecState`, and per-segment probe counts |
| Stored vectors differ from the dataset (cast, precision, normalisation) | All 5,183 stored vectors compared with the dataset's (max absolute difference) and their norms |
| The index loses neighbours that probing cannot recover | recall@10 of every route against an exact numpy top 10; route 3 (exact `ORDER BY` without `@@@`) against route 1 |
| Clustering trained on a 32% sample places vectors badly | Route 5: rebuilt with `training_sample_ratio = 1.0` |
| 1-bit quantized pre-scoring drops true neighbours before exact scoring | Route 4: `paradedb.max_scan_levels = 0` (diagnostic) |
| Clustering is the cause at this size | Route 6: `paradedb.vector_clustering_threshold` above the row count at `CREATE INDEX`, so segments keep flat vector storage |

On the small smoke vectors, recall stayed flat over the whole `max_probe` range and `training_sample_ratio = 1.0` recovered exact results. A probe setting that changes nothing at all, together with recall that stays flat, points to the index's build (clustering or quantization), not to the setting failing to reach the session. The probe tests both.

**Candidate routes and sources** (pinned to the version probed then, `v0.26.4`)

| Route | Source |
|---|---|
| `vector_cluster_max_probe`: a fraction 0.000001–1.0, default 0.02, "1.0 allows an exhaustive scan" | [docs/reference/vector/tuning.mdx @ v0.26.4](https://github.com/paradedb/paradedb/blob/v0.26.4/docs/reference/vector/tuning.mdx); GUC definition in [pg_search/src/gucs.rs @ v0.26.4](https://github.com/paradedb/paradedb/blob/v0.26.4/pg_search/src/gucs.rs) ("Resolved per segment as ceil(fraction * cluster_count) … 1.0 probes every cluster") |
| Query form `WHERE id @@@ pdb.all() ORDER BY embedding <=> q, id LIMIT k`; operator must match the opclass; how to recognise the pushed-down plan in `EXPLAIN` | [docs/reference/vector/querying.mdx @ v0.26.4](https://github.com/paradedb/paradedb/blob/v0.26.4/docs/reference/vector/querying.mdx); [current page](https://www.paradedb.com/docs/reference/vector/querying) |
| `training_sample_ratio` (default 0.32, 1.0 = every vector), `max_leaf_size` (default 100) | [docs/reference/indexing/indexing-vectors.mdx @ v0.26.4, Index Options](https://github.com/paradedb/paradedb/blob/v0.26.4/docs/reference/indexing/indexing-vectors.mdx) |
| `paradedb.vector_clustering_threshold` (default 500, segments below it keep flat storage, captured at `CREATE INDEX`), `paradedb.vector_stats` | [docs/reference/configuration.mdx @ v0.26.4, Vector Search](https://github.com/paradedb/paradedb/blob/v0.26.4/docs/reference/configuration.mdx); gucs.rs as above |
| `paradedb.max_scan_levels` (default 3; 0 disables quantized scoring). **Not on the documentation pages**, only registered in gucs.rs. `vector_recall_target` / `vector_router_recall_target` are ignored above 128 dimensions, so they are not probed | gucs.rs as above |

Version trap: the current website ([tuning](https://www.paradedb.com/docs/reference/vector/tuning), [indexing vectors](https://www.paradedb.com/docs/reference/indexing/indexing-vectors)) documents a later release. There `vector_cluster_max_probe` is an integer budget from 1 to 100,000 "in average-cluster units" (default 100, fractions rounded), `vector_adaptive_probing` exists, and `max_leaf_size` became `target_leaf_size` (default 200). On a newer image, 1.0 would be the *smallest* budget. The adapter's value and comments are right for 0.26.4 only; re-read the docs when the image moves.

**Outcome.** The question went to ParadeDB ([discussion #7611](https://github.com/paradedb/paradedb/discussions/7611)). The maintainer advised moving to 0.27.0, whose vector search was rewritten; the adapter now runs 0.27.0 with its integer probe budget, an exact PostgreSQL baseline, flat vector storage as its own series, and method checks on the plan (`systems/paradedb/TUNING.md`). The 0.26.4 routes above are kept as the record of what was checked.

---

## 2. Memgraph: text query form (`memgraph-text-query.py`)

**Question.** `text_search.search_all` scored far below the harness's reference BM25 and the other unstemmed systems on SciFact.

**Hypotheses**

- *A field prefix binds only the first term*: **not supported by the 3.14.0 source.** `search_all` passes `search_fields = ["all"]` to Tantivy's `QueryParser::for_index`, so `all` is the *default field*: every bare term goes to it, and terms are OR-ed (Tantivy's default; conjunction-by-default is not set). The `all:` in the old parser errors is the field name in Tantivy's message, not a prefix added to the query string.
- *Ordinary words become boolean operators* (most likely cause): before parsing, Memgraph upper-cases every whitespace-separated word equal to `and`, `or` or `not` in any case (`ToLowerCasePreservingBooleanOperators`). Tantivy 0.25 then reads `x AND y` as both required (`Occur::Must`) and `NOT x` as an exclusion (`Occur::MustNot`). A SciFact claim like "… does not reduce …" then excludes every document containing "reduce", and "A and B" requires both neighbours. `lucene_escape` lower-cases `AND`/`OR`/`NOT`, which this step undoes. The probe prints nDCG@10 separately for the queries that contain one of the three words.
- *Per-property scoring differs*: the `all` field joins the title and body values into one text; route 4 scores the title and body fields separately, through the documented `data.<prop>:` form.

**Candidate routes and sources**

| Route | Source |
|---|---|
| 1 `search_all` with the escaped query (current) | [Text search](https://memgraph.com/docs/querying/text-search) |
| 2 `search_all`, `and`/`or`/`not` sent as one-word phrases (`"not"`): the same bag of terms, no operators. A one-term phrase is a term query in Tantivy | Text search page (it links Tantivy's query syntax); [Tantivy 0.25 QueryParser](https://docs.rs/tantivy/0.25.0/tantivy/query/struct.QueryParser.html) (phrases in double quotes) |
| 3 `search_all`, the three words dropped (diagnostic: changes the query, not a candidate) | — |
| 4 `text_search.search` with `data.title:t data.body:t` for every term | Text search page (`data.<property>:` field form, boolean operators) |
| Source evidence | Memgraph v3.14.0: [text_index.cpp](https://github.com/memgraph/memgraph/blob/v3.14.0/src/storage/v2/indices/text_index.cpp) (search modes and fields), [text_index_utils.cpp](https://github.com/memgraph/memgraph/blob/v3.14.0/src/storage/v2/indices/text_index_utils.cpp) (`ToLowerCasePreservingBooleanOperators`), [mgcxx/text_search/src/lib.rs](https://github.com/memgraph/memgraph/blob/v3.14.0/mgcxx/text_search/src/lib.rs) (`search_gids_pinned`: `QueryParser::for_index(index, search_fields)`); Tantivy 0.25 [query_grammar.rs](https://github.com/quickwit-oss/tantivy/blob/0.25.0/query-grammar/src/query_grammar.rs) (`aggregate_infallible_expressions`: AND → Must) |

**Outcome.** Route 2 is the adapter's route: `MemgraphAdapter` quotes `and`, `or` and `not` as one-word phrases after `lucene_escape` (`quote_operators` in `rbench/adapters/memgraph.py`), recorded in `systems/memgraph/TUNING.md` with the source lines above. To report to Memgraph: lower-case `and`/`or`/`not` inside a plain query become operators, which the docs do not say.

---

## 3. FalkorDB: full-text relevance (`falkordb-text-query.py`)

**Question.** Full-text relevance was far below the harness's reference BM25 with every query form the adapter tried, with and without the index's `stopwords` option.

**What the 4.22.3 source shows**

- No scorer option. `db.idx.fulltext.queryNodes(label, query)` takes two arguments and calls `RediSearch_IterateQuery`, which parses with **dialect 1** and takes the scorer named `DEFAULT_SCORER_NAME` = `"TFIDF"`. BM25 exists in the bundled RediSearch but cannot be selected from Cypher or index options. FalkorDB 6.0.4 also pins `TFIDF` at start-up ("FalkorDB compares absolute fulltext scores against the legacy TFIDF magnitudes"). The docs agree: "scores are TF-IDF, based on term frequency and how closely terms are grouped".
- Why the union inverts relevance: RediSearch's TFIDF divides a document's score by a proximity factor, `slop` = the summed minimum distance between consecutive matched terms (`IndexResult_MinOffsetDelta`). In a union of a sentence's terms, a document that matches more of them usually has a larger slop and can score lower than one matching a single term. Adding common words such as `of|a` to a union lowers the relevant document's score.
- No stop words by default: FalkorDB passes an empty stop-word list to RediSearch unless the index sets `stopwords`. Very common words are then matched and add to the slop.

**Candidate routes** (documented FalkorDB options and RediSearch query syntax only)

| Route | Source |
|---|---|
| A1 union `a\|b\|c` (the route before the probe) · A2 intersection `a b c` · A3 optional terms `~a ~b ~c` · A4 union plus optionals `(a\|b\|c) ~a ~b ~c` ("documents containing bar will rank higher") | [FalkorDB full-text index](https://docs.falkordb.com/cypher/indexing/fulltext-index) (refers to RediSearch syntax for the rest); [RediSearch query syntax](https://redis.io/docs/latest/develop/ai/search-and-query/advanced-concepts/query_syntax/) (`\|` union, `~` optional, dialect-1 precedence) |
| B1–B4: the same four on an index with `stopwords` = RediSearch's default English list (`db.idx.fulltext.createNodeIndex({label, stopwords: [...]}, 'title', 'body')`) | FalkorDB full-text index page (index-level `stopwords`); options in [proc_fulltext_create_index.c @ v4.22.3](https://github.com/FalkorDB/FalkorDB/blob/v4.22.3/src/procedures/proc_fulltext_create_index.c); list from RediSearch [stopwords.h @ 469c489](https://github.com/FalkorDB/RediSearch/blob/469c489a38cf79dd9fc9578bf10189a6a9201a01/src/stopwords.h) |
| C1, C4: one `content` property (title + ' ' + body) with the same stop words (diagnostic: a modelling change, like ParadeDB's generated column) | as above |
| Source evidence | FalkorDB v4.22.3 [src/index/index.c](https://github.com/FalkorDB/FalkorDB/blob/v4.22.3/src/index/index.c) (`RediSearch_IndexOptionsSetStopwords(idx_options, NULL, 0)`, `Index_Query` → `RediSearch_IterateQuery`), [proc_fulltext_query_node.c](https://github.com/FalkorDB/FalkorDB/blob/v4.22.3/src/procedures/proc_fulltext_query_node.c); RediSearch fork @ `469c489` [redisearch_api.c](https://github.com/FalkorDB/RediSearch/blob/469c489a38cf79dd9fc9578bf10189a6a9201a01/src/redisearch_api.c) (`handleIterCommon`: `DEFAULT_SCORER_NAME`, dialect 1), [ext/default.c](https://github.com/FalkorDB/RediSearch/blob/469c489a38cf79dd9fc9578bf10189a6a9201a01/src/ext/default.c) (`tfIdfInternal`: `tfidf /= slop`), [index_result.c](https://github.com/FalkorDB/RediSearch/blob/469c489a38cf79dd9fc9578bf10189a6a9201a01/src/index_result.c) (`IndexResult_MinOffsetDelta`); FalkorDB v6.0.4 [src/module_init.rs](https://github.com/FalkorDB/FalkorDB/blob/v6.0.4/src/module_init.rs) (`RediSearch_SetDefaultScorer("TFIDF")`) |

Per-field weights (`weight`) and phonetic matching are also documented, but neither changes the scorer or the slop, so they are not probed. Client-side score summing is excluded on purpose.

**Outcome.** The adapter's route is B3: the index's `stopwords` option set to RediSearch's default English list, with the terms sent as optional terms (`~a ~b ~c`), both documented; on FalkorDB 6.0 the index is created after the load and before any other index on the label (`systems/falkordb/TUNING.md`). The scorer stays TF-IDF with the proximity divisor, so FalkorDB's text results are labelled TF-IDF and not compared on quality until its maintainers confirm the right query form. The source findings (no scorer option, slop on unions) are the open vendor question. C routes were not adopted: the other graph adapters index `title` and `body` as two properties.
