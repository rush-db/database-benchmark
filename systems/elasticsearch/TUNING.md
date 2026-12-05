# Elasticsearch 9.5.7: tuning

**Image:** `docker.elastic.co/elasticsearch/elasticsearch:9.5.7` (Elastic's own registry, as at 9.5.6, when the Docker Hub official image skipped that release; digest in `digests.lock`) · **Licence:** source under AGPLv3 / SSPLv1 / Elastic License 2.0 at the user's choice (`LICENSE.txt` and `licenses/` at tag v9.5.6); the image runs the free Basic licence. None of the three licences restricts publishing benchmark results · **Durability class:** A

**Client:** the official `elasticsearch` Python client 9.x (same major as the server), HTTP keep-alive, `helpers.bulk` for loads.

**Client encoding (CHARTER §12):** the official client; vectors as JSON float arrays.

**Version:** 9.5.6 (2026-11-02) is the latest release at least two weeks old (checked 2026-11-26; 9.5.7 came out on 2026-11-23). Re-checked 2026-11-29 when the run was queued: 9.5.7 is still under two weeks old.

**Status:** smoked at the previous pin on 2026-11-29 (every area ran) and at this pin on 2026-12-02.

**Upgrade from 9.5.6 (2026-12-02).** 9.5.7 (2026-11-23) is a patch release of 9.5: security fixes, the bundled JDK moved to 27.0.1.1, ES|QL and other fixes ([release notes](https://www.elastic.co/docs/release-notes/elasticsearch#elasticsearch-9.5.7-release-notes)); none changes a setting or route the suite uses. `LICENSE.txt` is unchanged.

## Server settings changed from the shipped defaults

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `discovery.type` | multi-node discovery | `single-node` | One node, as every system here runs | [Single-node discovery](https://www.elastic.co/docs/deploy-manage/deploy/self-managed/install-elasticsearch-docker-basic) |
| `xpack.security.enabled` | `true` | `false` | The port is bound to the loopback; no TLS or authentication in the request path (the other systems run without TLS too) | same |
| `cluster.routing.allocation.disk.threshold_enabled` | `true` | `false` on the dev profile only (`ES_DISK_THRESHOLD_ENABLED`) | The shared dev host's disk is above the 85% low watermark, where new indices stop being allocated; no effect on speed. Full-scale runs keep the default | [Disk-based shard allocation](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings) |

The JVM heap is left to Elasticsearch's automatic sizing from the container's memory limit (the documented default for containers); the rest of the memory is page cache for the vector and Lucene files.

## Index settings applied by the adapter

| Setting | Default | Benchmark value | Why | Source |
|---|---|---|---|---|
| `number_of_replicas` | 1 | 0 | One node: a replica can never be assigned | [Index settings](https://www.elastic.co/docs/reference/elasticsearch/index-settings/index-modules) |
| `refresh_interval` during a bulk load | `1s` | `-1`, then back to the default, a refresh and (vector indices) a force merge to one segment; the clock stops after them | "Disable refresh … during bulk indexing"; "force merge … read-only indices" for kNN | [Tune for indexing speed](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed), [Tune approximate kNN search](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/approximate-knn-search) |
| Payload fields, "no payload index" series | indexed | `index: false` (doc values kept) | Such fields are still queryable from doc values, slower: that is the no-index case | [`index` mapping parameter](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/mapping-index) |

## How each area is served

| Area | Route | Label |
|---|---|---|
| Vector | Exact: `dense_vector` with `index: false` and a `script_score` query (`cosineSimilarity + 1`), the documented exact route. Approximate: `knn` with `num_candidates` swept (at most 10,000). Three labelled index types: the vendor default for ≥384 dimensions (`bbq_hnsw`: binary quantization with re-scoring; Enterprise-only `bbq_disk` is not available on Basic), full-precision `hnsw` and `int8_hnsw`, all at the default graph settings (`m` 16, `ef_construction` 100). The index type the server built is read back from the mapping and recorded as a check | built-in |
| Filtering | `knn.filter` (applied during the approximate search) and `script_score` over a `bool` filter for exact; pure filter reads page with `search_after` on `doc_id` (`from + size` stops at 10,000) | built-in |
| Text | `title` and `body` as `text` with the `standard` (default) or `english` analyzer; `multi_match` over both, BM25 | built-in |
| Hybrid | The `rrf` and `linear` retrievers need an Enterprise licence (a Basic cluster answers 403), so both RRF and DBSF are fused in the harness from a `multi_match` leg and a `knn` leg (a `flat` vector index over the documents) | client-side |
| Schema | `GET _mapping` (dynamic mapping fixes a field's type the first time it is seen; later documents with another type are rejected, which the load records) | built-in |
| Schema (series 2-6) | One index `<entity>_v<n>` behind the alias `<entity>`. Type: `dynamic: strict` (unknown fields refused) with `index.mapping.coerce: false` (a value of the wrong JSON type is refused, not coerced) ([dynamic](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/dynamic), [coerce](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/coerce)); `document_parsing_exception` and `strict_dynamic_mapping_exception` are rejections. Required: mappings have no required fields, so a `fail` processor per required field in the index's `default_pipeline` ([Fail processor](https://www.elastic.co/docs/reference/enrich-processor/fail-processor)); `fail_processor_exception` is a rejection; labelled emulated. Unique: **not supported**, only `_id` is unique. Fields outside the declared secondary indexes are mapped `index: false` (doc values kept). Clean describe: `GET _mapping` (types, indexed fields, the entity name in `_meta`, since index names are lower case) + `GET _ingest/pipeline/rbench-*` (required fields from the processor tags), 2 round trips; the mapping names no key and there are no foreign keys. Changes: type change and rename by a new index, `_reindex` with a painless script that rewrites `_source` (`wait_for_completion=false`, `GET _tasks/<id>` polled until `completed`), then one atomic `_aliases` request (add the new index, `remove_index` the old), the documented route for changing an existing field's mapping ([Update mapping API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-put-mapping)); a field alias is not used, since it leaves `_source` under the old name. Writes that reach the old index during the reindex are not copied (probe ids only). Add field: put mapping, then a `set` processor with `override: false` in the default pipeline (the default for later writes), then `_update_by_query?pipeline=` over documents missing the field ([Update by query](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/update-by-query-api)). Index on loaded data: every mapped field is indexed at write, so the route is a new keyword sub-field (put mapping adds a multi-field) plus `_update_by_query` ("pick up a new property"); usable when the task completes | type, describe, changes, index: built-in; required: emulated (ingest pipeline); unique: not supported |
| Write | `_bulk` (5,000 documents per request); nested JSON as one document per customer with object arrays; CSV parsed in the harness (no server-side CSV loader). Single-row commits: one `index` request each | built-in / client-side (CSV) |
| Aggregations | `terms`-sourced `composite` aggregation, paged, with `sum`/`avg`/`min`/`max` sub-aggregations; count distinct counts composite buckets (exact; `cardinality` is approximate) | built-in |
| Traversals | Not supported (no graph model) | not supported |

**Durability:** `index.translog.durability: request` (the default) fsyncs the translog before acknowledging each request: class A.
