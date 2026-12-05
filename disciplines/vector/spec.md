# Area 1: Vector search

## Datasets

DBpedia entities embedded with OpenAI `text-embedding-ada-002` (1536-d): 100K at dev scale, 1M at full scale (`datasets/manifest.toml`). SIFT-1M 128-d and GloVe-100 are in the manifest as optional extra sets and are not part of the headline runs

Smoke runs use the deterministic generators in `rbench/datasets/synthetic.py` instead; smoke numbers are never published.

## What is measured

recall@10 against QPS over an `ef`/`nProbe` sweep; index build time; index memory; time until queryable

## How the harness runs it

- **Series:** one per index type an adapter declares in `vector_series()` (exact, HNSW, IVF, DiskANN, flat, dynamic). Each series sweeps the system's own search-breadth parameter.
- **Per series:** load time, time until queryable (load + index build + settle), recall@10 and QPS at every sweep point, p50/p95/p99 latency, CPU-seconds, RSS and disk I/O from the cgroup sampler.
- **Server settings:** a series that needs a documented server setting (`VectorSeries.server_env`, for example RushDB's graph precision) runs after the other series on a new, empty stack started with it; its rows record `server_env`, and the default stack is brought back afterwards. What a system reports about the index it built (RushDB: graph segments by precision) is recorded on the load row (`build_info`), and an adapter that can read back the precision checks it.
- **Oracle:** brute-force top-10 by the same metric (`rbench.oracle.exact_knn`), ties broken by id.
- **Checks:** an exact series must reach recall@10 ≥ 0.99; any series with recall 0 is marked wrong.
- **Code:** `rbench/disciplines/vector.py`.

## Details that need care (from the suite plan)

**Exact against HNSW:** each system's exact mode is a separate series (RushDB `mode: exact`, Qdrant `exact: true`, pgvector sequential scan, MongoDB `exact: true`). The crossover point (number of vectors where approximate search starts to win) is reported for every system. **Quantization:** off for the baseline. Quantized runs are a labelled series with rescoring or oversampling on. **RushDB:** HNSW parameters are fixed at library defaults; the graph precision is I8 by default from 3.0.16, with F16 as its own series, each verified from the index stats. Disclose this, and record its `annWarming` / `lowConfidence` / `budget` fallbacks. **Weaviate** has three index types, each its own series: `hnsw`, `flat` (exact) and `dynamic` (flat until a threshold, then HNSW). Its `dynamic` threshold is a crossover point the vendor chose, so it is reported next to the measured one. Leave `DEFAULT_QUANTIZATION` unset and keep each collection's config in the run record. **Chroma** single-node has HNSW only, with no exact mode, so its exact cell is "not supported". Its `hnsw:search_ef` / `construction_ef` / `M` are swept like the others. **Milvus** has the widest choice of index types: `FLAT` (exact), `IVF_FLAT`, `HNSW` and `DISKANN`, each a labelled series, with GPU indexes out of scope. Milvus 3.0's new index versions are opt-in (`dataCoord.targetVecIndexVersion=10`), so both the default and the opt-in version are run and labelled.

## Cold start (CHARTER §5)

With `RBENCH_COLD=1` (a separate pass, its own results directory), the first ANN series of each system also gets a cold-start series after its warm sweep: the database containers are restarted with their data (`docker compose restart`), the adapter reconnects, and the sweep's middle point is queried with no warm-up. Recorded: `restart_s` (restart until the readiness probe passes), `first_query_s` (until the first query is answered, retrying while the system loads its indexes) and the latency and recall of the next 100 queries. The OS page cache is not dropped, which needs root on the host, so this is a cold process, not a cold disk, and the label says so. Cold-start series are never placed with warm ones.

