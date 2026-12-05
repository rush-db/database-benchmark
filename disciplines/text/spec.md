# Area 3: Text search

## Datasets

BEIR SciDocs (25,657 scientific papers as title and abstract, 1,000 test queries: a paper's title, with the papers it cites or that are co-read with it as relevant; 4,928 relevant judgements) at dev and full scale, CC BY 4.0 ([allenai/scidocs](https://github.com/allenai/scidocs/blob/master/LICENSE)). It replaced BEIR SciFact (CC BY-NC 2.0, non-commercial) on 2026-12-02; results on SciFact are not compared with results on SciDocs. NFCorpus and TREC-COVID are in the manifest as optional extra sets and are not part of the headline runs

Smoke runs use the deterministic generators in `rbench/datasets/synthetic.py` instead; smoke numbers are never published.

## What is measured

nDCG@10, MRR, QPS, index size, index lag (eventual vs immediate)

## How the harness runs it

- **Series:** one per analyzer the adapter declares (`text_analyzers`: default, and `english` where the system has one).
- **Metrics:** nDCG@10 and MRR@10 against the qrels, QPS, p50/p95/p99 latency, load time, index lag (time until the last document is findable).
- **Recorded with each result:** the scoring function (`text_scoring`: BM25, BM25F, TF-IDF, `ts_rank`).
- **Code:** `rbench/disciplines/text.py`.

## Details that need care (from the suite plan)

Scoring is labelled BM25, TF-IDF (FalkorDB) or `ts_rank` (Postgres `tsvector`, not BM25; ParadeDB is the BM25 column). Analyzers differ (RushDB has no stemming or stop words), so each runs with its default and with its closest match to the others. Weaviate is BM25F, and runs with the `english` analyzer as well as its default. Milvus runs BM25 as a sparse-vector function over a `VARCHAR`/`TEXT` field. Its 3.0 default for BM25 is Block-Max MaxScore once the new index version is enabled, and that is recorded.
