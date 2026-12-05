"""Dataset loading for every discipline.

Smoke scale uses the deterministic generators in synthetic.py. Full scale
reads the public datasets that datasets/fetch.sh downloads and checks
(SHA-256 in datasets/manifest.toml). Each loader returns the same shapes the
synthetic generators do, so disciplines don't care where data comes from.
"""

from __future__ import annotations

import functools
import glob
import json
import os
from typing import TYPE_CHECKING, Any

import numpy as np

from ..adapters.base import Doc, VectorItem
from . import synthetic

if TYPE_CHECKING:
    from ..disciplines.common import Ctx

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

DEFAULTS = {"vectors": "dbpedia-openai-1m", "docs": "beir-scidocs", "graph": "ldbc-snb-sf100"}

# The dev scale reads the same public data, cut to fit a 32 GB workstation.
# Its numbers are publishable with the scale and host profile stated next to
# them (CHARTER §2).
SCALE_DATASETS = {
    "dev": {"vectors": "dbpedia-openai-100k", "docs": "beir-scidocs", "graph": "ldbc-snb-sf10"},
    "full": {"vectors": "dbpedia-openai-1m", "docs": "beir-scidocs", "graph": "ldbc-snb-sf100"},
}


def data_dir() -> str:
    """Host directory shared with every container at /bench-data (read-only)."""
    d = os.environ.get("RBENCH_DATA", os.path.join(ROOT, "datasets", "cache"))
    os.makedirs(d, exist_ok=True)
    return d


def _path(*parts: str) -> str:
    p = os.path.join(data_dir(), *parts)
    if not os.path.exists(p):
        raise FileNotFoundError(f"{p} is missing: run `make datasets` (datasets/fetch.sh) first")
    return p


def _choice(ctx: "Ctx", kind: str) -> str:
    if ctx.scale == "smoke":
        return "synthetic"
    return ctx.datasets.get(kind) or SCALE_DATASETS.get(ctx.scale, {}).get(kind) or DEFAULTS[kind]


# --- vectors ------------------------------------------------------------------

def load_vectors(ctx: "Ctx") -> synthetic.VectorSet:
    name = _choice(ctx, "vectors")
    p = ctx.params
    if name == "synthetic":
        return synthetic.vector_set(p["vectors"], p["dims"], p["vector_queries"])
    if name.startswith("dbpedia-openai"):
        n = {"dbpedia-openai-10k": 10_000, "dbpedia-openai-100k": 100_000, "dbpedia-openai-1m": DBPEDIA_ROWS - p["vector_queries"]}[name]
        return _dbpedia(n, p["vector_queries"])
    if name in ("sift-128-euclidean", "glove-100-angular"):
        return _ann_hdf5(name, p["vector_queries"])
    raise ValueError(f"unknown vector dataset {name}")


def _with_payload(x: np.ndarray, queries: np.ndarray, metric: str, seed: int = 7) -> synthetic.VectorSet:
    """Attach the suite's payload columns to real vectors. category is the
    nearest of 10 fixed random directions (correlated with the vectors);
    tenant, price and active are seeded and uniform (uncorrelated)."""
    rng = np.random.default_rng(seed)
    dirs = rng.normal(size=(10, x.shape[1])).astype(np.float32)
    cat = np.argmax(x @ dirs.T, axis=1)
    tenant = rng.integers(0, 1000, size=len(x))
    price = np.exp(rng.uniform(0, np.log(1000), size=len(x)))
    active = rng.random(size=len(x)) < 0.9
    payloads = [
        {"category": synthetic.CATEGORIES[int(cat[i])], "tenant": int(tenant[i]), "price": round(float(price[i]), 2), "active": bool(active[i])}
        for i in range(len(x))
    ]
    items = synthetic.VectorItems(np.ascontiguousarray(x, dtype=np.float32), payloads)
    return synthetic.VectorSet(items, queries.astype(np.float32), x.shape[1], metric, {"category": "str", "tenant": "int", "price": "float", "active": "bool"})


DBPEDIA_ROWS = 1_000_000  # rows in KShivendu/dbpedia-entities-openai-1M


@functools.lru_cache(maxsize=2)  # every area and repetition of a run reuses one copy
def _dbpedia(n: int, n_queries: int) -> synthetic.VectorSet:
    """KShivendu/dbpedia-entities-openai-1M (MIT): 1536-d text-embedding-ada-002.
    The first n rows are the corpus; the last n_queries rows of the 1M set are
    held out as queries, so the corpus never holds a query: the full cut is
    the first 999,000 rows. The cut is cached next to the shards as .npy."""
    if n + n_queries > DBPEDIA_ROWS:
        raise ValueError(f"a corpus of {n} and {n_queries} held-out queries overlap in the {DBPEDIA_ROWS:,}-row set")
    root = _path("dbpedia-openai-1m")
    xp, qp = os.path.join(root, f"openai-first-{n}.npy"), os.path.join(root, f"openai-last-{n_queries}.npy")
    if not (os.path.exists(xp) and os.path.exists(qp)):
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        shards = sorted(glob.glob(os.path.join(root, "*.parquet")))
        if len(shards) != 26:
            raise FileNotFoundError(f"{root} has {len(shards)} of 26 shards: run `make datasets` first")

        def read(path: str) -> np.ndarray:
            col = pq.read_table(path, columns=["openai"]).column("openai").combine_chunks()
            return np.asarray(pc.list_flatten(col), dtype=np.float32).reshape(len(col), -1)

        parts, have = [], 0
        for f in shards:
            if have >= n:
                break
            parts.append(read(f))
            have += len(parts[-1])
        np.save(xp, np.concatenate(parts)[:n])
        np.save(qp, read(shards[-1])[-n_queries:])
    return _with_payload(np.load(xp), np.load(qp), "cosine")


def _ann_hdf5(name: str, n_queries: int) -> synthetic.VectorSet:
    """ann-benchmarks HDF5 files: train / test vectors (MIT-licensed harness;
    SIFT and GloVe licences are recorded in datasets/manifest.toml)."""
    import h5py

    with h5py.File(_path(f"{name}.hdf5"), "r") as fh:
        x = np.asarray(fh["train"], dtype=np.float32)
        q = np.asarray(fh["test"][:n_queries], dtype=np.float32)
    metric = "l2" if name.endswith("euclidean") else "cosine"
    return _with_payload(x, q, metric)


# --- documents ----------------------------------------------------------------

def load_docs(ctx: "Ctx", with_vectors: bool) -> synthetic.DocSet:
    name = _choice(ctx, "docs")
    p = ctx.params
    if name == "synthetic":
        return synthetic.doc_set(p["docs"], p["doc_queries"], p["doc_dims"] if with_vectors else None)
    if name.startswith("beir-"):
        return _beir(name.removeprefix("beir-"), with_vectors)
    raise ValueError(f"unknown document dataset {name}")


def _beir(name: str, with_vectors: bool) -> synthetic.DocSet:
    """BEIR test split. Embeddings (hybrid only) come from one pinned model,
    BAAI/bge-small-en-v1.5 via fastembed, cached next to the corpus with the
    model hash recorded (make embeddings)."""
    root = _path(f"beir-{name}")
    ids: dict[str, int] = {}
    docs: list[Doc] = []
    with open(os.path.join(root, "corpus.jsonl"), encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            ids[d["_id"]] = len(ids)
            docs.append(Doc(ids[d["_id"]], d.get("title", ""), d.get("text", "")))
    qtext: dict[str, str] = {}
    with open(os.path.join(root, "queries.jsonl"), encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            qtext[d["_id"]] = d["text"]
    qrels: dict[int, dict[int, int]] = {}
    qids: dict[str, int] = {}
    with open(os.path.join(root, "qrels", "test.tsv"), encoding="utf-8") as fh:
        next(fh)
        for line in fh:
            q, d, score = line.rstrip("\n").split("\t")
            if d in ids and q in qtext:
                qi = qids.setdefault(q, len(qids))
                qrels.setdefault(qi, {})[ids[d]] = int(score)
    dims = None
    qvec: dict[int, list[float]] = {}
    if with_vectors:
        emb = np.load(_path(f"beir-{name}", "bge-small-en-v1.5.corpus.npy"))
        qemb = np.load(_path(f"beir-{name}", "bge-small-en-v1.5.queries.npy"))
        dims = emb.shape[1]
        docs = [Doc(d.doc_id, d.title, d.body, emb[d.doc_id].tolist()) for d in docs]
        order = json.load(open(_path(f"beir-{name}", "bge-small-en-v1.5.queries.json")))
        for q, qi in qids.items():
            qvec[qi] = qemb[order.index(q)].tolist()
    queries = [(qi, qtext[q], qvec.get(qi)) for q, qi in qids.items()]
    return synthetic.DocSet(docs, queries, qrels, dims)


# --- graph --------------------------------------------------------------------

def load_graph(ctx: "Ctx") -> tuple[list[dict[str, Any]], list[tuple[int, int]]]:
    name = _choice(ctx, "graph")
    if name == "synthetic":
        return synthetic.social_graph(ctx.params["graph_nodes"])
    if name in LDBC_SF:
        return _ldbc_persons(name)
    raise ValueError(f"unknown graph dataset {name}")


# LDBC SNB Interactive v1 data in the CsvBasic layout, as LDBC publishes it
# pre-generated (datasets/manifest.toml): scale factor per dataset name.
LDBC_SF = {"ldbc-snb-sf10": "10", "ldbc-snb-sf100": "100"}
LDBC_NOTICE = "Uses data generated by the LDBC SNB Datagen. These are not LDBC Benchmark Results, and they have not been audited."


def _year(v: str) -> int:
    """Birthday as LongDateFormatter (epoch milliseconds) or an ISO date."""
    import datetime as dt

    if v.lstrip("-").isdigit() and len(v) > 8:
        return dt.datetime.fromtimestamp(int(v) / 1000, dt.timezone.utc).year
    return int(v[:4])


def _ldbc_files(root: str, table: str) -> list[str]:
    """Every part file of one CsvBasic table (``<table>_<i>_<j>.csv``)."""
    import re

    pat = re.compile(rf"^{re.escape(table)}_\d+_\d+\.csv$")
    out = [os.path.join(d, f) for d, _, fs in os.walk(root) for f in fs if pat.match(f)]
    if not out:
        raise FileNotFoundError(f"no {table}_*_*.csv under {root}: run `make datasets` (datasets/fetch.sh) first")
    return sorted(out)


@functools.lru_cache(maxsize=1)
def _ldbc_persons(name: str) -> tuple[list[dict[str, Any]], list[tuple[int, int]]]:
    """The Person-KNOWS graph of LDBC SNB (Interactive v1, CsvBasic): every
    Person, every KNOWS edge (undirected, stored once per pair), person ids
    remapped to 0..n-1 in file order. Node attributes are real LDBC values:
    `city` is the name of the Place the person isLocatedIn, `birth_year`,
    `browser` (browserUsed)."""
    import csv

    root = _path(name)

    def rows(table: str):
        for path in _ldbc_files(root, table):
            with open(path, encoding="utf-8", newline="") as fh:
                rd = csv.reader(fh, delimiter="|")
                header = next(rd)
                for r in rd:
                    yield header, r

    places = {r[0]: r[1] for _, r in rows("place")}
    lives = {r[0]: places.get(r[1], "") for _, r in rows("person_isLocatedIn_place")}
    remap: dict[str, int] = {}
    nodes: list[dict[str, Any]] = []
    for header, r in rows("person"):
        rec = dict(zip(header, r))
        remap[rec["id"]] = len(remap)
        nodes.append({"node_id": remap[rec["id"]], "city": lives.get(rec["id"], ""), "birth_year": _year(rec["birthday"]), "browser": rec.get("browserUsed", "")})
    edges: set[tuple[int, int]] = set()
    for _, r in rows("person_knows_person"):
        a, b = remap[r[0]], remap[r[1]]
        if a != b:
            edges.add((min(a, b), max(a, b)))
    return nodes, sorted(edges)


# The public data each area reads (the rest generate theirs), and the
# manifest.toml entry a cut is made from.
AREA_DATA = {"vector": "vectors", "filtering": "vectors", "text": "docs", "hybrid": "docs", "traversals": "graph"}
FETCHED_AS = {"dbpedia-openai-100k": "dbpedia-openai-1m", "dbpedia-openai-10k": "dbpedia-openai-1m"}


def fetch_names(scale: str, areas: list[str]) -> list[str]:
    """manifest.toml entries a run of these areas at this scale reads, so a
    VM running one system downloads only those (SF100 alone is 26 GB)."""
    kinds = {AREA_DATA[a] for a in areas if a in AREA_DATA}
    names = [SCALE_DATASETS[scale][k] for k in ("vectors", "docs", "graph") if k in kinds]
    return list(dict.fromkeys(FETCHED_AS.get(n, n) for n in names))


def system_fetch_names(system: Any, scale: str) -> list[str]:
    """fetch_names for one system's areas at a scale; traversals count only
    where its adapter has them (the area loads no graph otherwise)."""
    return fetch_names(scale, data_areas(system, scale))


def data_areas(system: Any, scale: str) -> list[str]:
    return [a for a in system.areas_at(scale) if a != "traversals" or system.adapter_class().graph_supported()]


def prepare(scale: str, areas: list[str] | None = None) -> list[str]:
    """Build a scale's dataset cuts once, before any database starts (the
    runner's prelude): the vector cut and the LDBC graph, each only when one
    of `areas` reads it (default: both). Returns one line per dataset. BEIR
    embeddings are built by datasets/embed.py."""
    from types import SimpleNamespace

    from ..disciplines.common import SCALES

    ctx = SimpleNamespace(scale=scale, datasets={}, params=SCALES[scale])
    kinds = {AREA_DATA[a] for a in areas if a in AREA_DATA} if areas is not None else {"vectors", "graph"}
    out = []
    if "vectors" in kinds:
        vs = load_vectors(ctx)
        out.append(f"{_choice(ctx, 'vectors')} {vs.items.x.shape} queries {vs.queries.shape}")
    if "graph" in kinds:
        nodes, edges = load_graph(ctx)
        out.append(f"{_choice(ctx, 'graph')} {len(nodes)} persons {len(edges)} knows edges")
    return out
