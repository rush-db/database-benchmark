"""Deterministic synthetic datasets.

Used for smoke runs and CI, for the RushDB-specific scenarios (drifting JSON,
many tenants), and as a stand-in until the public datasets are fetched
(datasets/fetch.sh). Every generator takes a seed and returns the same data on
every machine.
"""

from __future__ import annotations

import csv
import random
from dataclasses import dataclass
from collections.abc import Sequence
from typing import Any, Optional

import numpy as np

from ..adapters.base import Doc, VectorItem

CATEGORIES = ["books", "music", "games", "tools", "garden", "toys", "food", "sport", "health", "travel"]


# --- Vectors with payloads (areas 1-2) ---------------------------------------

class VectorItems(Sequence):
    """VectorItem view over one float32 matrix. A row becomes a Python list only
    when an adapter reads it, so 1M x 1536 stays 6 GB instead of ~50 GB of
    Python floats. Doc ids are row numbers."""

    def __init__(self, x: np.ndarray, payloads: list[dict[str, Any]]):
        assert len(x) == len(payloads)
        self.x = x
        self.payloads = payloads

    def __len__(self) -> int:
        return len(self.payloads)

    def __getitem__(self, i):  # type: ignore[override]
        if isinstance(i, slice):
            return [self[j] for j in range(*i.indices(len(self)))]
        return VectorItem(int(i), self.x[i].tolist(), self.payloads[i])


@dataclass
class VectorSet:
    items: Sequence[VectorItem]
    queries: np.ndarray
    dims: int
    metric: str
    payload_fields: dict[str, str]

    @property
    def matrix(self) -> np.ndarray:
        if isinstance(self.items, VectorItems):
            return self.items.x
        return np.asarray([it.vector for it in self.items], dtype=np.float32)


def vector_set(n: int, dims: int, n_queries: int = 100, clusters: int = 32, seed: int = 7) -> VectorSet:
    """Gaussian clusters on the unit sphere, so ANN has structure to exploit.

    Payload fields:
      category (str, 10 values, correlated with the cluster: filters that
                agree with the vectors)
      tenant   (int, 0..999, uniform: filters uncorrelated with the vectors)
      price    (float, 1..1000, log-uniform: range filters)
      active   (bool, 90% true)
    """
    rng = np.random.default_rng(seed)
    centres = rng.normal(size=(clusters, dims)).astype(np.float32)
    centres /= np.linalg.norm(centres, axis=1, keepdims=True)
    assign = rng.integers(0, clusters, size=n)
    x = centres[assign] + 0.35 * rng.normal(size=(n, dims)).astype(np.float32) / np.sqrt(dims) * 4
    x /= np.linalg.norm(x, axis=1, keepdims=True)
    tenant = rng.integers(0, 1000, size=n)
    price = np.exp(rng.uniform(0, np.log(1000), size=n))
    active = rng.random(size=n) < 0.9
    payloads = [
        {
            "category": CATEGORIES[int(assign[i]) % len(CATEGORIES)],
            "tenant": int(tenant[i]),
            "price": round(float(price[i]), 2),
            "active": bool(active[i]),
        }
        for i in range(n)
    ]
    items = VectorItems(x.astype(np.float32), payloads)
    qa = rng.integers(0, clusters, size=n_queries)
    q = centres[qa] + 0.35 * rng.normal(size=(n_queries, dims)).astype(np.float32) / np.sqrt(dims) * 4
    q /= np.linalg.norm(q, axis=1, keepdims=True)
    return VectorSet(
        items=items,
        queries=q.astype(np.float32),
        dims=dims,
        metric="cosine",
        payload_fields={"category": "str", "tenant": "int", "price": "float", "active": "bool"},
    )


# --- Documents with relevance judgements (areas 3-4) --------------------------

_TOPIC_WORDS = [
    ["graph", "node", "edge", "traversal", "neighbour", "path", "vertex", "hop"],
    ["vector", "embedding", "similarity", "cosine", "nearest", "recall", "index", "dimension"],
    ["ledger", "invoice", "payment", "refund", "account", "balance", "currency", "audit"],
    ["patient", "clinic", "diagnosis", "dosage", "symptom", "therapy", "record", "nurse"],
    ["shipment", "warehouse", "carrier", "parcel", "route", "delivery", "customs", "pallet"],
    ["sensor", "telemetry", "voltage", "reading", "device", "firmware", "signal", "battery"],
    ["contract", "clause", "liability", "tenant", "lease", "signature", "court", "notice"],
    ["recipe", "flour", "oven", "butter", "sugar", "dough", "bake", "yeast"],
]
_FILLER = "the a of and to in for with on by from this that is are was be as at it or an".split()


@dataclass
class DocSet:
    docs: list[Doc]
    queries: list[tuple[int, str, list[float] | None]]  # (query_id, text, vector)
    qrels: dict[int, dict[int, int]]  # query_id -> doc_id -> grade
    dims: Optional[int]


def doc_set(n: int, n_queries: int = 50, dims: Optional[int] = 32, seed: int = 11) -> DocSet:
    """Topic documents. A query takes 2-3 words of one topic; documents of that
    topic that contain at least two of them are relevant (grade 2 if they
    contain all, else 1). Vectors (when dims is set) are noisy topic centroids,
    so vector and text legs agree only partly, which is what hybrid search is for."""
    rng = random.Random(seed)
    nrng = np.random.default_rng(seed)
    centres = None
    if dims:
        centres = nrng.normal(size=(len(_TOPIC_WORDS), dims)).astype(np.float32)
        centres /= np.linalg.norm(centres, axis=1, keepdims=True)
    docs: list[Doc] = []
    topic_of: list[int] = []
    words_of: list[set[str]] = []
    for i in range(n):
        t = rng.randrange(len(_TOPIC_WORDS))
        words = rng.sample(_TOPIC_WORDS[t], 4) + rng.sample(_TOPIC_WORDS[rng.randrange(len(_TOPIC_WORDS))], 1)
        body_words = words + rng.choices(_FILLER, k=12)
        rng.shuffle(body_words)
        vec = None
        if centres is not None:
            v = centres[t] + 0.9 * nrng.normal(size=dims).astype(np.float32) / np.sqrt(dims) * 3
            vec = (v / np.linalg.norm(v)).tolist()
        docs.append(
            Doc(
                doc_id=i,
                title=f"{words[0]} {words[1]} note {i}",
                body=" ".join(body_words),
                vector=vec,
                payload={"topic": t, "year": 2000 + rng.randrange(26)},
            )
        )
        topic_of.append(t)
        words_of.append(set(body_words) | set(docs[-1].title.split()))
    queries = []
    qrels: dict[int, dict[int, int]] = {}
    for qid in range(n_queries):
        t = rng.randrange(len(_TOPIC_WORDS))
        qwords = rng.sample(_TOPIC_WORDS[t], rng.choice([2, 3]))
        qvec = None
        if centres is not None:
            v = centres[t] + 0.9 * nrng.normal(size=dims).astype(np.float32) / np.sqrt(dims) * 3
            qvec = (v / np.linalg.norm(v)).tolist()
        rel = {}
        for d in range(n):
            hits = sum(w in words_of[d] for w in qwords)
            if topic_of[d] == t and hits >= 2:
                rel[d] = 2 if hits == len(qwords) else 1
        queries.append((qid, " ".join(qwords), qvec))
        qrels[qid] = rel
    return DocSet(docs=docs, queries=queries, qrels=qrels, dims=dims)


# --- Nested JSON and flat rows (areas 5-6) -----------------------------------

def nested_customers(n: int, seed: int = 3, drift: bool = False) -> list[dict[str, Any]]:
    """customer -> orders[] -> items[]. With drift=True, field types and names
    change over the stream the way real feeds do (article 46's drift set):
    a numeric id becomes a string, a field is renamed, new optional fields
    appear late."""
    rng = random.Random(seed)
    out = []
    for i in range(n):
        phase = (i * 4) // max(n, 1) if drift else 0
        c: dict[str, Any] = {
            "customer_id": str(i) if (drift and phase >= 2) else i,
            "name": f"customer {i}",
            "tier": rng.choice(["free", "pro", "team", "enterprise"]),
            "signup_year": 2015 + rng.randrange(11),
        }
        if drift and phase >= 1:
            c["email_address" if phase >= 3 else "email"] = f"c{i}@example.com"
        if drift and phase >= 3:
            c["churn_risk"] = round(rng.random(), 3)
        orders = []
        for o in range(rng.randrange(1, 4)):
            items = [
                {"sku": f"sku-{rng.randrange(500)}", "qty": rng.randrange(1, 5), "price": round(rng.uniform(2, 300), 2)}
                for _ in range(rng.randrange(1, 4))
            ]
            orders.append({"order_id": i * 10 + o, "status": rng.choice(["paid", "pending", "refunded"]), "items": items})
        c["orders"] = orders
        out.append(c)
    return out


TRIP_COLUMNS = {
    "trip_id": "int",
    "vendor": "str",
    "pickup_zone": "int",
    "dropoff_zone": "int",
    "passengers": "int",
    "distance_km": "float",
    "fare": "float",
    "tip": "float",
    "payment": "str",
    "pickup_hour": "int",
}


def trips(n: int, seed: int = 5) -> list[dict[str, Any]]:
    """Taxi-trip-shaped rows (stand-in for NYC TLC in smoke runs)."""
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        dist = round(rng.lognormvariate(1.0, 0.7), 2)
        fare = round(3 + dist * 1.9 + rng.random() * 4, 2)
        rows.append(
            {
                "trip_id": i,
                "vendor": rng.choice(["CMT", "VTS", "DDS"]),
                "pickup_zone": rng.randrange(1, 264),
                "dropoff_zone": rng.randrange(1, 264),
                "passengers": rng.choice([1, 1, 1, 2, 2, 3, 4, 5]),
                "distance_km": dist,
                "fare": fare,
                "tip": round(fare * rng.choice([0, 0, 0.1, 0.15, 0.2]), 2),
                "payment": rng.choice(["card", "card", "cash", "dispute"]),
                "pickup_hour": rng.randrange(24),
            }
        )
    return rows


def write_csv(rows: list[dict[str, Any]], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


# --- Graph (area 8) -----------------------------------------------------------

def social_graph(n: int, k: int = 6, p: float = 0.1, seed: int = 13) -> tuple[list[dict[str, Any]], list[tuple[int, int]]]:
    """Watts-Strogatz small world: a ring lattice (each node linked to k
    neighbours) with each edge rewired with probability p. Undirected, no
    self loops, no duplicates. Nodes carry a city and an age for filtered
    traversals."""
    rng = random.Random(seed)
    edges: set[tuple[int, int]] = set()
    for i in range(n):
        for j in range(1, k // 2 + 1):
            a, b = i, (i + j) % n
            if rng.random() < p:
                b = rng.randrange(n)
                while b == a or (min(a, b), max(a, b)) in edges:
                    b = rng.randrange(n)
            edges.add((min(a, b), max(a, b)))
    nodes = [{"node_id": i, "city": rng.choice(["Berlin", "Lisbon", "Oslo", "Riga", "Turin"]), "age": 18 + rng.randrange(60)} for i in range(n)]
    return nodes, sorted(edges)
