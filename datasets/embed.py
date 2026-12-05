"""Embed BEIR corpora and queries with one pinned model for the hybrid area.

Usage: .venv/bin/python datasets/embed.py [beir-scidocs ...]   (default: beir-scidocs)

Writes next to each corpus (datasets/cache/<name>/ or $RBENCH_DATA/<name>/):
  bge-small-en-v1.5.corpus.npy    one row per corpus.jsonl line, in file order
  bge-small-en-v1.5.queries.npy   one row per queries.jsonl line
  bge-small-en-v1.5.queries.json  the query ids, in row order
  bge-small-en-v1.5.model.json    model name, fastembed version, file digests

Every system gets the same vectors, so hybrid results compare fusion and
search, not embedding models. Vectors are L2-normalised (cosine). When
manifest.toml pins a corpus's embeddings ([<name>.embeddings]), files that
differ from the pinned digests are refused, existing or newly built: a run on
several hosts copies the pinned files instead of embedding on each.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import tomllib
from importlib import metadata

import numpy as np

MODEL = "BAAI/bge-small-en-v1.5"
PREFIX = "bge-small-en-v1.5"
HERE = os.path.dirname(os.path.abspath(__file__))


def main(names: list[str]) -> None:
    root = os.environ.get("RBENCH_DATA", os.path.join(HERE, "cache"))
    model = None  # loaded (and downloaded) only when something is to be embedded
    for name in names or ["beir-scidocs"]:
        d = os.path.join(root, name)
        if os.path.exists(os.path.join(d, f"{PREFIX}.model.json")):
            check(name, d)
            print(f"{name}: already embedded")
            continue
        corpus = [json.loads(l) for l in open(os.path.join(d, "corpus.jsonl"), encoding="utf-8")]
        queries = [json.loads(l) for l in open(os.path.join(d, "queries.jsonl"), encoding="utf-8")]
        print(f"{name}: {len(corpus)} documents, {len(queries)} queries")
        if model is None:
            from fastembed import TextEmbedding  # only to embed; checking pinned files needs none

            model = TextEmbedding(MODEL, threads=int(os.environ.get("EMBED_THREADS", "4")))
        docs = [f"{c.get('title', '')}\n{c.get('text', '')}".strip() for c in corpus]
        emb = np.asarray(list(model.passage_embed(docs, batch_size=64)), dtype=np.float32)
        qemb = np.asarray(list(model.query_embed([q["text"] for q in queries])), dtype=np.float32)
        files = {f"{PREFIX}.corpus.npy": emb, f"{PREFIX}.queries.npy": qemb}
        for fname, arr in files.items():
            np.save(os.path.join(d, fname), arr)
        with open(os.path.join(d, f"{PREFIX}.queries.json"), "w", encoding="utf-8") as fh:
            json.dump([q["_id"] for q in queries], fh)
        info = {
            "model": MODEL,
            "fastembed": metadata.version("fastembed"),
            "dims": int(emb.shape[1]),
            "sha256": {f: _sha(os.path.join(d, f)) for f in files},
        }
        with open(os.path.join(d, f"{PREFIX}.model.json"), "w", encoding="utf-8") as fh:
            json.dump(info, fh, indent=2)
        print(f"{name}: {emb.shape} corpus, {qemb.shape} queries")
        check(name, d)


def check(name: str, d: str) -> None:
    """Exit if the embedding files differ from the digests manifest.toml pins."""
    with open(os.path.join(HERE, "manifest.toml"), "rb") as fh:
        pin = tomllib.load(fh).get(name, {}).get("embeddings", {}).get("sha256", {})
    bad = [f for f, want in pin.items() if not os.path.exists(os.path.join(d, f)) or _sha(os.path.join(d, f)) != want]
    if bad:
        sys.exit(f"{name}: {', '.join(bad)} missing or not the pinned embeddings (manifest.toml [{name}.embeddings]); "
                 "copy the pinned files rather than embedding on this host")


def _sha(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


if __name__ == "__main__":
    main(sys.argv[1:])
