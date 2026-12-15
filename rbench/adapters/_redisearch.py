"""Shared route for the Redis Query Engine (Redis Open Source 8) and
valkey-search: FT.* commands over the Redis protocol with redis-py.

Records are HASH keys ``<collection>:<id>``; one FT index per collection
(``FT.CREATE ... ON HASH PREFIX 1 <collection>:``) holds the vector field and
the payload fields as NUMERIC or TAG. A field that is not in the index cannot be
filtered on, so the "no payload index" filtering series is not supported.
Nested JSON goes in as one JSON document per record (JSON.SET), which both
images ship. Every route is described in systems/<name>/TUNING.md.
"""

from __future__ import annotations

import csv
import re
import time
from typing import Any, Optional, Sequence

import numpy as np

from .base import (
    Adapter,
    AggQuery,
    Doc,
    FieldDef,
    Filter,
    NotSupported,
    SchemaDef,
    SchemaDescription,
    SchemaFacts,
    Support,
    TextCollectionSpec,
    VectorCollectionSpec,
    VectorItem,
    VectorSeries,
    batched,
    filter_fields,
    settle_s,
)

METRICS = {"cosine": "COSINE", "dot": "IP", "l2": "L2"}
# JSON.TYPE names -> the suite's canonical type names
TYPE_MAP = {"integer": "number", "number": "number", "string": "string", "boolean": "boolean", "object": "object", "array": "array", "null": "null"}
SCHEMA_SAMPLE = 1000  # documents per label, as MongoDB Compass samples (the same count the MongoDB adapter uses)
SCAN_COUNT = 1000  # SCAN COUNT hint per page in an emulated change (schema area); one pipeline per page
_TAG_SPECIAL = re.compile(r"([^A-Za-z0-9_])")
_WORD = re.compile(r"[A-Za-z0-9]+")


_DTYPES = {"FLOAT32": np.float32, "FLOAT16": np.float16}


def blob(v: Sequence[float], vtype: str = "FLOAT32") -> bytes:
    """A vector as the raw little-endian bytes of the VECTOR field's TYPE."""
    return np.asarray(v, dtype=_DTYPES[vtype]).tobytes()


def tag(value: Any) -> str:
    s = ("true" if value else "false") if isinstance(value, bool) else str(value)
    return _TAG_SPECIAL.sub(r"\\\1", s)


def _num(x: float) -> str:
    return repr(float(x)) if isinstance(x, float) else str(int(x))


def _runs(values: Sequence[int]) -> list[tuple[int, int]]:
    """Sorted ints as inclusive [lo, hi] runs: an IN over a numeric field becomes
    one range per run of consecutive values instead of one clause per value."""
    out: list[tuple[int, int]] = []
    for v in sorted(set(int(x) for x in values)):
        if out and v == out[-1][1] + 1:
            out[-1] = (out[-1][0], v)
        else:
            out.append((v, v))
    return out


def query_filter(f: Optional[Filter], types: dict[str, str]) -> str:
    """Portable filter -> query-language predicate (DIALECT 2). ``types`` maps a
    field to its suite type: str and bool are TAG fields, int and float NUMERIC."""
    if f is None:
        return "*"
    op = f[0]
    if op == "and":
        return "(" + " ".join(query_filter(sub, types) for sub in f[1:]) + ")"
    field = f[1]
    numeric = types.get(field) in ("int", "float")
    if op == "eq":
        return f"@{field}:[{_num(f[2])} {_num(f[2])}]" if numeric else f"@{field}:{{{tag(f[2])}}}"
    if op == "in":
        if numeric:
            parts = [f"@{field}:[{lo} {hi}]" for lo, hi in _runs(f[2])]
            return parts[0] if len(parts) == 1 else "(" + " | ".join(parts) + ")"
        return f"@{field}:{{" + " | ".join(tag(v) for v in f[2]) + "}"
    if op == "range":
        lo = "-inf" if f[2] is None else _num(f[2])
        hi = "+inf" if f[3] is None else "(" + _num(f[3])  # the suite's ranges are lo <= x < hi
        return f"@{field}:[{lo} {hi}]"
    raise ValueError(op)


def text_query(q: str, stopwords: frozenset[str] = frozenset()) -> str:
    """A natural-language query as a disjunction of its words. The query
    language intersects terms by default; BM25 ranking over any matching term
    is what the text area measures (the other systems' match queries are OR).
    Words in `stopwords` are left out (valkey-search rejects a stop word in an OR)."""
    words = [w for w in _WORD.findall(q) if w.lower() not in stopwords]
    return "(" + " | ".join(words) + ")" if words else "*"


def _id(key: Any) -> int:
    k = key.decode() if isinstance(key, bytes) else str(key)
    return int(k.rsplit(":", 1)[1])


def _s(x: Any) -> str:
    return x.decode() if isinstance(x, bytes) else str(x)


def _suite_type(v: Any) -> Optional[str]:
    """A JSON value -> the suite's int|float|str|bool (None otherwise)."""
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "str"
    return None


class RediSearchAdapter(Adapter):
    durability = "B"  # appendonly yes, appendfsync everysec: up to 1 s of acknowledged writes can be lost
    filter_strategy = "pre-filter inside the KNN query (hybrid query: the filter's result set restricts the vector search)"
    schema_method = f"no catalog for JSON documents: SCAN of {SCHEMA_SAMPLE} keys per key prefix, JSON.OBJKEYS and JSON.TYPE per field"
    json_modelling = "one JSON document per customer (JSON.SET), orders and items embedded as arrays"
    csv_route = "client-side CSV parse, one HSET per row, pipelined in batches of 1,000 (no server-side CSV loader)"
    add_field_note = "schemaless keys: a new field is written directly; an FT index only sees fields declared in FT.CREATE"
    noop_route = "PING (redis-py)"
    schema_sample = SCHEMA_SAMPLE  # documents read per key prefix by describe_schema / describe_clean
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "hybrid": Support.BUILTIN,
        "schema.describe": Support.EMULATED,  # sampled SCAN + JSON.TYPE, no catalog
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # Schema-first series: no rule is enforced (schemaless keys); the clean
        # description is FT.INFO plus a sampled SCAN.
        "schema.enforce.type": Support.NOT_SUPPORTED,
        "schema.enforce.required": Support.NOT_SUPPORTED,
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.EMULATED,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,  # FT.AGGREGATE over an index declared on the table
        "agg.count_distinct": Support.BUILTIN,  # REDUCE COUNT_DISTINCT (exact)
    }
    text_scoring = "BM25STD (k1 1.2, b 0.75)"
    text_analyzers = ("default",)  # the default analyzer already stems English (Snowball); there is no separate english one

    DEFAULT_PORT = 6379
    HYBRID_LOAD_BEFORE_LIMIT = True  # Redis: ... COMBINE ... LIMIT ... LOAD ... PARAMS
    KNN_SORTBY = True  # SORTBY on the KNN distance alias (valkey-search: no; KNN replies come in distance order)
    AGG_LOAD = False  # FT.AGGREGATE needs every field it uses LOADed (valkey-search)
    AGG_GROUPBY_0 = True  # GROUPBY 0 for one group over everything (valkey-search: needs a property)
    TEXT_STOPWORDS: frozenset[str] = frozenset()  # Redis drops stop words from a query itself

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.r = None
        self._types: dict[str, dict[str, str]] = {}  # index -> field -> suite type
        self._indexed: dict[str, tuple[str, ...]] = {}
        self._vtype: dict[str, str] = {}  # index -> VECTOR field TYPE (FLOAT32, FLOAT16)
        self._vindex: dict[str, str] = {}  # index -> vector index kind (flat, hnsw, svs)
        self._keys: dict[str, str] = {}  # entity -> key field (schema-first series)
        self._field_types: dict[tuple[str, str], str] = {}  # (entity, field) -> suite type

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        import redis

        self.r = redis.Redis(
            host=self.endpoint.get("host", "127.0.0.1"),
            port=int(self.endpoint.get("port", self.DEFAULT_PORT)),
            password=self.endpoint.get("password"),
            socket_timeout=settle_s(),
            # The replies are parsed as RESP2 (the FT.* reply formats in the
            # command docs); redis-py 8 defaults to RESP3.
            protocol=2,
        )
        self.r.ping()

    def close(self) -> None:
        if self.r is not None:
            self.r.close()

    def noop(self) -> None:
        self.r.ping()

    def _cmd(self, *args: Any) -> Any:
        return self.r.execute_command(*args)

    def server_version(self) -> str:
        info = self.r.info("server")
        core = info.get("valkey_version") or info.get("redis_version")
        try:
            mods = ", ".join(f"{_s(m.get(b'name', m.get('name')))} {m.get(b'ver', m.get('ver'))}" for m in self.r.module_list())
        except Exception:  # noqa: BLE001 - MODULE LIST may be refused or empty
            mods = ""
        return f"{core}" + (f" ({mods})" if mods else "")

    def reset(self) -> None:
        for idx in self._cmd("FT._LIST") or []:
            self._cmd("FT.DROPINDEX", _s(idx))
        self.r.flushdb()
        self._types.clear()
        self._indexed.clear()
        self._keys.clear()
        self._field_types.clear()

    # indexes ------------------------------------------------------------------
    def _create_index(self, index: str, schema: list[Any]) -> None:
        self._cmd("FT.CREATE", index, "ON", "HASH", "PREFIX", 1, f"{index}:", "SCHEMA", *schema)

    def _wait_indexed(self, index: str, timeout: float | None = None) -> None:
        """Until FT.INFO reports the background scan finished."""
        timeout = timeout or settle_s()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            info = self._info(index)
            # Redis reports `indexing` / `percent_indexed`; valkey-search reports
            # `backfill_in_progress` and `state` instead.
            done = (str(info.get("indexing", "0")) in ("0", "False", "false") and float(info.get("percent_indexed", 1) or 1) >= 1.0
                    and str(info.get("backfill_in_progress", "0")) in ("0", "False", "false") and str(info.get("state", "ready")) == "ready")
            if done:
                return
            time.sleep(0.2)
        raise TimeoutError(f"{index} still indexing after {timeout}s")

    def _info(self, index: str) -> dict[str, Any]:
        raw = self._cmd("FT.INFO", index)
        if isinstance(raw, dict):
            return {_s(k): (_s(v) if isinstance(v, bytes) else v) for k, v in raw.items()}
        return {_s(raw[i]): (_s(raw[i + 1]) if isinstance(raw[i + 1], bytes) else raw[i + 1]) for i in range(0, len(raw) - 1, 2)}

    @staticmethod
    def _field_schema(name: str, kind: str, sortable: bool = False) -> list[Any]:
        if kind in ("int", "float"):
            out: list[Any] = [name, "NUMERIC"]
        else:
            out = [name, "TAG", "CASESENSITIVE"]  # keep values as written (group keys come back unchanged)
        return out + (["SORTABLE"] if sortable else [])

    def _vector_field(self, spec: VectorCollectionSpec | TextCollectionSpec, index: str, build: dict[str, Any]) -> list[Any]:
        attrs: list[Any] = ["TYPE", build.get("TYPE", "FLOAT32"), "DIM", int(spec.dims), "DISTANCE_METRIC", METRICS[spec.metric]]
        if index == "svs":
            attrs += ["COMPRESSION", build["COMPRESSION"]]
            return ["embedding", "VECTOR", "SVS-VAMANA", len(attrs)] + attrs
        if index == "hnsw":
            for k in ("M", "EF_CONSTRUCTION"):
                if k in build:
                    attrs += [k, int(build[k])]
            return ["embedding", "VECTOR", "HNSW", len(attrs)] + attrs
        if index == "flat":
            return ["embedding", "VECTOR", "FLAT", len(attrs)] + attrs
        raise NotSupported(f"{index} index")

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # FLAT is the engine's brute-force index (exact). HNSW at the documented
        # defaults (M 16, EF_CONSTRUCTION 200); the search breadth is EF_RUNTIME
        # (default 10), swept per query.
        # TYPE FLOAT16 halves the stored vectors and is placed with the
        # quantized series (METHOD.md §4, vector quantization table).
        return [
            VectorSeries("exact (FLAT index)", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw (defaults M=16 EF_CONSTRUCTION=200)", "hnsw", {"M": 16, "EF_CONSTRUCTION": 200}, [{"EF_RUNTIME": ef} for ef in ef_sweep]),
            VectorSeries("hnsw FLOAT16 (defaults M=16 EF_CONSTRUCTION=200)", "hnsw", {"M": 16, "EF_CONSTRUCTION": 200, "TYPE": "FLOAT16"},
                         [{"EF_RUNTIME": ef} for ef in ef_sweep], quantization="f16"),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        # The index is declared before the load, so HSETs are indexed as they
        # arrive; finish_vector_load waits until FT.INFO reports it complete.
        types = {f: spec.payload_fields[f] for f in spec.indexed_payload_fields}
        self._check_vector_type(spec.index, spec.index_params)
        schema = self._vector_field(spec, "flat" if spec.index in ("flat", "none") else spec.index, spec.index_params)
        self._vtype[spec.name] = spec.index_params.get("TYPE", "FLOAT32")
        self._vindex[spec.name] = "flat" if spec.index in ("flat", "none") else spec.index
        for f, kind in types.items():
            schema += self._field_schema(f, kind)
        self._create_index(spec.name, schema)
        self._types[spec.name] = dict(spec.payload_fields)
        self._indexed[spec.name] = tuple(spec.indexed_payload_fields)

    @staticmethod
    def _hash_value(v: Any) -> Any:
        if isinstance(v, bool):
            return "true" if v else "false"
        return v

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        p = self.r.pipeline(transaction=False)
        for it in items:
            p.hset(f"{spec.name}:{it.doc_id}", mapping={**{k: self._hash_value(v) for k, v in it.payload.items()}, "embedding": blob(it.vector, self._vtype.get(spec.name, "FLOAT32"))})
        p.execute()

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        self._wait_indexed(spec.name)

    def _check_filterable(self, index: str, f: Optional[Filter]) -> None:
        missing = [x for x in filter_fields(f) if x not in self._indexed.get(index, ())]
        if missing:
            raise NotSupported(f"filter on fields outside the FT index ({', '.join(sorted(set(missing)))})")

    def _check_vector_type(self, index: str, build: dict[str, Any]) -> None:
        """Hook for engines that lack an index type or vector TYPE (Valkey)."""

    def _knn(self, index: str, query: Sequence[float], k: int, *, filter: Optional[Filter] = None, runtime: Optional[dict[str, int]] = None) -> list[tuple[int, float]]:
        self._check_filterable(index, filter)
        pre = query_filter(filter, self._types.get(index, {}))
        knn = f"KNN {int(k)} @embedding $vec" + "".join(f" {name} {v if isinstance(v, str) else int(v)}" for name, v in (runtime or {}).items()) + " AS dist"
        q = f"{pre}=>[{knn}]"
        sortby = ["SORTBY", "dist"] if self.KNN_SORTBY else []
        res = self._cmd("FT.SEARCH", index, q, "PARAMS", 2, "vec", blob(query, self._vtype.get(index, "FLOAT32")), *sortby, "LIMIT", 0, int(k), "RETURN", 1, "dist", "DIALECT", 2)
        return self._parse_search(res, "dist")

    @staticmethod
    def _parse_search(res: Any, score_field: Optional[str] = None) -> list[tuple[int, float]]:
        """RESP2 FT.SEARCH reply: total, then key [, field list] per hit."""
        out: list[tuple[int, float]] = []
        i = 1
        while i < len(res):
            key = res[i]
            score = 0.0
            if i + 1 < len(res) and isinstance(res[i + 1], list):
                fields = res[i + 1]
                for j in range(0, len(fields) - 1, 2):
                    if score_field and _s(fields[j]) == score_field:
                        score = float(_s(fields[j + 1]))
                i += 2
            else:
                i += 1
            out.append((_id(key), score))
        return out

    def _query(self, f: Optional[Filter], types: dict[str, str]) -> str:
        """A non-vector query: the filter, or every key of the index."""
        return query_filter(f, types) if f is not None else self._match_all(types)

    def _match_all(self, types: dict[str, str]) -> str:
        return "*"

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact and self._vindex.get(spec.name, "flat") != "flat":
            runtime = self._exact_on_graph(filter)
        else:
            runtime = {} if exact else {n: v for n, v in (params or {}).items() if n in ("EF_RUNTIME", "SEARCH_WINDOW_SIZE")}
        return [d for d, _ in self._knn(spec.name, query, k, filter=filter, runtime=runtime)]

    def _exact_on_graph(self, filter: Optional[Filter]) -> dict[str, Any]:
        """Exact search on a collection whose vector index is a graph. Redis: a
        filtered KNN with HYBRID_POLICY ADHOC_BF computes the distance to every
        key the filter selects (vector search docs, "Runtime query parameters");
        an unfiltered KNN on a graph has no exact mode."""
        if filter is None:
            raise NotSupported("exact search on an HNSW or SVS index (exact is a FLAT index)")
        return {"HYBRID_POLICY": "ADHOC_BF"}

    def filter_query(self, spec, filter, limit) -> list[int]:
        self._check_filterable(spec.name, filter)
        res = self._cmd("FT.SEARCH", spec.name, self._query(filter, self._types[spec.name]), "NOCONTENT", "LIMIT", 0, int(limit), "DIALECT", 2)
        return [_id(k) for k in res[1:]]

    # text & hybrid ------------------------------------------------------------
    def _text_supported(self) -> None:
        """Hook: valkey-search before 1.3 has no relevance scoring."""

    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        self._text_supported()
        if spec.analyzer not in self.text_analyzers:
            raise NotSupported(f"{spec.analyzer} analyzer")
        schema: list[Any] = ["title", "TEXT", "body", "TEXT"]
        if spec.dims:
            # Documents with vectors (hybrid): a FLAT field, the engine's exact
            # index, for the vector leg over a few thousand documents.
            schema += self._vector_field(spec, "flat", {})
        self._create_index(spec.name, schema)

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        p = self.r.pipeline(transaction=False)
        for d in docs:
            m: dict[str, Any] = {"title": d.title, "body": d.body}
            if spec.dims and d.vector is not None:
                m["embedding"] = blob(d.vector)
            p.hset(f"{spec.name}:{d.doc_id}", mapping=m)
        p.execute()

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._wait_indexed(spec.name)

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        res = self._cmd("FT.SEARCH", spec.name, text_query(query, self.TEXT_STOPWORDS), "SCORER", "BM25STD", "WITHSCORES", "NOCONTENT", "LIMIT", 0, int(k), "DIALECT", 2)
        # WITHSCORES + NOCONTENT: total, then key, score per hit
        return [(_id(res[i]), float(_s(res[i + 1]))) for i in range(1, len(res) - 1, 2)]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        # distance -> similarity, so larger is better as fusion expects
        return [(d, -dist) for d, dist in self._knn(spec.name, vector, k)]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self._knn(spec.name, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        # FT.HYBRID fuses a text query (BM25STD) and a KNN leg on the server.
        # Its LINEAR combination is not DBSF, so DBSF is fused in the harness.
        if fusion != "rrf":
            raise NotSupported(f"built-in {fusion}")
        prefetch = 4 * k  # each leg ranks 4x the page, as the harness's client-side fusion does
        args: list[Any] = [
            "FT.HYBRID", spec.name,
            "SEARCH", text_query(query, self.TEXT_STOPWORDS),
            "VSIM", "@embedding", "$vec", "KNN", 2, "K", prefetch,
            "COMBINE", "RRF", 4, "CONSTANT", int(rrf_k), "WINDOW", prefetch,
        ]  # fmt: skip
        limit = ["LIMIT", 0, int(k)]
        load = ["LOAD", 1, "@__key"]
        params = ["PARAMS", 2, "vec", blob(vector)]
        args += (limit + load + params) if self.HYBRID_LOAD_BEFORE_LIMIT else (load + params + limit)
        res = self._cmd(*args)
        return self._parse_hybrid(res)

    @staticmethod
    def _parse_hybrid(res: Any) -> list[int]:
        # RESP2 FT.HYBRID reply: a flat map, total_results N results [rows]
        # warnings [...] execution_time T; a map in RESP3.
        if isinstance(res, list) and res and not isinstance(res[0], int):
            res = {_s(res[j]): res[j + 1] for j in range(0, len(res) - 1, 2)}
        rows = res.get(b"results") or res.get("results") if isinstance(res, dict) else res[1:]
        out = []
        for row in rows:
            if isinstance(row, dict):
                kv = {_s(a): b for a, b in row.items()}
            else:
                kv = {_s(row[j]): row[j + 1] for j in range(0, len(row) - 1, 2)}
            out.append(_id(kv["__key"]))
        return out

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        import json

        by_label: dict[str, list[bytes]] = {}
        cursor, trips = 0, 0
        while True:
            cursor, keys = self.r.scan(cursor=cursor, count=10_000, _type="ReJSON-RL")
            trips += 1
            for key in keys:
                label = _s(key).rsplit(":", 1)[0]
                if len(by_label.setdefault(label, [])) < SCHEMA_SAMPLE:
                    by_label[label].append(key)
            if cursor == 0:
                break
        labels: dict[str, dict[str, set[str]]] = {}
        raw: list[str] = []
        for label, keys in sorted(by_label.items()):
            fields: dict[str, set[str]] = {}
            p = self.r.pipeline(transaction=False)
            for key in keys:
                p.execute_command("JSON.OBJKEYS", key, "$")
            objkeys = p.execute()
            trips += 1
            p = self.r.pipeline(transaction=False)
            asked: list[str] = []
            for key, ks in zip(keys, objkeys):
                for f in (ks[0] if ks and isinstance(ks[0], list) else ks or []):
                    name = _s(f)
                    asked.append(name)
                    p.execute_command("JSON.TYPE", key, f"$['{name}']")
            types = p.execute()
            trips += 1
            for name, t in zip(asked, types):
                tname = _s(t[0] if isinstance(t, list) else t)
                fields.setdefault(name, set()).add(TYPE_MAP.get(tname, tname))
            labels[label] = fields
            raw.append(json.dumps({"label": label, "fields": {f: sorted(ts) for f, ts in sorted(fields.items())}}))
        text = "\n".join(raw)
        return SchemaDescription(labels=labels, raw_bytes=len(text.encode()), round_trips=trips, raw_sample=text)

    # schema-first series (schema area, series 2-6) ------------------------------
    # Records are JSON documents `<entity>:<key>` (JSON.SET), which keep value
    # types; hash fields are untyped strings. Nothing validates a write: keys
    # and JSON documents are schemaless, and an FT index counts a value it
    # cannot index (hash_indexing_failures in FT.INFO) instead of refusing the
    # write, so no rule is enforced. Declared secondary indexes are FT indexes
    # ON JSON over the entity's key prefix. Changes are a harness-driven SCAN
    # over the prefix with pipelined JSON.SET / JSON.DEL per document (there
    # is no server-side update over many keys); FT.CREATE indexes existing
    # keys in the background (FT.CREATE: existing keys are backfilled unless
    # SKIPINITIALSCAN) and FT.INFO reports the progress.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        for rule in enforce:
            raise NotSupported(
                f"enforcing {rule}: keys and JSON documents are schemaless; an FT index counts values it cannot index "
                "(hash_indexing_failures, FT.INFO) and never refuses the write"
            )
        for e in schema.entities:
            self._keys[e.name] = e.key
            for f in e.fields:
                self._field_types[(e.name, f.name)] = f.type
            if e.indexes:
                attrs: list[Any] = []
                for f in e.indexes:
                    attrs += [f"$.{f}", "AS", *self._field_schema(f, self._field_types[(e.name, f)])]
                self._cmd("FT.CREATE", e.name, "ON", "JSON", "PREFIX", 1, f"{e.name}:", "SCHEMA", *attrs)

    def _doc_key(self, entity: str, row: dict) -> str:
        return f"{entity}:{row[self._keys.get(entity, 'id')]}"

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        import json

        self._cmd("JSON.SET", self._doc_key(entity, row), "$", json.dumps(row))

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        import json

        for chunk in batched(rows, batch_size):
            p = self.r.pipeline(transaction=False)
            for row in chunk:
                p.execute_command("JSON.SET", self._doc_key(entity, row), "$", json.dumps(row))
            p.execute()
        return len(rows)

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        import json

        raw = self._cmd("JSON.GET", f"{entity}:{key}", "$")
        if raw is None:
            return None
        docs = json.loads(_s(raw))
        return dict(docs[0]) if docs else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self.r.delete(*[f"{entity}:{k}" for k in chunk])

    @staticmethod
    def _pairs(x: Any) -> dict[str, Any]:
        """A RESP2 key/value list (or a RESP3 map) as a dict with str keys."""
        if isinstance(x, dict):
            return {_s(k): v for k, v in x.items()}
        return {_s(x[i]): x[i + 1] for i in range(0, len(x) - 1, 2)}

    def describe_clean(self) -> SchemaFacts:
        """FT._LIST and FT.INFO per index (key prefix and attributes: the
        secondary indexes), then a SCAN of the JSON keys and JSON.GET of up to
        SCHEMA_SAMPLE documents per key prefix, from which fields and their
        types are read. No key, required, unique or relation is reported:
        there is no such declaration to read."""
        import json

        facts: set[tuple] = set()
        raw: list[str] = []
        trips = 1
        names = [_s(i) for i in self._cmd("FT._LIST") or []]
        raw.append(repr(names))
        for idx in names:
            info = self._pairs(self._cmd("FT.INFO", idx))
            trips += 1
            raw.append(repr(info))
            definition = self._pairs(info.get("index_definition") or [])
            prefixes = [_s(p) for p in definition.get("prefixes") or []]
            for pre in prefixes:
                ent = pre.rstrip(":")
                for a in info.get("attributes") or []:
                    attr = self._pairs(a)
                    if _s(attr.get("type", "")) != "VECTOR":
                        facts.add(("index", ent, _s(attr.get("attribute", attr.get("identifier", "")))))
        by_label: dict[str, list[bytes]] = {}
        cursor = 0
        while True:
            cursor, keys = self.r.scan(cursor=cursor, count=10_000, _type="ReJSON-RL")
            trips += 1
            for key in keys:
                label = _s(key).rsplit(":", 1)[0]
                if len(by_label.setdefault(label, [])) < SCHEMA_SAMPLE:
                    by_label[label].append(key)
            if int(cursor) == 0:
                break
        for label, keys in sorted(by_label.items()):
            facts.add(("entity", label))
            p = self.r.pipeline(transaction=False)
            for key in keys:
                p.execute_command("JSON.GET", key, "$")
            docs = p.execute()
            trips += 1
            for d in docs:
                text = _s(d)
                raw.append(text)
                for doc in json.loads(text):
                    for k, v in doc.items():
                        facts.add(("field", label, k))
                        t = _suite_type(v)
                        if t:
                            facts.add(("type", label, k, t))
        out = "\n".join(raw)
        return SchemaFacts(facts=facts, raw_bytes=len(out.encode()), round_trips=trips, raw_sample=out)

    def _rewrite(self, entity: str, paths: list[str], edit) -> None:
        """SCAN the entity's JSON keys (SCAN_COUNT per page), read `paths` of
        each document in one pipeline, then send `edit`'s commands in a second."""
        import json

        cursor = 0
        while True:
            cursor, keys = self.r.scan(cursor=cursor, match=f"{entity}:*", count=SCAN_COUNT, _type="ReJSON-RL")
            if keys:
                p = self.r.pipeline(transaction=False)
                for key in keys:
                    for path in paths:
                        p.execute_command("JSON.GET", key, f"$.{path}")
                got = p.execute()
                p = self.r.pipeline(transaction=False)
                for i, key in enumerate(keys):
                    vals = [json.loads(_s(got[i * len(paths) + j])) if got[i * len(paths) + j] is not None else [] for j in range(len(paths))]
                    for cmd in edit(key, [v[0] if v else None for v in vals]):
                        p.execute_command(*cmd)
                p.execute()
            if int(cursor) == 0:
                return

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        import json

        conv = {"str": str, "int": int, "float": float, "bool": bool}[new_type]
        self._rewrite(entity, [field], lambda key, v: [("JSON.SET", key, f"$.{field}", json.dumps(conv(v[0])))] if v[0] is not None else [])
        self._field_types[(entity, field)] = new_type
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        import json

        self._rewrite(entity, [old], lambda key, v: [("JSON.SET", key, f"$.{new}", json.dumps(v[0])), ("JSON.DEL", key, f"$.{old}")] if v[0] is not None else [])
        self._field_types[(entity, new)] = self._field_types.pop((entity, old), "str")
        # An FT index on the old path follows the field: dropped and created
        # again on the new path (FT.ALTER can only add attributes, and
        # valkey-search has no FT.ALTER), which indexes the keys in the background.
        for idx in [_s(i) for i in self._cmd("FT._LIST") or []]:
            info = self._pairs(self._cmd("FT.INFO", idx))
            prefixes = [_s(p) for p in self._pairs(info.get("index_definition") or []).get("prefixes") or []]
            attrs = [self._pairs(a) for a in info.get("attributes") or []]
            if prefixes == [f"{entity}:"] and any(_s(a.get("identifier", "")) == f"$.{old}" for a in attrs):
                schema: list[Any] = []
                for a in attrs:
                    name = _s(a.get("attribute"))
                    name = new if name == old else name
                    schema += [f"$.{name}", "AS", *self._field_schema(name, self._field_types.get((entity, name), "str"))]
                self._cmd("FT.DROPINDEX", idx)
                self._cmd("FT.CREATE", idx, "ON", "JSON", "PREFIX", 1, f"{entity}:", "SCHEMA", *schema)
        return Support.EMULATED

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # JSON.SET ... NX sets the path only where the document lacks it. The
        # field is not indexed, so no FT.ALTER ... SCHEMA ADD is needed.
        import json

        cursor, val = 0, json.dumps(field.default)
        while True:
            cursor, keys = self.r.scan(cursor=cursor, match=f"{entity}:*", count=SCAN_COUNT, _type="ReJSON-RL")
            if keys:
                p = self.r.pipeline(transaction=False)
                for key in keys:
                    p.execute_command("JSON.SET", key, f"$.{field.name}", val, "NX")
                p.execute()
            if int(cursor) == 0:
                break
        self._field_types[(entity, field.name)] = field.type
        return Support.EMULATED

    def create_index(self, entity: str, field: str) -> None:
        self._cmd("FT.CREATE", f"{entity}_{field}", "ON", "JSON", "PREFIX", 1, f"{entity}:", "SCHEMA",
                  f"$.{field}", "AS", *self._field_schema(field, self._field_types.get((entity, field), "str")))

    def index_usable(self, entity: str, field: str) -> bool:
        return self._backfill_done(self._info(f"{entity}_{field}"))

    @staticmethod
    def _backfill_done(info: dict[str, Any]) -> bool:
        """The FT.INFO progress fields: Redis reports `indexing` and
        `percent_indexed`; valkey-search reports `backfill_in_progress`,
        `backfill_complete_percent` and `state` (`ready` when no backfill runs)."""
        if "backfill_in_progress" in info:
            return str(info["backfill_in_progress"]) == "0" and str(info.get("state", "ready")) == "ready"
        return str(info.get("indexing", "1")) in ("0", "False", "false") and float(info.get("percent_indexed", 0) or 0) >= 1.0

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        import json

        for chunk in batched(docs, batch_size):
            # Keys come from a per-label counter (INCRBY), so later loads and
            # parallel writers never overwrite a document.
            end = int(self.r.incrby(f"__rbench_seq:{label}", len(chunk)))
            p = self.r.pipeline(transaction=False)
            for i, d in enumerate(chunk):
                p.execute_command("JSON.SET", f"{label}:{end - len(chunk) + i}", "$", json.dumps(d))
            p.execute()
        return len(docs)

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        # Schema-first: an index over the table's key prefix, every column as a
        # SORTABLE NUMERIC or TAG field, which FT.AGGREGATE groups and reduces on.
        schema: list[Any] = []
        for c, kind in columns.items():
            schema += self._field_schema(c, kind, sortable=True)
        self._create_index(table, schema)
        self._types[table] = dict(columns)
        self._indexed[table] = tuple(columns)

    def _row_key(self, table: str, row: dict, fallback: int) -> str:
        return f"{table}:{row.get('trip_id', fallback)}"

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        if len(rows) == 1:
            self.r.hset(self._row_key(table, rows[0], 0), mapping={k: self._hash_value(v) for k, v in rows[0].items()})
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            p = self.r.pipeline(transaction=False)
            for i, row in enumerate(chunk):
                p.hset(self._row_key(table, row, n + i), mapping={k: self._hash_value(v) for k, v in row.items()})
            p.execute()
            n += len(chunk)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        n = 0
        with open(path, newline="", encoding="utf-8") as fh:
            for chunk in batched(csv.DictReader(fh), 1000):
                p = self.r.pipeline(transaction=False)
                for row in chunk:
                    p.hset(f"{table}:{n}", mapping=row)
                    n += 1
                p.execute()
        return n

    def _count_keys(self, prefix: str) -> int:
        n, cursor = 0, 0
        while True:
            cursor, keys = self.r.scan(cursor=cursor, match=f"{prefix}:*", count=10_000)
            n += len(keys)
            if cursor == 0:
                return n

    def count(self, table: str) -> int:
        if table in self._indexed:
            self._wait_indexed(table)
            return int(self._info(table)["num_docs"])
        return self._count_keys(table)

    # aggregations -------------------------------------------------------------
    REDUCERS = {"count": "COUNT", "sum": "SUM", "avg": "AVG", "min": "MIN", "max": "MAX", "count_distinct": "COUNT_DISTINCT"}

    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        if q.table not in self._indexed:
            raise NotSupported("FT.AGGREGATE needs an index on the table (schema-first load)")
        self._check_filterable(q.table, q.filter)
        types = self._types[q.table]
        args: list[Any] = ["FT.AGGREGATE", q.table, self._query(q.filter, types)]
        if self.AGG_LOAD:
            used = list(dict.fromkeys([*q.group_by, *(fld for _, fld in q.aggs.values() if fld)]))
            args += ["LOAD", len(used), *[f"@{f}" for f in used]] if used else []
        if q.group_by or self.AGG_GROUPBY_0:
            args += ["GROUPBY", len(q.group_by), *[f"@{g}" for g in q.group_by]]
        else:
            # valkey-search's GROUPBY needs at least one property (ft.aggregate.md):
            # one group over a constant APPLY covers the whole working set.
            args += ["APPLY", "1", "AS", "__all", "GROUPBY", 1, "@__all"]
        for name, (fn, fld) in q.aggs.items():
            if fn == "count" and fld is not None:
                raise NotSupported("count(field)")
            red = self.REDUCERS.get(fn)
            if red is None:
                raise NotSupported(fn)
            args += ["REDUCE", red, 0, "AS", name] if fld is None else ["REDUCE", red, 1, f"@{fld}", "AS", name]
        args += ["LIMIT", 0, 100_000, "DIALECT", 2]
        res = self._cmd(*args)
        out = []
        for row in res[1:]:
            kv = {_s(row[j]): _s(row[j + 1]) for j in range(0, len(row) - 1, 2)}
            rec: dict[str, Any] = {}
            for g in q.group_by:
                rec[g] = self._typed(kv.get(g), types.get(g, "str"))
            for name, (fn, fld) in q.aggs.items():
                v = kv.get(name)
                rec[name] = None if v is None else (int(float(v)) if fn in ("count", "count_distinct") else float(v))
            out.append(rec)
        return out

    @staticmethod
    def _typed(v: Optional[str], kind: str) -> Any:
        if v is None:
            return None
        if kind == "int":
            return int(float(v))
        if kind == "float":
            return float(v)
        if kind == "bool":
            return v == "true"
        return v
