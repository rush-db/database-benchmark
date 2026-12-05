"""LadybugDB (the Kùzu fork) in-process, with the official Python package.

Ladybug is an embedded database: "a library you embed inside an application
process" with no server of its own (docs: concurrency.md, get-started). The
adapter opens one ``Database`` per process and one ``Connection`` per adapter,
so every request is a function call with no network hop; results are labelled
"embedded: no network hop" and placed in their own class (CHARTER §2).

Ladybug is schema-first Cypher: node and relationship tables are declared
before data is loaded, and ``COPY FROM`` (here from an Arrow table, the
documented in-process route) is its bulk path for whole data sets, and
``CREATE`` the clause for smaller additions (import/index.mdx): row and
document batches go in with ``UNWIND $rows ... CREATE``. A ``COPY`` of a small
batch into a non-empty table keeps buffer pool memory per call, so a
stream of them fills the pool (probe). Vector search is the official
``vector`` extension (disk-based HNSW, ``QUERY_VECTOR_INDEX``), filtered
vector search runs on a projected graph (``PROJECT_GRAPH``), text search is
the official ``fts`` extension (BM25, ``QUERY_FTS_INDEX``). There are no
secondary property indexes: only the primary-key index and automatic zone
maps (cypher/indexes.md). Only one write transaction runs at a time
(cypher/transaction.md), so concurrent writers wait on a process lock.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import threading
from typing import Any, Optional, Sequence

import numpy as np

from ._cypher import CypherAdapter, and_where, clean_type, ident, schema_type, where
from .base import (
    FieldDef, Filter, GraphSpec, NotSupported, Rejected, SchemaDef, SchemaDescription, SchemaFacts, Support, TextCollectionSpec,
    VectorCollectionSpec, VectorSeries, batched,
)

EXTENSIONS = ("vector", "fts")
METRICS = {"cosine": "cosine", "l2": "l2", "dot": "dotproduct"}
# Exact search: (function, ORDER BY direction) per metric (cypher/expressions, array functions).
EXACT = {"cosine": ("array_cosine_similarity", "DESC"), "l2": ("array_distance", "ASC"), "dot": ("array_inner_product", "DESC")}
DDL = {"str": "STRING", "int": "INT64", "float": "DOUBLE", "bool": "BOOLEAN"}
DDL_DOC = "https://docs.ladybugdb.com/cypher/data-definition/create-table"
ART_DOC = "https://github.com/LadybugDB/ladybug/blob/v0.22.3/docs/art_index.md"
# Writes the engine refuses for the declared schema (probe 2026-11-28, v0.22.3):
# a value that does not cast to the column type, a duplicate primary key.
VIOLATIONS = ("Conversion exception: Cast failed", "violates the uniqueness constraint of the primary key")


def ladybug_facts(tables: list[dict], infos: dict[str, list[dict]], connections: dict[str, list[dict]], indexes: list[dict]) -> set[tuple]:
    """Canonical facts (SchemaFacts) from the catalog: show_tables(),
    table_info(<node table>) (column, type, primary key), show_connection(<rel
    table>) (source and destination node tables) and SHOW_INDEXES() (indexes
    other than the primary-key index `_PK`)."""
    facts: set[tuple] = set()
    for t in tables:
        if t["type"] == "NODE":
            facts.add(("entity", t["name"]))
    for table, cols in infos.items():
        for c in cols:
            facts.add(("field", table, c["name"]))
            if clean_type(c["type"]):
                facts.add(("type", table, c["name"], clean_type(c["type"])))
            if c.get("primary key"):
                facts.add(("key", table, c["name"]))
    for conns in connections.values():
        for c in conns:
            facts.add(("relation", c["source table name"], c["destination table name"]))
    for i in indexes:
        ps = i.get("property_names") or []
        if i.get("index_name") != "_PK" and str(i.get("index_type")).upper() not in ("HNSW", "FTS") and len(ps) == 1:
            facts.add(("index", i["table_name"], ps[0]))
    return facts


def literal_default(v: Any) -> str:
    if isinstance(v, str):
        return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return literal(v)

# One Database per process and path: a READ_WRITE Database must be the only
# one open on its files (concurrency.md). Connections are per adapter.
_DBS: dict[str, Any] = {}
_DB_LOCK = threading.Lock()
# One write transaction at a time (cypher/transaction.md); a second one is
# refused, not queued, so writers take turns on this lock.
_WRITE = threading.Lock()
# Arrow schema of each table loaded from documents, so later batches keep the
# declared types: {(path, table): pyarrow.Schema}
_SCHEMAS: dict[tuple[str, str], Any] = {}


def _bytes(v: str) -> int:
    v = v.strip().upper()
    mult = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40}
    return int(float(v[:-1]) * mult[v[-1]]) if v[-1] in mult else int(v)


def arrow_ddl(t: Any) -> str:
    """Ladybug column type for an Arrow type (cypher/data-types)."""
    import pyarrow as pa

    if pa.types.is_boolean(t):
        return "BOOLEAN"
    if pa.types.is_integer(t):
        return "INT64"
    if pa.types.is_floating(t):
        return "DOUBLE"
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_null(t):
        return "STRING"
    if pa.types.is_fixed_size_list(t):
        return f"{'FLOAT' if pa.types.is_float32(t.value_type) else 'DOUBLE'}[{t.list_size}]"
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return arrow_ddl(t.value_type) + "[]"
    if pa.types.is_struct(t):
        return "STRUCT(" + ", ".join(f"{ident(f.name)} {arrow_ddl(f.type)}" for f in t) + ")"
    raise NotSupported(f"column type {t}")


def literal(v: Any) -> str:
    """A Cypher literal for a projected-graph predicate, which is itself a
    string argument of PROJECT_GRAPH (strings are double-quoted inside it)."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, str):
        return '"' + v.replace("\\", "\\\\").replace('"', '\\"') + '"'
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(literal(x) for x in v) + "]"
    raise ValueError(f"no literal for {v!r}")


def literal_where(f: Filter, var: str = "n") -> str:
    def go(f: Filter) -> str:
        op = f[0]
        if op == "and":
            return " AND ".join(go(sub) for sub in f[1:])
        prop = f"{var}.{ident(f[1])}"
        if op == "eq":
            return f"{prop} = {literal(f[2])}"
        if op == "in":
            return f"{prop} IN {literal(list(f[2]))}"
        if op == "range":
            parts = ([f"{prop} >= {literal(f[2])}"] if f[2] is not None else []) + ([f"{prop} < {literal(f[3])}"] if f[3] is not None else [])
            return " AND ".join(parts) or "true"
        raise ValueError(f"unknown filter op {op!r}")

    return go(f)


class LadybugAdapter(CypherAdapter):
    name = "ladybug"
    durability = "A"  # commit returns after the WAL is fsynced (group commit; storage/wal/wal.cpp, v0.22.3)
    filter_strategy = "pre-filter: a projected graph (PROJECT_GRAPH with the filter as its node predicate) passed to QUERY_VECTOR_INDEX"
    text_scoring = "BM25 (fts extension, QUERY_FTS_INDEX; k1 1.2, b 0.75 defaults)"
    # The default FTS index already stems English (Snowball 'english') and drops
    # built-in English stop words, so there is no separate English analyzer.
    text_analyzers = ("default",)
    schema_method = "CALL show_tables() + CALL table_info(<table>) per node table (the catalog)"
    json_modelling = "one Customer row per document: scalar fields as typed columns, orders as a STRUCT(order_id, status, items STRUCT(...)[])[] column; UNWIND $rows ... CREATE per batch"
    csv_route = "COPY <table> FROM '<file>' (HEADER=true)"
    add_field_note = "schema-first: ALTER TABLE <table> ADD <field> <type>"
    support = {
        "vector.docs": Support.EXTENSION,
        "filter.vector": Support.EXTENSION,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.EXTENSION,
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.CLIENT_SIDE,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "graph": Support.BUILTIN,
        "traversal": Support.BUILTIN,
        "traversal.shortest_path": Support.BUILTIN,
        # Schema-first series: typed columns and a primary key; no NOT NULL,
        # no UNIQUE on other columns, no secondary property index.
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.NOT_SUPPORTED,
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.NOT_SUPPORTED,
    }
    noop_route = "RETURN 1 (in-process Connection.execute, no network hop)"

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.path = self.db_path(endpoint)
        self.conn = None
        self._projected: dict[tuple[str, str], str] = {}
        # Vector and document batches, loaded with one COPY when the load finishes.
        self._pending: dict[str, list[Any]] = {}

    # lifecycle ------------------------------------------------------------------
    @staticmethod
    def db_path(endpoint: dict[str, Any]) -> str:
        from ..harness.systems import ROOT

        return os.path.join(ROOT, endpoint.get("path", ".embedded/ladybug"), "bench.lbdb")

    @staticmethod
    def options() -> dict[str, Any]:
        """The database budget (CHARTER §2): execution threads = DB_CPUS, and
        the buffer pool at the vendor's default rule, 80% of the available
        memory (client-apis/cli.mdx), applied to DB_MEM.
        LADYBUG_BUFFER_POOL_SIZE overrides (bytes). The "defaults" series
        (RBENCH_PROFILE=defaults, CHARTER §3) changes neither."""
        if os.environ.get("RBENCH_PROFILE") == "defaults":
            return {}
        pool = os.environ.get("LADYBUG_BUFFER_POOL_SIZE")
        return {
            "buffer_pool_size": int(pool) if pool else int(0.8 * _bytes(os.environ.get("DB_MEM", "32g"))),
            "max_num_threads": int(os.environ.get("DB_CPUS", "8")),
        }

    def connect(self) -> None:
        import ladybug as lb

        with _DB_LOCK:
            db = _DBS.get(self.path)
            if db is None:
                os.makedirs(os.path.dirname(self.path), exist_ok=True)
                db = _DBS[self.path] = lb.Database(self.path, **self.options())
                # Official extensions from the official extension server, once per database.
                conn = lb.Connection(db)
                for ext in EXTENSIONS:
                    conn.execute(f"INSTALL {ext}")
                conn.close()
        self.conn = lb.Connection(db)
        with _WRITE:  # LOAD starts a write transaction
            for ext in EXTENSIONS:
                self.conn.execute(f"LOAD {ext}")

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    @classmethod
    def teardown(cls, endpoint: dict[str, Any], remove: bool = True) -> None:
        """Close the process's database and delete its files (the embedded
        counterpart of `docker compose down -v`)."""
        path = cls.db_path(endpoint)
        with _DB_LOCK:
            db = _DBS.pop(path, None)
            if db is not None:
                db.close()
        for key in [k for k in _SCHEMAS if k[0] == path]:
            del _SCHEMAS[key]
        if remove:
            shutil.rmtree(os.path.dirname(path), ignore_errors=True)

    def _run(self, query: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        assert self.conn is not None
        res = self.conn.execute(query, params or {})
        cols = res.get_column_names()
        return [dict(zip(cols, row)) for row in res.get_all()]

    def _write(self, query: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        with _WRITE:
            return self._run(query, params)

    def server_version(self) -> str:
        version = self._run("CALL db_version() RETURN *")[0]["version"]
        exts = []
        for r in self._run("CALL SHOW_LOADED_EXTENSIONS() RETURN *"):
            with open(r["extension path"], "rb") as fh:
                exts.append(f"{r['extension name'].lower()} sha256:{hashlib.sha256(fh.read()).hexdigest()[:12]}")
        return f"{version} (in-process; extensions: {', '.join(exts)})"

    def noop(self) -> None:
        self._run("RETURN 1")

    def reset(self) -> None:
        self._pending.clear()
        for name in self._projected.values():
            self._run(f"CALL DROP_PROJECTED_GRAPH('{name}')")
        self._projected.clear()
        with _WRITE:
            for r in self._run("CALL SHOW_INDEXES() RETURN *"):
                table, index, kind = r["table_name"], r["index_name"], str(r["index_type"]).upper()
                if kind == "HNSW":
                    self._run(f"CALL DROP_VECTOR_INDEX('{table}', '{index}')")
                elif kind == "FTS":
                    self._run(f"CALL DROP_FTS_INDEX('{table}', '{index}')")
            tables = self._run("CALL show_tables() RETURN *")
            for kind in ("REL", "NODE"):
                for r in tables:
                    if r["type"] == kind:
                        self._run(f"DROP TABLE {ident(r['name'])}")
        for key in [k for k in _SCHEMAS if k[0] == self.path]:
            del _SCHEMAS[key]

    # helpers --------------------------------------------------------------------
    def _tables(self) -> set[str]:
        return {r["name"] for r in self._run("CALL show_tables() RETURN *")}

    def _copy(self, table: str, data: Any) -> None:
        self._write(f"COPY {ident(table)} FROM $df", {"df": data})

    # Rows per bulk COPY: ten 2,048-row node groups. One COPY of 100,000 ×
    # 1536-d vectors needs more than a 3.2 GB pool for its post-commit
    # checkpoint; 20,480-row COPYs of the same data finish in it (probe
    # 2026-11-21, TUNING.md).
    BULK_ROWS = 20_480

    def _flush(self, table: str) -> None:
        """COPY everything batched for a table (the bulk route), in BULK_ROWS slices."""
        import pyarrow as pa

        parts = self._pending.pop(table, [])
        if parts:
            data = pa.concat_tables(parts)
            for i in range(0, data.num_rows, self.BULK_ROWS):
                self._copy(table, data.slice(i, self.BULK_ROWS))

    def _create_rows(self, table: str, rows: list[dict]) -> None:
        """A batch of rows with one UNWIND ... CREATE, one transaction."""
        keys = list(dict.fromkeys(k for r in rows for k in r))
        props = ", ".join(f"{ident(k)}: r.{ident(k)}" for k in keys)
        self._write(f"UNWIND $rows AS r CREATE (:{ident(table)} {{{props}}})", {"rows": [{k: r.get(k) for k in keys} for r in rows]})

    def _create_index(self, label: str, prop: str) -> None:
        """No secondary property indexes exist; primary keys are declared in DDL."""

    # vectors --------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # CREATE_VECTOR_INDEX defaults: mu 30, ml 60, pu 0.05, efc 200; the
        # search breadth is QUERY_VECTOR_INDEX's efs (default 200)
        # (extensions/vector.mdx).
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True, support=Support.BUILTIN),
            VectorSeries("hnsw (index defaults: mu 30, ml 60, efc 200)", "hnsw", {}, [{"efs": ef} for ef in ef_sweep], support=Support.EXTENSION),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.metric not in METRICS:
            raise NotSupported(f"{spec.metric} similarity")
        if spec.indexed_payload_fields:
            raise NotSupported("payload indexes: Ladybug has no secondary property indexes, only the primary-key index and automatic zone maps (cypher/indexes.md)")
        cols = [f"{ident(f)} {DDL[t]}" for f, t in spec.payload_fields.items()]
        self._write(f"CREATE NODE TABLE {ident(spec.name)}(doc_id INT64 PRIMARY KEY, {', '.join(cols + [f'embedding FLOAT[{int(spec.dims)}]'])})")

    def _vectors(self, vectors: Any, dims: int) -> Any:
        import pyarrow as pa

        x = np.ascontiguousarray(vectors, dtype=np.float32).reshape(-1)
        return pa.FixedSizeListArray.from_arrays(pa.array(x, pa.float32()), int(dims))

    def insert_vectors(self, spec: VectorCollectionSpec, items) -> None:
        import pyarrow as pa

        cols: dict[str, Any] = {"doc_id": pa.array([it.doc_id for it in items], pa.int64())}
        for f in spec.payload_fields:
            cols[f] = [it.payload.get(f) for it in items]
        cols["embedding"] = self._vectors([it.vector for it in items], spec.dims)
        self._pending.setdefault(spec.name, []).append(pa.table(cols))

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # The batches go in with one COPY, then the index is built over them (inside the timed load).
        self._flush(spec.name)
        super().finish_vector_load(spec)

    def _vindex(self, table: str) -> str:
        return f"{table}_embedding"

    def _create_vector_index(self, label: str, dims: int, metric: str, build: dict[str, Any], filter_fields: Sequence[str] = ()) -> None:
        opts = "".join(f", {k} := {literal(v)}" for k, v in build.items())
        self._write(f"CALL CREATE_VECTOR_INDEX('{label}', '{self._vindex(label)}', 'embedding', metric := '{METRICS[metric]}'{opts})")

    def _projected_graph(self, table: str, f: Filter) -> str:
        """The documented filtered vector search: a projected graph whose node
        predicate is the filter, created once per filter and reused."""
        pred = literal_where(f, "n")
        key = (table, pred)
        name = self._projected.get(key)
        if name is None:
            name = f"pg_{table}_{len(self._projected)}"
            self._run(f"CALL PROJECT_GRAPH('{name}', {{'{table}': '{pred}'}}, [])")
            self._projected[key] = name
        return name

    def _ann(self, label: str, vector: Sequence[float], k: int, candidates: int, filter: Optional[Filter], efs: Optional[int] = None) -> list[tuple[int, float]]:
        source = self._projected_graph(label, filter) if filter is not None else label
        opt = f", efs := {int(efs)}" if efs else ""
        rows = self._run(
            f"CALL QUERY_VECTOR_INDEX('{source}', '{self._vindex(label)}', $q, {int(k)}{opt}) RETURN node.doc_id AS id, distance ORDER BY distance",
            {"q": [float(x) for x in vector]},
        )
        return [(int(r["id"]), 1.0 - float(r["distance"])) for r in rows]

    def _exact(self, label: str, vector: Sequence[float], k: int, filter: Optional[Filter], metric: str, dims: int = 0) -> list[int]:
        fn, order = EXACT[metric]
        v = self.V
        pred, params = where(filter, v)
        params["q"] = [float(x) for x in vector]
        rows = self._run(
            f"MATCH ({v}:{ident(label)}) {and_where(pred)} "
            f"RETURN {v}.doc_id AS id ORDER BY {fn}({v}.embedding, CAST($q AS FLOAT[{int(dims or len(vector))}])) {order} LIMIT {int(k)}",
            params,
        )
        return [int(r["id"]) for r in rows]

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact or spec.index in ("flat", "none"):
            return self._exact(spec.name, query, k, filter, spec.metric, spec.dims)
        return [d for d, _ in self._ann(spec.name, query, k, k, filter, (params or {}).get("efs"))][:k]

    # text & hybrid --------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in self.text_analyzers:
            raise NotSupported(f"{spec.analyzer} analyzer")
        cols = "doc_id INT64 PRIMARY KEY, title STRING, body STRING" + (f", embedding FLOAT[{int(spec.dims)}]" if spec.dims else "")
        self._write(f"CREATE NODE TABLE {ident(spec.name)}({cols})")

    def insert_docs(self, spec: TextCollectionSpec, docs) -> None:
        import pyarrow as pa

        cols: dict[str, Any] = {
            "doc_id": pa.array([d.doc_id for d in docs], pa.int64()),
            "title": [d.title for d in docs],
            "body": [d.body for d in docs],
        }
        if spec.dims:
            cols["embedding"] = self._vectors([d.vector for d in docs], spec.dims)
        self._pending.setdefault(spec.name, []).append(pa.table(cols))

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._flush(spec.name)
        super().finish_text_load(spec)

    def _create_text_index(self, spec: TextCollectionSpec) -> None:
        # Default stemmer ('english', Snowball) and built-in English stop words (extensions/full-text-search.mdx).
        self._write(f"CALL CREATE_FTS_INDEX('{spec.name}', '{spec.name}_text', ['title', 'body'])")

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        rows = self._run(
            f"CALL QUERY_FTS_INDEX('{spec.name}', '{spec.name}_text', $q, TOP := {int(k)}) RETURN node.doc_id AS id, score ORDER BY score DESC LIMIT {int(k)}",
            {"q": query},
        )
        return [(int(r["id"]), float(r["score"])) for r in rows]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        if not spec.dims:
            raise NotSupported("vector search over documents without vectors")
        return self._ann(spec.name, vector, k, k, None)[:k]

    # schema ---------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        tables = self._run("CALL show_tables() RETURN *")
        raw = [repr(tables)]
        labels: dict[str, dict[str, set[str]]] = {}
        for t in tables:
            if t["type"] != "NODE":
                continue
            info = self._run(f"CALL table_info('{t['name']}') RETURN *")
            raw.append(repr(info))
            labels[t["name"]] = {r["name"]: {self._schema_type(r["type"])} for r in info}
        text = "\n".join(raw)
        return SchemaDescription(labels=labels, raw_bytes=len(text.encode()), round_trips=len(raw), raw_sample=text)

    @staticmethod
    def _schema_type(t: str) -> str:
        t = t.strip().upper()
        if t.endswith("]"):
            return "array"
        if t.startswith(("STRUCT", "MAP")):
            return "object"
        if t.startswith(("INT", "UINT", "SERIAL", "DOUBLE", "FLOAT", "DECIMAL")):
            return "number"
        return schema_type(t)

    def add_field(self, table: str, field: str, type_name: str) -> None:
        self._write(f"ALTER TABLE {ident(table)} ADD {ident(field)} {DDL.get(type_name, 'STRING')}")
        schema = _SCHEMAS.get((self.path, table))
        if schema is not None:
            import pyarrow as pa

            _SCHEMAS[(self.path, table)] = schema.append(pa.field(field, {"int": pa.int64(), "float": pa.float64(), "bool": pa.bool_()}.get(type_name, pa.string())))

    # schema-first (schema area, series 2-6) ---------------------------------------
    def create_schema(self, schema: SchemaDef, enforce=()) -> None:
        # A node table is typed and keyed (CREATE NODE TABLE ... PRIMARY KEY;
        # a property takes only a type and DEFAULT). NOT NULL is a parse
        # error and UNIQUE exists only as the primary key's (create-table
        # docs; probe 2026-11-28).
        if "required" in enforce:
            raise NotSupported(f"required fields: a node table column takes a type and a DEFAULT only, no NOT NULL ({DDL_DOC})")
        if "unique" in enforce and any(f.unique and f.name != e.key for e in schema.entities for f in e.fields):
            raise NotSupported(f"unique fields other than the primary key: only the primary key is unique ({DDL_DOC})")
        self._remember_schema(schema)
        for e in schema.entities:
            cols = []
            for f in e.fields:
                col = f"{ident(f.name)} {DDL[f.type]}"
                if f.name == e.key:
                    col += " PRIMARY KEY"
                elif f.default is not None:
                    col += f" DEFAULT {literal_default(f.default)}"
                cols.append(col)
            self._write(f"CREATE NODE TABLE {ident(e.name)}({', '.join(cols)})")
            # e.indexes: no secondary property index exists (create_index).
        for r in schema.relations:
            self._write(f"CREATE REL TABLE {ident(r.name)}(FROM {ident(r.source)} TO {ident(r.target)})")

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        props = ", ".join(f"{ident(k)}: ${k}" for k in row)
        try:
            self._write(f"CREATE (:{ident(entity)} {{{props}}})", dict(row))
        except RuntimeError as e:
            if any(m in str(e) for m in VIOLATIONS):
                raise Rejected(str(e)) from e
            raise

    def insert_records(self, entity: str, rows, batch_size: int) -> int:
        rels = [r for r in getattr(self, "_relations", ()) if r.source == entity]
        key = self._key(entity)
        n = 0
        for i in range(0, len(rows), batch_size):
            chunk = [dict(r) for r in rows[i: i + batch_size]]
            self._create_rows(entity, chunk)
            for rel in rels:
                pairs = [{"s": r[key], "t": r[rel.field]} for r in chunk if r.get(rel.field) is not None]
                if pairs:
                    self._write(self._relate_query(rel), {"rows": pairs})
            n += len(chunk)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        rows = self._run(f"MATCH (x:{ident(entity)}) WHERE x.{ident(self._key(entity))} = $k RETURN x LIMIT 1", {"k": key})
        if not rows:
            return None
        return {k: v for k, v in rows[0]["x"].items() if not k.startswith("_")}

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self._write(f"MATCH (x:{ident(entity)}) WHERE x.{ident(self._key(entity))} IN $ks DETACH DELETE x", {"ks": list(chunk)})

    def describe_clean(self) -> SchemaFacts:
        tables = self._run("CALL show_tables() RETURN *")
        infos = {t["name"]: self._run(f"CALL table_info('{t['name']}') RETURN *") for t in tables if t["type"] == "NODE"}
        conns = {t["name"]: self._run(f"CALL show_connection('{t['name']}') RETURN *") for t in tables if t["type"] == "REL"}
        indexes = self._run("CALL SHOW_INDEXES() RETURN *")
        raw = "\n".join(repr(x) for x in (tables, infos, conns, indexes))
        return SchemaFacts(facts=ladybug_facts(tables, infos, conns, indexes), raw_bytes=len(raw.encode()), round_trips=2 + len(infos) + len(conns), raw_sample=raw)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # No ALTER ... TYPE: a new column, one SET that casts every value,
        # the old column dropped and the new one renamed (ALTER docs: ADD,
        # DROP, RENAME). Composed by the harness, so emulated.
        tmp = f"{field}__new"
        t = ident(entity)
        self._write(f"ALTER TABLE {t} ADD {ident(tmp)} {DDL[new_type]}")
        self._write(f"MATCH (x:{t}) WHERE x.{ident(field)} IS NOT NULL SET x.{ident(tmp)} = CAST(x.{ident(field)} AS {DDL[new_type]})")
        self._write(f"ALTER TABLE {t} DROP {ident(field)}")
        self._write(f"ALTER TABLE {t} RENAME {ident(tmp)} TO {ident(field)}")
        return Support.EMULATED

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        self._write(f"ALTER TABLE {ident(entity)} RENAME {ident(old)} TO {ident(new)}")
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # ADD ... DEFAULT fills every stored row and every later write that
        # leaves the field out (ALTER docs, Add column). No NOT NULL exists,
        # so an explicit null is still accepted.
        default = "" if field.default is None else f" DEFAULT {literal_default(field.default)}"
        self._write(f"ALTER TABLE {ident(entity)} ADD {ident(field.name)} {DDL[field.type]}{default}")
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # The only indexes are the primary-key HASH or ART index; ART "does
        # not currently provide secondary indexes" (docs/art_index.md at
        # v0.22.3). 0.22.3 accepts CREATE ART INDEX on another column and
        # plans it as a primary-key scan, which is outside that scope, so it
        # is not used.
        raise NotSupported(f"secondary property index: only primary-key indexes exist ({ART_DOC})")

    def index_usable(self, entity: str, field: str) -> bool:
        raise NotSupported(f"secondary property index: only primary-key indexes exist ({ART_DOC})")

    # write path -----------------------------------------------------------------
    def ingest_json(self, label: str, docs, batch_size: int) -> int:
        n = 0
        for i in range(0, len(docs), batch_size):
            chunk = list(docs[i: i + batch_size])
            self._create_rows(label, self._doc_rows(label, chunk))
            n += len(chunk)
        return n

    def _doc_rows(self, label: str, docs: list[dict]) -> list[dict]:
        """Rows for a batch of documents. The first batch declares the
        table (types inferred by Arrow); a field first seen later is added
        with ALTER TABLE; a value whose type differs from its column's
        declared type is cast to it (schema-first: one type per column)."""
        import pyarrow as pa

        key = (self.path, label)
        schema = _SCHEMAS.get(key)
        if schema is None:
            schema = pa.schema([pa.field(k, self._infer([d.get(k) for d in docs])) for k in dict.fromkeys(k for d in docs for k in d)])
            cols = ", ".join(f"{ident(f.name)} {arrow_ddl(f.type)}" for f in schema)
            self._write(f"CREATE NODE TABLE {ident(label)}(_rid SERIAL PRIMARY KEY, {cols})")
            _SCHEMAS[key] = schema
        for name in sorted({k for d in docs for k in d} - set(schema.names)):
            t = self._infer([d.get(name) for d in docs])
            self._write(f"ALTER TABLE {ident(label)} ADD {ident(name)} {arrow_ddl(t)}")
            schema = schema.append(pa.field(name, t))
        _SCHEMAS[key] = schema
        cast = lambda t: int if pa.types.is_integer(t) else float if pa.types.is_floating(t) else str if pa.types.is_string(t) else None
        cols = {}
        for f in schema:
            conv = cast(f.type)
            values = [d.get(f.name) for d in docs]
            if conv is not None:
                values = [None if v is None else conv(v) for v in values]
            cols[f.name] = values
        return [{k: cols[k][i] for k in cols} for i in range(len(docs))]

    @staticmethod
    def _infer(values: list) -> Any:
        """Arrow's type for a column; when the values hold several types (a
        drifting feed), the type of the first value declares the column."""
        import pyarrow as pa

        try:
            return pa.array(values).type
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            first = next(v for v in values if v is not None)
            return pa.array([first]).type

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        self.create_table(table, columns)
        before = self.count(table)
        self._write(f"COPY {ident(table)} FROM '{os.path.abspath(path)}' (HEADER=true)")
        return self.count(table) - before

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        cols = ", ".join(f"{ident(c)} {DDL[t]}" for c, t in columns.items())
        self._write(f"CREATE NODE TABLE IF NOT EXISTS {ident(table)}(_rid SERIAL PRIMARY KEY, {cols})")

    def insert_rows(self, table: str, rows, batch_size: int) -> int:
        n = 0
        if batch_size == 1:
            # One record, one transaction: CREATE, the clause for sporadic additions (import/index.mdx).
            for r in rows:
                self._write(f"CREATE (:{ident(table)} {{{', '.join(f'{ident(k)}: ${k}' for k in r)}}})", dict(r))
                n += 1
            return n
        for i in range(0, len(rows), batch_size):
            chunk = [dict(r) for r in rows[i: i + batch_size]]
            self._create_rows(table, chunk)
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        if table not in self._tables():
            return 0
        return super().count(table)

    # graph ----------------------------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        import pyarrow as pa

        label, rel = ident(spec.node_label), ident(spec.edge_type)
        t = pa.Table.from_pylist([dict(n) for n in nodes])
        cols = ", ".join(f"{ident(f.name)} {arrow_ddl(f.type)}" + (" PRIMARY KEY" if f.name == "node_id" else "") for f in t.schema)
        self._write(f"CREATE NODE TABLE {label}({cols})")
        self._write(f"CREATE REL TABLE {rel}(FROM {label} TO {label})")
        self._copy(spec.node_label, t)
        e = np.asarray(list(edges), dtype=np.int64).reshape(-1, 2)
        self._copy(spec.edge_type, pa.table({"from": e[:, 0], "to": e[:, 1]}))

    def _neighbour_pattern(self, spec: GraphSpec, hops: int) -> str:
        # Each reachable node once, at its shortest depth (`* SHORTEST`, the
        # recursive-join form the docs recommend when paths are not needed,
        # cypher/difference.md). Edges stored once, traversed both ways.
        return f"-[:{ident(spec.edge_type)}* SHORTEST 1..{int(hops)}]-"

    def shortest_path_len(self, spec: GraphSpec, a: int, b: int, max_hops: int = 6) -> Optional[int]:
        if a == b:
            return 0
        label, rel = ident(spec.node_label), ident(spec.edge_type)
        rows = self._run(
            f"MATCH (s:{label} {{node_id: $a}})-[e:{rel}* SHORTEST 1..{int(max_hops)}]-(t:{label} {{node_id: $b}}) RETURN length(e) AS d",
            {"a": int(a), "b": int(b)},
        )
        return int(rows[0]["d"]) if rows else None
