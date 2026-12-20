"""Shared pieces of the Cypher-family adapters (Neo4j, Memgraph, FalkorDB).

The three systems speak openCypher with different extensions. What is common
lives here: the filter translation, batched ``UNWIND`` writes, nested JSON as
a graph, aggregations and traversal patterns. Each subclass supplies the
transport (:meth:`CypherAdapter._run`) and its own index DDL, vector and text
procedures, schema introspection and bulk CSV route.
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Any, Optional, Sequence

from .base import (
    Adapter, AggQuery, Doc, FieldDef, Filter, GraphSpec, NotSupported, Rejected, RelationDef, SchemaDef, Support,
    TextCollectionSpec, VectorCollectionSpec, VectorItem, batched,
    settle_s,
)

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Canonical schema type names (disciplines/schema.py) for each system's own.
SCHEMA_TYPES = {
    "integer": "number", "float": "number", "long": "number", "double": "number", "int": "number", "number": "number",
    "string": "string", "str": "string",
    "boolean": "boolean", "bool": "boolean",
    "map": "object", "null": "null",
}


# The suite's field types (int|float|str|bool; schema area, series 2-6) for
# each system's own type names: Neo4j's nodeTypeProperties ("Long",
# "Double"), Cypher 25 valueType() and constraint names ("INTEGER NOT NULL"),
# Memgraph's and FalkorDB's ("Integer", "Float"), Ladybug's ("INT64").
CLEAN_TYPES = {
    "integer": "int", "long": "int", "int": "int", "int64": "int",
    "float": "float", "double": "float",
    "string": "str", "str": "str",
    "boolean": "bool", "bool": "bool",
}
# Cypher conversion to each suite type (series 4 type change).
CONVERT = {"int": "toInteger({})", "float": "toFloat({})", "str": "toString({})", "bool": "toBoolean({})"}


def clean_type(t: Any) -> Optional[str]:
    """A system type name -> int|float|str|bool, None for anything else."""
    return CLEAN_TYPES.get(str(t).replace(" NOT NULL", "").strip().lower())


# Reserved words that a dialect may refuse as a bare label or property
# (openCypher reserved keywords; Ladybug rejects `Order`, the commerce
# schema's entity). Quoting them is valid in every dialect here.
_RESERVED = frozenset("""
ALL AND AS ASC ASCENDING BY CALL CASE CONTAINS COPY CREATE DELETE DESC DESCENDING DETACH DISTINCT DROP ELSE END
ENDS EXISTS FALSE FOR FROM IN IS LIMIT MATCH MERGE NOT NULL OPTIONAL OR ORDER REMOVE RETURN SET SKIP STARTS
THEN TO TRUE UNION UNWIND WHEN WHERE WITH XOR YIELD
""".split())


def ident(name: str) -> str:
    """A label, relationship type, property or alias, backtick-quoted when needed."""
    if _IDENT.match(name) and name.upper() not in _RESERVED:
        return name
    return "`" + name.replace("`", "``") + "`"


def schema_type(t: str) -> str:
    t = t.replace(" NOT NULL", "").strip()
    low = t.lower()
    if low.startswith("list") or low.endswith("array") or low.startswith("vector"):
        return "array"
    return SCHEMA_TYPES.get(low, low)


def where(f: Optional[Filter], var: str = "n", params: Optional[dict[str, Any]] = None, prefix: str = "f") -> tuple[str, dict[str, Any]]:
    """Translate a portable filter to a Cypher predicate (no WHERE keyword)
    with parameters. Returns ("", {}) for no filter."""
    params = {} if params is None else params
    if f is None:
        return "", params

    def p(value: Any) -> str:
        key = f"{prefix}{len(params)}"
        params[key] = value
        return "$" + key

    def go(f: Filter) -> str:
        op = f[0]
        if op == "and":
            return " AND ".join(go(sub) for sub in f[1:])
        prop = f"{var}.{ident(f[1])}"
        if op == "eq":
            return f"{prop} = {p(f[2])}"
        if op == "in":
            return f"{prop} IN {p(list(f[2]))}"
        if op == "range":
            parts = []
            if f[2] is not None:
                parts.append(f"{prop} >= {p(f[2])}")
            if f[3] is not None:
                parts.append(f"{prop} < {p(f[3])}")
            return " AND ".join(parts) if parts else "true"
        raise ValueError(f"unknown filter op {op!r}")

    return go(f), params


def and_where(*preds: str) -> str:
    preds = tuple(p for p in preds if p)
    return ("WHERE " + " AND ".join(preds)) if preds else ""


# --- nested JSON as a graph ---------------------------------------------------

def child_label(key: str) -> str:
    """'orders' -> 'Order', 'line_items' -> 'LineItem'."""
    base = key[:-1] if key.endswith("s") and len(key) > 1 else key
    return "".join(part[:1].upper() + part[1:] for part in base.split("_") if part) or "Child"


def child_rel(key: str) -> str:
    return "HAS_" + re.sub(r"(?<!^)(?=[A-Z])", "_", child_label(key)).upper()


def _is_children(v: Any) -> bool:
    return isinstance(v, dict) or (isinstance(v, list) and bool(v) and all(isinstance(x, dict) for x in v))


def split_docs(docs: Sequence[dict]) -> tuple[list[dict], dict]:
    """Split nested documents into rows {"p": scalar props, key: [child rows]}
    and the shape of their nesting ({key: sub-shape}). Lists of objects (and
    single objects) become child nodes; scalars and lists of scalars stay
    properties. Every row carries every key of the shape (empty when absent)."""
    shape: dict = {}

    def scan(d: dict, sh: dict) -> None:
        for k, v in d.items():
            if _is_children(v):
                sub = sh.setdefault(k, {})
                for c in (v if isinstance(v, list) else [v]):
                    scan(c, sub)

    for d in docs:
        scan(d, shape)

    def row(d: dict, sh: dict) -> dict:
        out: dict[str, Any] = {"p": {k: v for k, v in d.items() if k not in sh and v is not None and not isinstance(v, dict)}}
        for k, sub in sh.items():
            v = d.get(k)
            items = [] if v is None or v == [] else (v if isinstance(v, list) else [v])
            out[k] = [row(c, sub) for c in items if isinstance(c, dict)]
        return out

    return [row(d, shape) for d in docs], shape


def nested_create(label: str, shape: dict) -> str:
    """UNWIND + nested FOREACH that creates a document node, its children and
    their children in one statement: customer -> orders -> items."""
    def foreach(parent: str, src: str, sh: dict, depth: int) -> str:
        out = ""
        for i, (k, sub) in enumerate(sh.items()):
            var = f"c{depth}_{i}"
            node = f"n{depth}_{i}"
            out += f" FOREACH ({var} IN {src}.{ident(k)} | CREATE ({parent})-[:{child_rel(k)}]->({node}:{ident(child_label(k))}) SET {node} = {var}.p{foreach(node, var, sub, depth + 1)})"
        return out

    return f"UNWIND $rows AS r CREATE (n:{ident(label)}) SET n = r.p{foreach('n', 'r', shape, 1)}"


def lucene_escape(text: str) -> str:
    """Escape Lucene/Tantivy query syntax so a natural-language query is a
    plain bag of terms (OR between terms, the parsers' default). Tantivy
    (Memgraph) also rejects an unescaped single quote."""
    out = re.sub(r"""([+\-!(){}\[\]^"'~*?:\\/&|])""", r"\\\1", text)
    return " ".join(w.lower() if w in ("AND", "OR", "NOT", "TO") else w for w in out.split())


# Cypher 25 / GQL type names (type predicates and property type constraints).
CYPHER_TYPES = {"int": "INTEGER", "float": "FLOAT", "str": "STRING", "bool": "BOOLEAN"}

CAST = {"int": "toInteger({})", "float": "toFloat({})", "bool": "toBoolean({})", "str": "{}"}


def csv_props(columns: dict[str, str], var: str = "r") -> str:
    return "{" + ", ".join(f"{ident(c)}: " + CAST.get(t, "{}").format(f"{var}.{ident(c)}") for c, t in columns.items()) + "}"


def container_path(path: str) -> str:
    """Host path under the shared data dir -> path relative to /bench-data."""
    from ..datasets import data_dir

    rel = os.path.relpath(os.path.abspath(path), os.path.abspath(data_dir()))
    if rel.startswith(".."):
        raise NotSupported(f"CSV outside the mounted data dir: {path}")
    return rel.replace(os.sep, "/")


# --- the adapter --------------------------------------------------------------

class CypherAdapter(Adapter):
    """Common Cypher implementation; subclasses fill in the dialect."""

    # node variable used in generated queries; never collides with an alias
    V = "x"
    ROW_BATCH = 5000
    GRAPH_BATCH = 5000

    # transport ------------------------------------------------------------------
    noop_route = "RETURN 1 (the adapter's client session)"

    def noop(self) -> None:
        self._run("RETURN 1")

    def _run(self, query: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _wait_connect(self, timeout: float | None = None) -> None:
        timeout = timeout or settle_s()
        t0 = time.monotonic()
        while True:
            try:
                self._run("RETURN 1 AS ok")
                return
            except Exception:  # noqa: BLE001 - database still starting
                if time.monotonic() - t0 > timeout:
                    raise
                time.sleep(0.5)

    # dialect hooks --------------------------------------------------------------
    def _create_index(self, label: str, prop: str) -> None:
        raise NotImplementedError

    def _vec_value(self, expr: str) -> str:
        """Expression that stores a list parameter as this system's vector value."""
        return expr

    def _set_vectors_query(self, label: str) -> str:
        v = self.V
        return f"UNWIND $rows AS r CREATE ({v}:{ident(label)}) SET {v} = r.p, {v}.embedding = {self._vec_value('r.v')}"

    def _create_vector_index(self, label: str, dims: int, metric: str, build: dict[str, Any], filter_fields: Sequence[str] = ()) -> None:
        raise NotImplementedError

    def _ann(self, label: str, vector: Sequence[float], k: int, candidates: int, filter: Optional[Filter]) -> list[tuple[int, float]]:
        raise NotImplementedError

    def _exact(self, label: str, vector: Sequence[float], k: int, filter: Optional[Filter], metric: str) -> list[int]:
        raise NotImplementedError

    def _create_text_index(self, spec: TextCollectionSpec) -> None:
        raise NotImplementedError

    def _wait_indexes(self) -> None:
        pass

    def _neighbour_pattern(self, spec: GraphSpec, hops: int) -> str:
        return f"-[:{ident(spec.edge_type)}*1..{int(hops)}]-"

    # vectors --------------------------------------------------------------------
    def _candidates(self, k: int, params: Optional[dict[str, Any]]) -> int:
        return max(k, int((params or {}).get("candidates", k)))

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.metric not in ("cosine", "l2"):
            raise NotSupported(f"{spec.metric} similarity")
        self._create_index(spec.name, "doc_id")
        for field in spec.indexed_payload_fields:
            self._create_index(spec.name, field)

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        rows = [{"p": {"doc_id": it.doc_id, **it.payload}, "v": [float(x) for x in it.vector]} for it in items]
        self._run(self._set_vectors_query(spec.name), {"rows": rows})

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # The ANN index is built over the loaded data in one pass, then awaited.
        if spec.index not in ("flat", "none"):
            self._create_vector_index(spec.name, spec.dims, spec.metric, spec.index_params, tuple(spec.payload_fields))
        self._wait_indexes()

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        if exact or spec.index in ("flat", "none"):
            return self._exact(spec.name, query, k, filter, spec.metric)
        return [d for d, _ in self._ann(spec.name, query, k, self._candidates(k, params), filter)][:k]

    def filter_query(self, spec, filter, limit) -> list[int]:
        v = self.V
        pred, params = where(filter, v)
        rows = self._run(f"MATCH ({v}:{ident(spec.name)}) {and_where(pred)} RETURN {v}.doc_id AS id LIMIT {int(limit)}", params)
        return [int(r["id"]) for r in rows]

    # text & hybrid --------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in getattr(self, "text_analyzers", ("default",)):
            raise NotSupported(f"{spec.analyzer} analyzer")
        self._create_index(spec.name, "doc_id")

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        rows = []
        for d in docs:
            row: dict[str, Any] = {"p": {"doc_id": d.doc_id, "title": d.title, "body": d.body, **d.payload}}
            if spec.dims and d.vector is not None:
                row["v"] = [float(x) for x in d.vector]
            rows.append(row)
        if spec.dims:
            self._run(self._set_vectors_query(spec.name), {"rows": rows})
        else:
            v = self.V
            self._run(f"UNWIND $rows AS r CREATE ({v}:{ident(spec.name)}) SET {v} = r.p", {"rows": rows})

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._create_text_index(spec)
        if spec.dims:
            self._create_vector_index(spec.name, spec.dims, spec.metric, {}, ())
        self._wait_indexes()

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        raise NotSupported("text search")

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        return self._ann(spec.name, vector, k, k, None)[:k]

    # schema ---------------------------------------------------------------------
    def add_field(self, table: str, field: str, type_name: str) -> None:
        """Schemaless: a new property is written directly."""

    # schema-first (schema area, series 2-6) ---------------------------------------
    #
    # Shared by the Cypher servers: an entity is a label, a record a node, a
    # relation a relationship of the RelationDef's name from each source node
    # to its target. Each subclass declares its own constraints
    # (_declare_field / _drop_field), maps its own violation errors
    # (_rejected) and describes the schema from its own catalog.

    #: rows per batch of a schema change carried out over the stored nodes
    BACKFILL_BATCH = 10_000
    #: attempts to declare a constraint over data that probes keep writing
    DECLARE_ATTEMPTS = 10

    def _schema_fields(self) -> dict[str, dict[str, FieldDef]]:
        return self.__dict__.setdefault("_fields", {})

    def _keys(self) -> dict[str, str]:
        return self.__dict__.setdefault("_entity_keys", {})

    def _key(self, entity: str) -> str:
        # A second adapter (the probes) has not seen create_schema: every
        # suite schema keys its entities on "id".
        return self._keys().get(entity, "id")

    def _remember_schema(self, schema: SchemaDef) -> None:
        self._relations: tuple[RelationDef, ...] = tuple(schema.relations)
        self.__dict__["_fields"] = {e.name: {f.name: f for f in e.fields} for e in schema.entities}
        self.__dict__["_entity_keys"] = {e.name: e.key for e in schema.entities}

    def _rejected(self, e: Exception) -> bool:
        """True when `e` is the system refusing a write for a schema violation."""
        return False

    def _declare_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        """Declare the constraints this system has for one field."""

    def _drop_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        """Drop what _declare_field declared (missing constraints are ignored)."""

    def _not_type(self, expr: str, t: str) -> str:
        """Predicate: a non-null value that is not of suite type `t` (Cypher 25 type predicate)."""
        return f"{expr} IS NOT :: {CYPHER_TYPES[t]}"

    def _backfill(self, entity: str, pred: str, assign: str, params: Optional[dict[str, Any]] = None) -> Support:
        """Apply `assign` to every node of `entity` matching `pred`, in
        batches of BACKFILL_BATCH that the harness sends until none is left
        (`pred` must turn false once a node is done). Harness-driven, so
        emulated; servers with batched execution of one statement override."""
        v = self.V
        q = f"MATCH ({v}:{ident(entity)}) WHERE {pred} WITH {v} LIMIT {int(self.BACKFILL_BATCH)} SET {assign} RETURN count(*) AS c"
        while True:
            self.check_deadline(f"backfill of {entity}")
            rows = self._run(q, params or {})
            if not rows or not int(rows[0]["c"]):
                return Support.EMULATED

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        v = self.V
        try:
            self._run(f"CREATE ({v}:{ident(entity)}) SET {v} = $row", {"row": dict(row)})
        except Exception as e:  # noqa: BLE001 - mapped below, re-raised otherwise
            if self._rejected(e):
                raise Rejected(str(e)) from e
            raise

    def _relate_query(self, rel: RelationDef) -> str:
        return (
            f"UNWIND $rows AS r MATCH (a:{ident(rel.source)} {{{ident(self._key(rel.source))}: r.s}}) "
            f"MATCH (b:{ident(rel.target)} {{{ident(self._key(rel.target))}: r.t}}) CREATE (a)-[:{ident(rel.name)}]->(b)"
        )

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        v = self.V
        rels = [r for r in getattr(self, "_relations", ()) if r.source == entity]
        key = self._key(entity)
        n = 0
        for chunk in batched(rows, batch_size):
            self._run(f"UNWIND $rows AS r CREATE ({v}:{ident(entity)}) SET {v} = r", {"rows": [dict(r) for r in chunk]})
            # One relationship per reference, after its batch of nodes (targets are loaded first).
            for rel in rels:
                pairs = [{"s": r[key], "t": r[rel.field]} for r in chunk if r.get(rel.field) is not None]
                if pairs:
                    self._run(self._relate_query(rel), {"rows": pairs})
            n += len(chunk)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        v = self.V
        rows = self._run(f"MATCH ({v}:{ident(entity)} {{{ident(self._key(entity))}: $k}}) RETURN properties({v}) AS p LIMIT 1", {"k": key})
        return dict(rows[0]["p"]) if rows else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        v = self.V
        for chunk in batched(list(keys), 5_000):
            self._run(f"UNWIND $ks AS k MATCH ({v}:{ident(entity)} {{{ident(self._key(entity))}: k}}) DETACH DELETE {v}", {"ks": list(chunk)})

    def _field(self, entity: str, name: str, default_type: str = "str") -> FieldDef:
        return self._schema_fields().get(entity, {}).get(name) or FieldDef(name, default_type)

    def _set_field(self, entity: str, old: Optional[str], f: FieldDef) -> None:
        fields = self._schema_fields().setdefault(entity, {})
        if old is not None:
            fields.pop(old, None)
        fields[f.name] = f

    def _declare_over_writes(self, entity: str, f: FieldDef, backfill) -> None:
        """Declare a field's constraints over data the probes keep writing: a
        constraint refused because a node written after the backfill violates
        it is dropped, the backfill repeated, and the constraint declared again."""
        for attempt in range(self.DECLARE_ATTEMPTS):
            try:
                self._declare_field(entity, f)
                return
            except Exception:  # noqa: BLE001 - creation refused over violating data
                if attempt == self.DECLARE_ATTEMPTS - 1:
                    raise
                self._drop_field(entity, f)
                backfill()

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        v = self.V
        old = self._field(entity, field, "int")
        self._drop_field(entity, old)
        e = f"{v}.{ident(field)}"
        support = self._backfill(entity, f"{e} IS NOT NULL AND {self._not_type(e, new_type)}", f"{e} = {CONVERT[new_type].format(e)}")
        new = FieldDef(field, new_type, required=old.required, unique=old.unique, default=old.default)
        self._declare_field(entity, new)
        self._set_field(entity, field, new)
        return support

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        v = self.V
        f = self._field(entity, old)
        self._drop_field(entity, f)
        o, n = f"{v}.{ident(old)}", f"{v}.{ident(new)}"
        support = self._backfill(entity, f"{o} IS NOT NULL", f"{n} = {o}, {o} = null")
        nf = FieldDef(new, f.type, required=f.required, unique=f.unique, default=f.default)
        self._declare_field(entity, nf)
        self._set_field(entity, old, nf)
        return support

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        v = self.V
        e = f"{v}.{ident(field.name)}"

        def backfill() -> Support:
            return self._backfill(entity, f"{e} IS NULL", f"{e} = $d", {"d": field.default})

        support = backfill()
        self._declare_over_writes(entity, field, backfill)
        self._set_field(entity, None, field)
        return support

    def create_index(self, entity: str, field: str) -> None:
        self._create_index(entity, field)

    # write path -----------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(docs, batch_size):
            rows, shape = split_docs(chunk)
            self._run(nested_create(label, shape), {"rows": rows})
            n += len(chunk)
        return n

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        v = self.V
        q = f"UNWIND $rows AS r CREATE ({v}:{ident(table)}) SET {v} = r"
        n = 0
        for chunk in batched(rows, batch_size):
            self._run(q, {"rows": [dict(r) for r in chunk]})
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        v = self.V
        rows = self._run(f"MATCH ({v}:{ident(table)}) RETURN count({v}) AS c")
        return int(rows[0]["c"]) if rows else 0

    # aggregations ---------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        query, params = self.agg_query(q)
        return self._run(query, params)

    def agg_query(self, q: AggQuery) -> tuple[str, dict[str, Any]]:
        v = self.V
        pred, params = where(q.filter, v)
        cols = [f"{v}.{ident(g)} AS {ident(g)}" for g in q.group_by]
        for name, (fn, fld) in q.aggs.items():
            if fn == "count":
                expr = "count(*)" if fld is None else f"count({v}.{ident(fld)})"
            elif fn == "count_distinct":
                expr = f"count(DISTINCT {v}.{ident(fld)})"
            elif fn in ("sum", "avg", "min", "max"):
                expr = f"{fn}({v}.{ident(fld)})"
            else:
                raise NotSupported(f"aggregate {fn}")
            cols.append(f"{expr} AS {ident(name)}")
        return f"MATCH ({v}:{ident(q.table)}) {and_where(pred)} RETURN " + ", ".join(cols), params

    # graph ----------------------------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        label, rel = ident(spec.node_label), ident(spec.edge_type)
        self._create_index(spec.node_label, "node_id")
        self._wait_indexes()
        for chunk in batched(nodes, self.GRAPH_BATCH):
            self._run(f"UNWIND $rows AS r CREATE (n:{label}) SET n = r", {"rows": [dict(n) for n in chunk]})
        for chunk in batched(edges, self.GRAPH_BATCH):
            self._run(
                f"UNWIND $pairs AS p MATCH (a:{label} {{node_id: p[0]}}) MATCH (b:{label} {{node_id: p[1]}}) CREATE (a)-[:{rel}]->(b)",
                {"pairs": [[int(a), int(b)] for a, b in chunk]},
            )

    def _reach(self, spec: GraphSpec, start: int, hops: int, filter: Optional[Filter] = None) -> set[int]:
        pred, params = where(filter, "m")
        params["start"] = int(start)
        rows = self._run(
            f"MATCH (s:{ident(spec.node_label)} {{node_id: $start}}){self._neighbour_pattern(spec, hops)}(m) "
            f"{and_where('m <> s', pred)} RETURN DISTINCT m.node_id AS id",
            params,
        )
        return {int(r["id"]) for r in rows}

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        return self._reach(spec, node_id, hops)

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        return self._reach(spec, node_id, hops, filter)


class BoltCypherAdapter(CypherAdapter):
    """Transport for servers that speak Bolt (Neo4j, Memgraph): the official
    neo4j Python driver, one session per adapter, auto-commit transactions."""

    DEFAULT_URI = "bolt://127.0.0.1:7687"
    DEFAULT_USER = "neo4j"
    #: the server honours a per-transaction timeout sent by the client (Bolt
    #: ``tx_timeout``). The driver has no read timeout of its own, so while a
    #: schema change runs under a deadline, this is what bounds one statement.
    TX_TIMEOUT = False

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.driver = None
        self.session = None

    def connect(self) -> None:
        from neo4j import GraphDatabase

        self.driver = GraphDatabase.driver(
            self.endpoint.get("uri", self.DEFAULT_URI),
            auth=(self.endpoint.get("user", self.DEFAULT_USER), self.endpoint.get("password", "rbench-password")),
            notifications_min_severity="OFF",
        )
        db = self.endpoint.get("database")
        self.session = self.driver.session(database=db) if db else self.driver.session()
        self._wait_connect()

    def close(self) -> None:
        if self.session:
            self.session.close()
        if self.driver:
            self.driver.close()

    def _run(self, query: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        assert self.session is not None
        if self.deadline is None or not self.TX_TIMEOUT:
            return self.session.run(query, params or {}).data()
        from neo4j import Query

        self.check_deadline("a statement")
        # A 0 s timeout means none to the server: at least 1 s.
        timeout = max(1.0, self.deadline - time.monotonic())
        try:
            return self.session.run(Query(query, timeout=timeout), params or {}).data()
        except Exception as e:  # noqa: BLE001 - the server ended it at the deadline, or a real error
            if time.monotonic() >= self.deadline:
                raise TimeoutError(f"a statement not done within the settle limit ({settle_s():.0f} s): {e}") from e
            raise


def dumps(rows: Any) -> str:
    return json.dumps(rows, default=str, separators=(",", ":"))
