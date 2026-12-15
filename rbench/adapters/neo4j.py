"""Neo4j Community 2026.x over Bolt with the official Python driver.

Queries run as Cypher 25 (the server default since 2025.06; prefixed
explicitly where the syntax is Cypher 25 only). Vector and full-text search
use the ``SEARCH`` clause, which replaces the deprecated
``db.index.vector.queryNodes`` / ``db.index.fulltext.queryNodes`` procedures
in 2026.x. Vectors are stored as float32 arrays with
``db.create.setNodeVectorProperty`` (the Community store format cannot hold
the VECTOR type).
"""

from __future__ import annotations

import time

from typing import Any, Optional, Sequence

import numpy as np

from ._cypher import CYPHER_TYPES, BoltCypherAdapter, and_where, clean_type, container_path, csv_props, dumps, ident, lucene_escape, schema_type, where
from .base import FieldDef, Filter, GraphSpec, NotSupported, SchemaDef, SchemaDescription, SchemaFacts, Support, TextCollectionSpec, VectorSeries, settle_s

CONSTRAINTS_DOC = "https://neo4j.com/docs/cypher-manual/current/schema/constraints/create-constraints/"

# SHOW CONSTRAINTS `type` -> fact kind. Neo4j 5 spells node uniqueness
# UNIQUENESS, Cypher 25 / 2025.x NODE_PROPERTY_UNIQUENESS (Relate too).
CONSTRAINT_FACTS = {
    "UNIQUENESS": "unique", "NODE_PROPERTY_UNIQUENESS": "unique",
    "NODE_KEY": "key",
    "NODE_PROPERTY_EXISTENCE": "required",
    "NODE_PROPERTY_TYPE": "type",
}


def _rel_ends(rel: Any) -> Optional[tuple[str, str]]:
    """Endpoint labels of a db.schema.visualization() virtual relationship.
    Record.data() turns a relationship into (start node props, type, end
    node props); a virtual node's one property is `name`, its label."""
    if isinstance(rel, (list, tuple)) and len(rel) == 3 and isinstance(rel[0], dict) and isinstance(rel[2], dict):
        s, e = rel[0].get("name"), rel[2].get("name")
        return (s, e) if s and e else None
    return None


def neo4j_facts(props: list[dict], constraints: list[dict], indexes: list[dict], vis: list[dict]) -> set[tuple]:
    """Canonical facts (SchemaFacts) from the four catalog responses:
    db.schema.nodeTypeProperties() (entities, fields, stored types), SHOW
    CONSTRAINTS (key, unique, required, declared type), SHOW INDEXES (range
    indexes not owned by a constraint) and db.schema.visualization()
    (relationship types with their endpoint labels)."""
    facts: set[tuple] = set()
    for r in props:
        for lab in r.get("nodeLabels") or []:
            facts.add(("entity", lab))
            p = r.get("propertyName")
            if p:
                facts.add(("field", lab, p))
                for t in r.get("propertyTypes") or []:
                    if clean_type(t):
                        facts.add(("type", lab, p, clean_type(t)))
    for c in constraints:
        kind = CONSTRAINT_FACTS.get(str(c.get("type")))
        labels, ps = c.get("labelsOrTypes") or [], c.get("properties") or []
        if kind is None or c.get("entityType") != "NODE" or len(labels) != 1 or len(ps) != 1:
            continue
        lab, p = labels[0], ps[0]
        if kind == "type":
            if clean_type(c.get("propertyType")):
                facts.add(("type", lab, p, clean_type(c.get("propertyType"))))
        else:
            facts.add((kind, lab, p))
    for i in indexes:
        labels, ps = i.get("labelsOrTypes") or [], i.get("properties") or []
        if i.get("type") == "RANGE" and i.get("entityType") == "NODE" and not i.get("owningConstraint") and len(labels) == 1 and len(ps) == 1:
            facts.add(("index", labels[0], ps[0]))
    for row in vis:
        for n in row.get("nodes") or []:
            if isinstance(n, dict) and n.get("name"):
                facts.add(("entity", n["name"]))
        for rel in row.get("relationships") or []:
            ends = _rel_ends(rel)
            if ends:
                facts.add(("relation", *ends))
    return facts


class Neo4jAdapter(BoltCypherAdapter):
    name = "neo4j"
    durability = "A"  # default: the transaction log is flushed to disk on every commit
    filter_strategy = "in-index filter (SEARCH ... WHERE on properties declared WITH [...] in the vector index)"
    text_scoring = "BM25-like (Lucene, Neo4j full-text index)"
    text_analyzers = ("default", "english")  # standard-no-stop-words (server default), english
    schema_method = "db.schema.nodeTypeProperties() (built-in procedure; APOC not installed)"
    json_modelling = "graph: customer node -[:HAS_ORDER]-> order nodes -[:HAS_ITEM]-> item nodes, one UNWIND + nested FOREACH per batch"
    csv_route = "LOAD CSV WITH HEADERS ... CALL { CREATE } IN CONCURRENT TRANSACTIONS OF 10000 ROWS"
    add_field_note = "schemaless: a new property is written directly"
    # Bolt tx_timeout (the driver's Query timeout) overrides db.transaction.timeout,
    # which is unset (no limit) by default.
    TX_TIMEOUT = True
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "graph": Support.BUILTIN,
        "traversal": Support.BUILTIN,
        "traversal.shortest_path": Support.BUILTIN,
        # Schema-first series: Community has property uniqueness constraints
        # only; existence, property type and key constraints are Enterprise
        # Edition (Cypher manual, Create constraints).
        "schema.enforce.type": Support.NOT_SUPPORTED,
        "schema.enforce.required": Support.NOT_SUPPORTED,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
    }
    #: constraint kinds this edition declares (key: NODE KEY; unique; required: IS NOT NULL; type: IS :: T)
    CONSTRAINTS: frozenset[str] = frozenset({"unique"})

    ANALYZERS = {"default": "standard-no-stop-words", "english": "english"}

    DEFAULT_URI = "bolt://127.0.0.1:17687"

    # lifecycle ------------------------------------------------------------------
    noop_route = "RETURN 1 (neo4j driver, Bolt, auto-commit)"

    def server_version(self) -> str:
        rows = self._run("CALL dbms.components() YIELD versions, edition RETURN versions[0] AS v, edition")
        return f"{rows[0]['v']} {rows[0]['edition']}"

    def reset(self) -> None:
        for r in self._run("SHOW CONSTRAINTS YIELD name RETURN name"):
            self._run(f"DROP CONSTRAINT {ident(r['name'])} IF EXISTS")
        for r in self._run("SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name"):
            self._run(f"DROP INDEX {ident(r['name'])} IF EXISTS")
        self._run("MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS")

    # dialect --------------------------------------------------------------------
    def _create_index(self, label: str, prop: str) -> None:
        self._run(f"CREATE INDEX {ident(f'{label}_{prop}')} IF NOT EXISTS FOR (n:{ident(label)}) ON (n.{ident(prop)})")

    def _wait_indexes(self) -> None:
        self._run(f"CALL db.awaitIndexes({int(settle_s())})")

    def _set_vectors_query(self, label: str) -> str:
        v = self.V
        return f"UNWIND $rows AS r CREATE ({v}:{ident(label)}) SET {v} = r.p WITH {v}, r CALL db.create.setNodeVectorProperty({v}, 'embedding', r.v)"

    # vectors --------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # No per-query ef: SEARCH takes the index, the query vector, an optional
        # filter and LIMIT. LIMIT sets how many candidates the HNSW search
        # returns, so the sweep is over that candidate count (top 10 kept).
        sweep = [{"candidates": ef} for ef in ef_sweep]
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw (no quantization)", "hnsw", {"m": 16, "ef_construction": 100, "quantization": "none"}, sweep),
            VectorSeries("hnsw (index defaults: binary quantization, expansion 3.0)", "hnsw", {}, sweep, quantization="binary"),
            # Scalar quantization: the default before 2026.08, still a documented type.
            VectorSeries("hnsw (scalar quantization, expansion 1.5)", "hnsw", {"m": 16, "ef_construction": 100, "quantization": "scalar"}, sweep, quantization="int8"),
        ]

    def _vindex(self, label: str) -> str:
        return f"{label}_embedding"

    def _create_vector_index(self, label: str, dims: int, metric: str, build: dict[str, Any], filter_fields: Sequence[str] = ()) -> None:
        cfg = [f"`vector.dimensions`: {int(dims)}", f"`vector.similarity_function`: '{'euclidean' if metric == 'l2' else 'cosine'}'"]
        if "m" in build:
            cfg.append(f"`vector.hnsw.m`: {int(build['m'])}")
        if "ef_construction" in build:
            cfg.append(f"`vector.hnsw.ef_construction`: {int(build['ef_construction'])}")
        if "quantization" in build:
            cfg.append(f"`vector.quantization.type`: '{build['quantization']}'")
        with_ = (" WITH [" + ", ".join(f"n.{ident(f)}" for f in filter_fields) + "]") if filter_fields else ""
        self._run(
            f"CREATE VECTOR INDEX {ident(self._vindex(label))} IF NOT EXISTS FOR (n:{ident(label)}) ON n.embedding{with_} "
            f"OPTIONS {{indexConfig: {{{', '.join(cfg)}}}}}"
        )

    def _ann(self, label: str, vector: Sequence[float], k: int, candidates: int, filter: Optional[Filter]) -> list[tuple[int, float]]:
        v = self.V
        pred, params = where(filter, v)
        # The driver's VECTOR type: packed float32 over Bolt 6, accepted as the
        # SEARCH query vector from 2025.10 (driver API "Vector", Cypher manual
        # SEARCH clause). Stored embeddings stay LIST<FLOAT>: Community cannot
        # store VECTOR properties. CHARTER §12.
        from neo4j.vector import Vector

        params["q"] = Vector(np.asarray(vector, dtype=np.float32))
        inner = f"WHERE {pred} " if pred else ""
        rows = self._run(
            f"CYPHER 25 MATCH ({v}:{ident(label)}) SEARCH {v} IN (VECTOR INDEX {ident(self._vindex(label))} FOR $q {inner}LIMIT {int(candidates)}) "
            f"SCORE AS score RETURN {v}.doc_id AS id, score ORDER BY score DESC LIMIT {int(k)}",
            params,
        )
        return [(int(r["id"]), float(r["score"])) for r in rows]

    def _exact(self, label: str, vector: Sequence[float], k: int, filter: Optional[Filter], metric: str) -> list[int]:
        v = self.V
        pred, params = where(filter, v)
        params["q"] = [float(x) for x in vector]
        fn = "vector.similarity.euclidean" if metric == "l2" else "vector.similarity.cosine"
        rows = self._run(
            f"MATCH ({v}:{ident(label)}) {and_where(pred)} WITH {v}, {fn}({v}.embedding, $q) AS s ORDER BY s DESC LIMIT {int(k)} RETURN {v}.doc_id AS id",
            params,
        )
        return [int(r["id"]) for r in rows]

    # text -----------------------------------------------------------------------
    def _create_text_index(self, spec: TextCollectionSpec) -> None:
        analyzer = self.ANALYZERS.get(spec.analyzer)
        if analyzer is None:
            raise NotSupported(f"{spec.analyzer} analyzer")
        self._run(
            f"CREATE FULLTEXT INDEX {ident(spec.name + '_text')} IF NOT EXISTS FOR (n:{ident(spec.name)}) ON EACH [n.title, n.body] "
            f"OPTIONS {{indexConfig: {{`fulltext.analyzer`: '{analyzer}'}}}}"
        )

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        v = self.V
        rows = self._run(
            f"CYPHER 25 MATCH ({v}:{ident(spec.name)}) SEARCH {v} IN (FULLTEXT INDEX {ident(spec.name + '_text')} FOR $q LIMIT {int(k)}) "
            f"SCORE AS score RETURN {v}.doc_id AS id, score",
            {"q": self._fulltext_query(query)},
        )
        return [(int(r["id"]), float(r["score"])) for r in rows]

    def _fulltext_query(self, query: str) -> str:
        return lucene_escape(query)

    # schema ---------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        rows = self._run("CALL db.schema.nodeTypeProperties()")
        labels: dict[str, dict[str, set[str]]] = {}
        for r in rows:
            for lab in r.get("nodeLabels") or []:
                fields = labels.setdefault(lab, {})
                if r.get("propertyName"):
                    fields.setdefault(r["propertyName"], set()).update(schema_type(t) for t in (r.get("propertyTypes") or []))
        raw = dumps(rows)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=1, raw_sample=raw)

    # schema-first (schema area, series 2-6) ---------------------------------------
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        for rule in enforce:
            if rule not in self.CONSTRAINTS:
                raise NotSupported(f"{rule} constraint: property existence and property type constraints are Enterprise Edition only ({CONSTRAINTS_DOC})")
        self._remember_schema(schema)
        for e in schema.entities:
            for f in e.fields:
                self._declare_field(e.name, f, key=f.name == e.key)
            for p in e.indexes:
                self._create_index(e.name, p)
        self._wait_indexes()

    def _constraint_names(self, entity: str, field: str) -> dict[str, str]:
        return {k: f"{entity}_{field}_{k}" for k in ("key", "unique", "required", "type")}

    def _declare_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        names = self._constraint_names(entity, f.name)
        n = f"(n:{ident(entity)})"
        p = f"n.{ident(f.name)}"
        stmts = []
        if key and "key" in self.CONSTRAINTS:
            stmts.append(f"CREATE CONSTRAINT {ident(names['key'])} IF NOT EXISTS FOR {n} REQUIRE ({p}) IS NODE KEY")
        elif key or f.unique:
            # The identifying property of a node in Community: a uniqueness
            # constraint, backed by a range index of the same name.
            stmts.append(f"CREATE CONSTRAINT {ident(names['unique'])} IF NOT EXISTS FOR {n} REQUIRE {p} IS UNIQUE")
        if f.required and not (key and "key" in self.CONSTRAINTS) and "required" in self.CONSTRAINTS:
            stmts.append(f"CREATE CONSTRAINT {ident(names['required'])} IF NOT EXISTS FOR {n} REQUIRE {p} IS NOT NULL")
        if "type" in self.CONSTRAINTS:
            stmts.append(f"CREATE CONSTRAINT {ident(names['type'])} IF NOT EXISTS FOR {n} REQUIRE {p} IS :: {CYPHER_TYPES[f.type]}")
        for q in stmts:
            self._run(q)

    def _drop_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        for name in self._constraint_names(entity, f.name).values():
            self._run(f"DROP CONSTRAINT {ident(name)} IF EXISTS")

    def _rejected(self, e: Exception) -> bool:
        # Every constraint violation is Neo.ClientError.Schema.ConstraintValidationFailed
        # (the driver's ConstraintError; GQLSTATUS 22N79 for uniqueness).
        from neo4j.exceptions import ConstraintError

        return isinstance(e, ConstraintError) or "ConstraintValidationFailed" in str(getattr(e, "code", "") or "")

    def _backfill(self, entity: str, pred: str, assign: str, params: Optional[dict[str, Any]] = None) -> Support:
        # One statement: CALL subqueries in transactions commit every
        # BACKFILL_BATCH rows on the server (Cypher manual, CALL subqueries in
        # transactions), so the change is one server-side command.
        v = self.V
        self._run(f"MATCH ({v}:{ident(entity)}) WHERE {pred} CALL ({v}) {{ SET {assign} }} IN TRANSACTIONS OF {int(self.BACKFILL_BATCH)} ROWS", params)
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        support = super().add_required_field(entity, field)
        # Community fills the field on every node but cannot require it of
        # later writes (existence constraints are Enterprise only).
        return support if "required" in self.CONSTRAINTS else Support.EMULATED

    def index_usable(self, entity: str, field: str) -> bool:
        # A new index is POPULATING in the background and serves queries once ONLINE (Cypher manual, Create indexes).
        rows = self._run("SHOW INDEXES YIELD name, state, failureMessage WHERE name = $n RETURN state, failureMessage", {"n": f"{entity}_{field}"})
        if rows and rows[0]["state"] == "FAILED":
            raise RuntimeError(f"index {entity}_{field} failed: {rows[0].get('failureMessage')}")
        return bool(rows) and rows[0]["state"] == "ONLINE"

    def describe_clean(self) -> SchemaFacts:
        props = self._run("CALL db.schema.nodeTypeProperties()")
        constraints = self._run("SHOW CONSTRAINTS")
        indexes = self._run("SHOW INDEXES")
        vis = self._run("CALL db.schema.visualization()")
        raw = dumps({"nodeTypeProperties": props, "constraints": constraints, "indexes": indexes, "visualization": vis})
        return SchemaFacts(facts=neo4j_facts(props, constraints, indexes, vis), raw_bytes=len(raw.encode()), round_trips=4, raw_sample=raw)

    # write path -----------------------------------------------------------------
    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        # CALL subqueries in transactions: "IN [n] CONCURRENT TRANSACTIONS" runs
        # the batches in parallel and is "particularly suitable for importing
        # data without dependencies"; n is left to the server (a default based
        # on the available CPU cores). Works in Community; each batch still
        # commits with the default log flush (class A). See TUNING.md.
        url = "file:///" + container_path(path)
        before = self.count(table)
        self._run(
            f"LOAD CSV WITH HEADERS FROM $url AS r CALL (r) {{ CREATE (:{ident(table)} {csv_props(columns)}) }} IN CONCURRENT TRANSACTIONS OF 10000 ROWS",
            {"url": url},
        )
        return self.count(table) - before

    # graph ----------------------------------------------------------------------
    def shortest_path_len(self, spec: GraphSpec, a: int, b: int, max_hops: int = 6) -> Optional[int]:
        if a == b:
            return 0
        label, rel = ident(spec.node_label), ident(spec.edge_type)
        rows = self._run(
            f"MATCH p = SHORTEST 1 (s:{label} {{node_id: $a}})-[:{rel}]-{{1,{int(max_hops)}}}(t:{label} {{node_id: $b}}) RETURN length(p) AS d",
            {"a": int(a), "b": int(b)},
        )
        return int(rows[0]["d"]) if rows else None
