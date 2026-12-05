"""Memgraph 3.x over Bolt with the neo4j Python driver.

Memgraph keeps the graph in memory (IN_MEMORY_TRANSACTIONAL, the default
storage mode) with a write-ahead log and periodic snapshots. Vector search is
its built-in vector index (``vector_search.search``), text search its built-in
Tantivy text index (``text_search.search_all``, no experimental flag since
3.6), traversals its native breadth-first expansion (``*BFS``) and schema
introspection ``SHOW SCHEMA INFO`` (needs ``--schema-info-enabled``).
"""

from __future__ import annotations

import json
import os
import re
import threading
from typing import Any, Optional, Sequence

from ._cypher import CYPHER_TYPES, BoltCypherAdapter, and_where, clean_type, container_path, csv_props, ident, lucene_escape, schema_type, where
from .base import FieldDef, Filter, GraphSpec, NotSupported, SchemaDef, SchemaDescription, SchemaFacts, Support, TextCollectionSpec, VectorSeries

ANALYTICAL = "analytical"  # write route: bulk import in IN_MEMORY_ANALYTICAL, then back to transactional


# Memgraph upper-cases the words and/or/not in any case before Tantivy parses
# the query (ToLowerCasePreservingBooleanOperators in text_index_utils.cpp), so
# "does not reduce" would exclude every document containing "reduce". Written
# as one-word phrases they stay plain terms (Tantivy QueryParser syntax).
OPERATORS = {"and", "or", "not"}


def quote_operators(q: str) -> str:
    return " ".join(f'"{w}"' if w.lower() in OPERATORS else w for w in q.split())


# Constraint violations (fundamentals/constraints): "Unable to commit due to
# unique constraint violation on :Label(prop)", "... existence constraint
# violation ...", "IS TYPED INTEGER violation on Label(prop)". Memgraph
# returns one error code for every query failure, so the message decides.
DDL_TYPE = {"BOOL": "BOOLEAN"}  # SHOW CONSTRAINT INFO name -> IS TYPED keyword
VIOLATION = re.compile(r"constraint violation|IS TYPED \w+ violation", re.IGNORECASE)


def _props(v: Any) -> list[str]:
    if v is None:
        return []
    # A list, or one string ("name, address" in the documented SHOW CONSTRAINT INFO tables).
    return [str(x) for x in v] if isinstance(v, (list, tuple)) else [x.strip() for x in str(v).split(",")]


def memgraph_facts(info: dict) -> set[tuple]:
    """Canonical facts (SchemaFacts) from one SHOW SCHEMA INFO response:
    nodes (labels, properties, stored types), edges (type with start and end
    labels), node_constraints (unique, existence, data_type) and node_indexes.
    Memgraph has no primary key: the identifying property is a unique,
    existence and data-type constrained property like any other. A
    label+property index on a property under a uniqueness constraint is the
    lookup index that property needs (Memgraph's uniqueness constraints are
    not index-backed) and is reported with the constraint, not as a secondary
    index."""
    facts: set[tuple] = set()
    for node in info.get("nodes", []):
        for lab in node.get("labels", []):
            facts.add(("entity", lab))
            for p in node.get("properties", []):
                facts.add(("field", lab, p["key"]))
                for t in p.get("types", []):
                    if clean_type(t.get("type")):
                        facts.add(("type", lab, p["key"], clean_type(t["type"])))
    for edge in info.get("edges", []):
        for s in edge.get("start_node_labels", []):
            for e in edge.get("end_node_labels", []):
                facts.add(("relation", s, e))
    unique: set[tuple[str, str]] = set()
    for c in info.get("node_constraints", []):
        labels, ps = _props(c.get("labels")), _props(c.get("properties"))
        if len(labels) != 1 or len(ps) != 1:
            continue
        kind = str(c.get("type", "")).lower()
        if kind == "unique":
            facts.add(("unique", labels[0], ps[0]))
            unique.add((labels[0], ps[0]))
        elif kind in ("existence", "exists"):
            facts.add(("required", labels[0], ps[0]))
        elif kind == "data_type" and clean_type(c.get("data_type")):
            facts.add(("type", labels[0], ps[0], clean_type(c["data_type"])))
    for i in info.get("node_indexes", []):
        labels, ps = _props(i.get("labels")), _props(i.get("properties"))
        if i.get("type") == "label+property" and len(labels) == 1 and len(ps) == 1 and (labels[0], ps[0]) not in unique:
            facts.add(("index", labels[0], ps[0]))
    return facts


class MemgraphAdapter(BoltCypherAdapter):
    name = "memgraph"
    durability = "C"  # in-memory; default WAL fsync every 100,000 transactions, snapshots every 300 s
    filter_strategy = "post-filter (vector_search.search returns N candidates, then WHERE)"
    text_scoring = "BM25 (Tantivy text index)"
    text_analyzers = ("default",)  # Tantivy default tokenizer: lowercase, no stemming; no analyzer options
    schema_method = "SHOW SCHEMA INFO (run-time schema tracking, --schema-info-enabled)"
    json_modelling = "graph: customer node -[:HAS_ORDER]-> order nodes -[:HAS_ITEM]-> item nodes, one UNWIND + nested FOREACH per batch"
    csv_route = "USING PERIODIC COMMIT 10000 LOAD CSV ... WITH HEADER"
    add_field_note = "schemaless: a new property is written directly"
    #: set by the write area for a route from write_routes(); None = the default route
    write_route: Optional[str] = None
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
        # Schema-first series: existence, uniqueness and data type
        # (IS TYPED) constraints (fundamentals/constraints).
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
    }

    DEFAULT_URI = "bolt://127.0.0.1:17688"
    DEFAULT_USER = "memgraph"
    METRICS = {"cosine": "cos", "l2": "l2sq"}

    noop_route = "RETURN 1 (neo4j driver, Bolt, auto-commit)"

    def server_version(self) -> str:
        return str(self._run("SHOW VERSION")[0]["version"])

    def reset(self) -> None:
        # Delete first, then drop indexes: dropping a populated vector index
        # moves every vector back into the property store.
        self._run("MATCH (n) DETACH DELETE n")
        for r in self._run("SHOW CONSTRAINT INFO"):
            self._run(self._constraint_ddl("DROP", str(r.get("constraint type", "")), r["label"], _props(r.get("properties")), r.get("data_type")))
        for r in self._run("SHOW VECTOR INDEX INFO"):
            self._run(f"DROP VECTOR INDEX {ident(r['index_name'])}")
        for r in self._run("SHOW INDEX INFO"):
            kind = r.get("index type", "")
            m = re.match(r"label_text \(name: (.+)\)", kind)
            if m:
                self._run(f"DROP TEXT INDEX {ident(m.group(1))}")
            elif kind == "label+property":
                props = r["property"] if isinstance(r["property"], list) else [r["property"]]
                self._run(f"DROP INDEX ON :{ident(r['label'])}({', '.join(ident(p) for p in props)})")
            elif kind == "label":
                self._run(f"DROP INDEX ON :{ident(r['label'])}")
        self._run("FREE MEMORY")

    # dialect --------------------------------------------------------------------
    def _create_index(self, label: str, prop: str) -> None:
        self._run(f"CREATE INDEX ON :{ident(label)}({ident(prop)})")

    # schema-first (schema area, series 2-6) ---------------------------------------
    @staticmethod
    def _constraint_ddl(verb: str, kind: str, label: str, props: list[str], data_type: Any = None) -> str:
        """CREATE / DROP CONSTRAINT for a kind as SHOW CONSTRAINT INFO names it
        (exists | unique | data_type; fundamentals/constraints)."""
        n = f"(n:{ident(label)})"
        if kind in ("exists", "existence"):
            return f"{verb} CONSTRAINT ON {n} ASSERT EXISTS (n.{ident(props[0])})"
        if kind == "unique":
            return f"{verb} CONSTRAINT ON {n} ASSERT {', '.join(f'n.{ident(p)}' for p in props)} IS UNIQUE"
        if kind == "data_type":
            # SHOW CONSTRAINT INFO reports a boolean type constraint as BOOL,
            # but the DDL keyword is BOOLEAN (Memgraph 3.14), so names read
            # back are mapped before a DROP.
            t = str(data_type).upper()
            return f"{verb} CONSTRAINT ON {n} ASSERT n.{ident(props[0])} IS TYPED {DDL_TYPE.get(t, t)}"
        raise ValueError(f"unknown constraint type {kind!r}")

    def _field_ddl(self, verb: str, entity: str, f: FieldDef, key: bool) -> list[str]:
        out = []
        if key or f.unique:
            out.append(self._constraint_ddl(verb, "unique", entity, [f.name]))
        if key or f.required:
            out.append(self._constraint_ddl(verb, "exists", entity, [f.name]))
        out.append(self._constraint_ddl(verb, "data_type", entity, [f.name], CYPHER_TYPES[f.type]))
        return out

    def create_schema(self, schema: SchemaDef, enforce=()) -> None:
        # Every rule has a constraint: nothing in `enforce` is refused.
        self._remember_schema(schema)
        for e in schema.entities:
            for f in e.fields:
                self._declare_field(e.name, f, key=f.name == e.key)
            # Point reads and relationship creation look nodes up by key; a
            # uniqueness constraint is not an index.
            self._create_index(e.name, e.key)
            for p in e.indexes:
                self._create_index(e.name, p)

    def _declare_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        for q in self._field_ddl("CREATE", entity, f, key):
            self._run(q)

    def _drop_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        for q in self._field_ddl("DROP", entity, f, key):
            try:
                self._run(q)
            except Exception:  # noqa: BLE001 - not declared (a refused CREATE)
                pass

    def _rejected(self, e: Exception) -> bool:
        return bool(VIOLATION.search(str(e)))

    def _backfill(self, entity, pred, assign, params=None) -> Support:
        # One statement in periodic execution: USING PERIODIC COMMIT commits
        # every BACKFILL_BATCH rows (querying/read-and-modify-data).
        v = self.V
        self._run(f"USING PERIODIC COMMIT {int(self.BACKFILL_BATCH)} MATCH ({v}:{ident(entity)}) WHERE {pred} SET {assign}", params)
        return Support.BUILTIN

    def _not_type(self, expr: str, t: str) -> str:
        # The conversion is idempotent (toString of a string), so every
        # stored value goes through the one statement.
        return "true"

    def index_usable(self, entity: str, field: str) -> bool:
        # The planner uses an index only once it is populated (concurrent
        # index creation, ADRs/004): usable when the plan scans by it.
        rows = self._run(f"EXPLAIN MATCH (n:{ident(entity)}) WHERE n.{ident(field)} = $v RETURN n", {"v": ""})
        return any("ScanAllByLabelPropert" in str(v) for r in rows for v in r.values())

    def describe_clean(self) -> SchemaFacts:
        rows = self._run("SHOW SCHEMA INFO")
        raw = rows[0]["schema"] if rows else "{}"
        info = json.loads(raw) if isinstance(raw, str) else raw
        text = raw if isinstance(raw, str) else json.dumps(raw)
        return SchemaFacts(facts=memgraph_facts(info), raw_bytes=len(text.encode()), round_trips=1, raw_sample=text)

    # vectors --------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # The vector index exposes no HNSW build or search parameters
        # (querying/vector-search); the only search-breadth control is the
        # number of candidates asked of vector_search.search, swept here
        # (top 10 kept).
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw (index defaults, f32)", "hnsw", {}, [{"candidates": ef} for ef in ef_sweep]),
            # scalar_kind is the index's only documented compression option.
            VectorSeries("hnsw (scalar_kind f16)", "hnsw", {"scalar_kind": "f16"}, [{"candidates": ef} for ef in ef_sweep], quantization="f16"),
        ]

    def _vindex(self, label: str) -> str:
        return f"{label}_embedding"

    def _create_vector_index(self, label: str, dims: int, metric: str, build: dict[str, Any], filter_fields: Sequence[str] = ()) -> None:
        # Created after the load, sized to the loaded vectors (capacity is a
        # minimum; the index grows by resize_coefficient when full).
        n = self.count(label)
        config = {"dimension": int(dims), "capacity": max(64, n), "metric": self.METRICS[metric]}
        if build.get("scalar_kind"):
            config["scalar_kind"] = build["scalar_kind"]
        self._run(f"CREATE VECTOR INDEX {ident(self._vindex(label))} ON :{ident(label)}(embedding) WITH CONFIG $config", {"config": config})

    def _ann(self, label: str, vector: Sequence[float], k: int, candidates: int, filter: Optional[Filter]) -> list[tuple[int, float]]:
        pred, params = where(filter, "node")
        params.update(q=[float(x) for x in vector], c=int(candidates))
        rows = self._run(
            f"CALL vector_search.search('{self._vindex(label)}', $c, $q) YIELD node, similarity "
            f"WITH node, similarity {and_where(pred)} RETURN node.doc_id AS id, similarity ORDER BY similarity DESC LIMIT {int(k)}",
            params,
        )
        return [(int(r["id"]), float(r["similarity"])) for r in rows]

    def _exact(self, label: str, vector: Sequence[float], k: int, filter: Optional[Filter], metric: str) -> list[int]:
        if metric != "cosine":
            raise NotSupported(f"exact {metric} search (only vector_search.cosine_similarity is documented)")
        v = self.V
        pred, params = where(filter, v)
        params["q"] = [float(x) for x in vector]
        rows = self._run(
            f"MATCH ({v}:{ident(label)}) {and_where(pred)} WITH {v}, vector_search.cosine_similarity({v}.embedding, $q) AS s "
            f"ORDER BY s DESC LIMIT {int(k)} RETURN {v}.doc_id AS id",
            params,
        )
        return [int(r["id"]) for r in rows]

    # text -----------------------------------------------------------------------
    def _create_text_index(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer != "default":
            raise NotSupported(f"{spec.analyzer} analyzer")
        self._run(f"CREATE TEXT INDEX {ident(spec.name + '_text')} ON :{ident(spec.name)}(title, body)")

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        rows = self._run(
            f"CALL text_search.search_all('{spec.name}_text', $q, {{limit: {int(k)}}}) YIELD node, score "
            f"RETURN node.doc_id AS id, score ORDER BY score DESC LIMIT {int(k)}",
            {"q": quote_operators(lucene_escape(query))},
        )
        return [(int(r["id"]), float(r["score"])) for r in rows]

    # schema ---------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        rows = self._run("SHOW SCHEMA INFO")
        raw = rows[0]["schema"] if rows else "{}"
        info = json.loads(raw) if isinstance(raw, str) else raw
        labels: dict[str, dict[str, set[str]]] = {}
        for node in info.get("nodes", []):
            for lab in node.get("labels", []):
                fields = labels.setdefault(lab, {})
                for p in node.get("properties", []):
                    fields.setdefault(p["key"], set()).update(schema_type(t["type"]) for t in p.get("types", []))
        text = raw if isinstance(raw, str) else json.dumps(raw)
        return SchemaDescription(labels=labels, raw_bytes=len(text.encode()), round_trips=1, raw_sample=text)

    # write path -----------------------------------------------------------------
    def write_routes(self) -> list[dict[str, Any]]:
        # Import guide (data-migration/best-practices): "To speed up import, use
        # IN_MEMORY_ANALYTICAL storage mode", and LOAD CSV "best performs when run
        # in batches in parallel" in that mode. Switching back to transactional
        # writes a snapshot synchronously (fundamentals/storage-memory-usage); the
        # switch back is inside the timed load. Class C either way. See TUNING.md.
        return [{"label": "IN_MEMORY_ANALYTICAL import", "route": ANALYTICAL, "csv": True}]

    def _analytical(self, load) -> int:
        self._run("STORAGE MODE IN_MEMORY_ANALYTICAL")
        try:
            return load()
        finally:
            self._run("STORAGE MODE IN_MEMORY_TRANSACTIONAL")

    def ingest_json(self, label: str, docs, batch_size: int) -> int:
        if self.write_route == ANALYTICAL:
            return self._analytical(lambda: super(MemgraphAdapter, self).ingest_json(label, docs, batch_size))
        return super().ingest_json(label, docs, batch_size)

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        if self.write_route == ANALYTICAL:
            return self._analytical(lambda: self._parallel_csv(table, path, columns))
        before = self.count(table)
        self._run(
            f"USING PERIODIC COMMIT 10000 LOAD CSV FROM $path WITH HEADER AS r CREATE (:{ident(table)} {csv_props(columns)})",
            {"path": "/bench-data/" + container_path(path)},
        )
        return self.count(table) - before

    def _parallel_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        """The guide's parallel import: the file split into one part per Bolt
        worker (DB_CPUS), one LOAD CSV per part on its own session, all at once.
        Splitting the file is part of the timed load."""
        parts = max(1, int(os.environ.get("DB_CPUS", "8")))
        with open(path, encoding="utf-8") as fh:
            header, lines = fh.readline(), fh.readlines()
        names = []
        for i in range(parts):
            chunk = lines[i::parts]
            if not chunk:
                continue
            name = f"{path}.mg-part{i}.csv"
            with open(name, "w", encoding="utf-8") as out:
                out.write(header)
                out.writelines(chunk)
            names.append(name)
        query = f"LOAD CSV FROM $path WITH HEADER AS r CREATE (:{ident(table)} {csv_props(columns)})"
        errors: list[BaseException] = []

        def load(name: str) -> None:
            try:
                with self.driver.session() as s:
                    s.run(query, {"path": "/bench-data/" + container_path(name)}).consume()
            except BaseException as e:  # noqa: BLE001
                errors.append(e)

        before = self.count(table)
        try:
            threads = [threading.Thread(target=load, args=(n,)) for n in names]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        finally:
            for n in names:
                os.remove(n)
        if errors:
            raise errors[0]
        return self.count(table) - before

    # graph ----------------------------------------------------------------------
    def _neighbour_pattern(self, spec: GraphSpec, hops: int) -> str:
        # Breadth-first expansion: each reachable node once, at its shortest depth.
        return f"-[:{ident(spec.edge_type)} *BFS 1..{int(hops)}]-"

    def shortest_path_len(self, spec: GraphSpec, a: int, b: int, max_hops: int = 6) -> Optional[int]:
        if a == b:
            return 0
        label, rel = ident(spec.node_label), ident(spec.edge_type)
        rows = self._run(
            f"MATCH p = (s:{label} {{node_id: $a}})-[:{rel} *BFS ..{int(max_hops)}]-(t:{label} {{node_id: $b}}) RETURN size(p) AS d",
            {"a": int(a), "b": int(b)},
        )
        return int(rows[0]["d"]) if rows else None
