"""FalkorDB 6.x (Rust engine) over the Redis protocol with the official
``falkordb`` client.

All suite data lives in one graph key. Vectors are stored with ``vecf32()``
and searched with the built-in HNSW index (``db.idx.vector.queryNodes``);
full-text search is the RediSearch-based full-text index, created with
``CREATE FULLTEXT INDEX ... OPTIONS`` (the procedure form is a no-op on 6.0)
and queried with ``db.idx.fulltext.queryNodes`` (TF-IDF scoring). CSV bulk
has two routes: ``LOAD CSV`` and the vendor's bulk loader
(``falkordb-bulk-insert``, the ``GRAPH.BULK`` endpoint). Undirected shortest
paths use ``shortestPath()`` (bidirectional BFS on 6.0).
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import time
from typing import Any, Optional, Sequence

from ._cypher import CypherAdapter, and_where, clean_type, container_path, csv_props, dumps, ident, schema_type, where
from .base import FieldDef, Filter, GraphSpec, NotSupported, SchemaDef, SchemaDescription, SchemaFacts, Support, TextCollectionSpec, VectorSeries, settle_s

CONSTRAINT_DOC = "https://docs.falkordb.com/commands/graph.constraint-create.html"
# typeOf() names (graph/src/runtime/value.rs, v6.0.4).
TYPE_NAMES = {"int": "Integer", "float": "Float", "str": "String", "bool": "Boolean"}


def falkordb_facts(labels: list[dict], constraints: list[dict], indexes: list[dict], fields: list[dict], rels: list[dict]) -> set[tuple]:
    """Canonical facts (SchemaFacts) from db.labels(), db.constraints()
    (UNIQUE, MANDATORY), db.indexes() (RANGE fields) and two Cypher scans,
    since no procedure reports per-label properties or relationship
    endpoints: label/key/typeOf rows and distinct (source labels, type,
    target labels) rows. FalkorDB has no primary key, and a UNIQUE constraint
    needs an exact-match index first, so a range index on a uniquely
    constrained property is reported with the constraint, not as a
    secondary index."""
    facts: set[tuple] = {("entity", r["label"]) for r in labels}
    for r in fields:
        facts |= {("entity", r["label"]), ("field", r["label"], r["key"])}
        facts |= {("type", r["label"], r["key"], clean_type(t)) for t in r.get("types") or [] if clean_type(t)}
    for r in rels:
        facts |= {("relation", s, t) for s in r.get("src") or [] for t in r.get("dst") or []}
    unique = set()
    for c in constraints:
        ps = c.get("properties") or []
        if c.get("entitytype") != "NODE" or len(ps) != 1 or c.get("status") != "OPERATIONAL":
            continue
        if c.get("type") == "UNIQUE":
            facts.add(("unique", c["label"], ps[0]))
            unique.add((c["label"], ps[0]))
        elif c.get("type") == "MANDATORY":
            facts.add(("required", c["label"], ps[0]))
    for i in indexes:
        if i.get("entitytype") != "NODE":
            continue
        types = i.get("types") or {}
        for p in i.get("properties") or []:
            if "RANGE" in (types.get(p) or []) and (i["label"], p) not in unique:
                facts.add(("index", i["label"], p))
    return facts


# RediSearch's default English stop-word list (src/stopwords.h in FalkorDB's
# RediSearch fork). FalkorDB passes an empty list unless the index sets one.
STOPWORDS = [
    "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for",
    "if", "in", "into", "it", "no", "not", "of", "on", "or", "such", "that", "their",
    "then", "there", "these", "they", "this", "to", "was", "will", "with",
]  # fmt: skip


def redisearch_query(text: str) -> str:
    """Natural-language query -> RediSearch optional terms (``~a ~b ~c``):
    any term matches and documents with more of them rank higher, like the
    BM25 match query of every other system here. Space-separated terms would
    intersect (all must match); a union ``a|b|c`` also matches any term, but
    TF-IDF divides by the distance between matched terms, so documents that
    match more of a sentence-long query rank lower (probes/falkordb-text-query.py).
    Punctuation is dropped (it is query syntax in RediSearch)."""
    return " ".join("~" + w for w in re.findall(r"[A-Za-z0-9]+", text))


def bulk_insert_exe() -> str:
    """The falkordb-bulk-insert entry point: next to the harness' Python
    (``falkordb-bulk-loader`` installed in the same environment), else on PATH."""
    exe = shutil.which("falkordb-bulk-insert", path=os.path.dirname(sys.executable)) or shutil.which("falkordb-bulk-insert")
    if not exe:
        raise RuntimeError("falkordb-bulk-insert not found: pip install falkordb-bulk-loader")
    return exe


class FalkorDBAdapter(CypherAdapter):
    name = "falkordb"
    durability = "B"  # AOF appendfsync everysec (vendor's balanced production profile): up to 1 s of writes
    filter_strategy = "post-filter (db.idx.vector.queryNodes returns N candidates, then WHERE)"
    text_scoring = "TF-IDF (RediSearch default scorer; FalkorDB exposes no scorer option)"
    text_analyzers = ("default", "english")  # default = language 'english' (stemming + RediSearch stop words)
    schema_method = "Cypher scan: labels(n), keys(n), typeOf(n[k]) (db.labels/db.propertyKeys give no per-label fields or types)"
    json_modelling = "graph: customer node -[:HAS_ORDER]-> order nodes -[:HAS_ITEM]-> item nodes, one UNWIND + nested FOREACH per batch"
    csv_route = "LOAD CSV WITH HEADERS FROM 'file://…' (IMPORT_FOLDER)"
    bulk_loader_route = "falkordb-bulk-insert (GRAPH.BULK, binary batches; types inferred from the CSV)"
    add_field_note = "schemaless: a new property is written directly"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.EMULATED,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "graph": Support.BUILTIN,
        "traversal": Support.BUILTIN,
        "traversal.shortest_path": Support.BUILTIN,
        # Schema-first series: GRAPH.CONSTRAINT has MANDATORY and UNIQUE
        # only; there is no property type constraint.
        "schema.enforce.type": Support.NOT_SUPPORTED,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.EMULATED,
        "schema.index": Support.BUILTIN,
    }

    GRAPH = "rbench"

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.db = None
        self.graph = None

    # lifecycle ------------------------------------------------------------------
    def connect(self) -> None:
        from falkordb import FalkorDB

        self.db = FalkorDB(
            host=self.endpoint.get("host", "127.0.0.1"),
            port=int(self.endpoint.get("port", 16379)),
            password=self.endpoint.get("password", "rbench-password"),
        )
        self.graph = self.db.select_graph(self.endpoint.get("graph", self.GRAPH))
        self._wait_connect()

    def close(self) -> None:
        if self.db is not None:
            try:
                self.db.connection.close()
            except Exception:  # noqa: BLE001
                pass

    def _run(self, query: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        assert self.graph is not None
        res = self.graph.query(query, params or None)
        names = [h[1] for h in (res.header or [])]
        return [dict(zip(names, row)) for row in res.result_set]

    noop_route = "RETURN 1 (falkordb client, GRAPH.QUERY over RESP)"

    def server_version(self) -> str:
        assert self.db is not None
        for m in self.db.connection.module_list():
            name = m.get(b"name", m.get("name"))
            if name in (b"graph", "graph"):
                v = int(m.get(b"ver", m.get("ver")))
                return f"{v // 10000}.{v // 100 % 100}.{v % 100}"
        return "unknown"

    def reset(self) -> None:
        # Deleting the graph key drops its nodes, edges and every index on it.
        assert self.graph is not None
        try:
            self.graph.delete()
        except Exception as e:  # noqa: BLE001 - nothing to delete yet
            if "empty key" not in str(e).lower() and "invalid graph" not in str(e).lower() and "no such" not in str(e).lower():
                raise

    # dialect --------------------------------------------------------------------
    def _create_index(self, label: str, prop: str) -> None:
        self._run(f"CREATE INDEX FOR (n:{ident(label)}) ON (n.{ident(prop)})")

    def _vec_value(self, expr: str) -> str:
        return f"vecf32({expr})"

    def _wait_indexes(self, timeout: float | None = None) -> None:
        timeout = timeout or settle_s()
        t0 = time.monotonic()
        while True:
            rows = self._run("CALL db.indexes() YIELD status RETURN status")
            if all(r["status"] == "OPERATIONAL" for r in rows):
                return
            if time.monotonic() - t0 > timeout:
                raise TimeoutError("indexes not operational")
            time.sleep(0.05)

    # schema-first (schema area, series 2-6) ---------------------------------------
    def _constraint(self, verb: str, kind: str, label: str, prop: str) -> None:
        """GRAPH.CONSTRAINT CREATE|DROP <graph> MANDATORY|UNIQUE NODE <label> PROPERTIES 1 <prop>."""
        assert self.db is not None
        self.db.connection.execute_command("GRAPH.CONSTRAINT", verb, self.endpoint.get("graph", self.GRAPH), kind, "NODE", label, "PROPERTIES", 1, prop)

    def _wait_constraints(self, timeout: float | None = None) -> None:
        """Constraints are created asynchronously (the command replies PENDING):
        wait until db.constraints() shows none UNDER CONSTRUCTION; FAILED means
        stored data violates one, and it is not enforced."""
        timeout = timeout or settle_s()
        t0 = time.monotonic()
        while True:
            rows = self._run("CALL db.constraints() YIELD type, label, properties, status RETURN type, label, properties, status")
            failed = [r for r in rows if r["status"] == "FAILED"]
            if failed:
                raise RuntimeError(f"constraint failed over stored data: {failed}")
            if all(r["status"] == "OPERATIONAL" for r in rows):
                return
            if time.monotonic() - t0 > timeout:
                raise TimeoutError("constraints not operational")
            time.sleep(0.05)

    def _field_constraints(self, f: FieldDef, key: bool) -> list[str]:
        return (["UNIQUE"] if key or f.unique else []) + (["MANDATORY"] if key or f.required else [])

    def create_schema(self, schema: SchemaDef, enforce=()) -> None:
        if "type" in enforce:
            raise NotSupported(f"type constraint: GRAPH.CONSTRAINT CREATE takes MANDATORY or UNIQUE only ({CONSTRAINT_DOC})")
        self._remember_schema(schema)
        for e in schema.entities:
            # The key's exact-match index first: it creates the graph key,
            # serves point reads, and a UNIQUE constraint requires one.
            self._create_index(e.name, e.key)
        for e in schema.entities:
            for f in e.fields:
                self._declare_field(e.name, f, key=f.name == e.key, wait=False)
            for p in e.indexes:
                self._create_index(e.name, p)
        self._wait_indexes()
        self._wait_constraints()

    def _declare_field(self, entity: str, f: FieldDef, key: bool = False, wait: bool = True) -> None:
        kinds = self._field_constraints(f, key)
        if "UNIQUE" in kinds and not key:
            self._create_index(entity, f.name)
            self._wait_indexes()
        for kind in kinds:
            self._constraint("CREATE", kind, entity, f.name)
        if kinds and wait:
            self._wait_constraints()

    def _drop_field(self, entity: str, f: FieldDef, key: bool = False) -> None:
        for kind in self._field_constraints(f, key):
            try:
                self._constraint("DROP", kind, entity, f.name)
            except Exception:  # noqa: BLE001 - not declared
                pass

    def _rejected(self, e: Exception) -> bool:
        # "unique constraint violation on node of type L", "mandatory
        # constraint violation: node with label L missing property p"
        # (graph/src/runtime/pending.rs, v6.0.4).
        return "constraint violation" in str(e).lower()

    def _not_type(self, expr: str, t: str) -> str:
        return f"typeOf({expr}) <> '{TYPE_NAMES[t]}'"

    # _backfill: CypherAdapter's harness-driven MATCH ... WITH n LIMIT ... SET
    # batches (emulated); FalkorDB has no CALL ... IN TRANSACTIONS.

    def index_usable(self, entity: str, field: str) -> bool:
        # Range indexes are populated in the background: db.indexes() reports
        # "[Indexing] i/n: UNDER CONSTRUCTION" until it is OPERATIONAL
        # (graph/src/runtime/functions/procedures.rs, v6.0.4).
        rows = self._run("CALL db.indexes() YIELD label, properties, types, entitytype, status RETURN label, properties, types, entitytype, status")
        return any(r["label"] == entity and r["entitytype"] == "NODE" and "RANGE" in ((r["types"] or {}).get(field) or []) and r["status"] == "OPERATIONAL" for r in rows)

    def describe_clean(self) -> SchemaFacts:
        labels = self._run("CALL db.labels()")
        constraints = self._run("CALL db.constraints()")
        indexes = self._run("CALL db.indexes() YIELD label, properties, types, entitytype, status RETURN label, properties, types, entitytype, status")
        fields = self._run("MATCH (n) UNWIND labels(n) AS label UNWIND keys(n) AS key RETURN label, key, collect(DISTINCT typeOf(n[key])) AS types")
        rels = self._run("MATCH (a)-[r]->(b) RETURN DISTINCT labels(a) AS src, type(r) AS rel, labels(b) AS dst")
        raw = dumps({"labels": labels, "constraints": constraints, "indexes": indexes, "fields": fields, "relationships": rels})
        return SchemaFacts(facts=falkordb_facts(labels, constraints, indexes, fields, rels), raw_bytes=len(raw.encode()), round_trips=5, raw_sample=raw)

    # vectors --------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Build parameters are the vector index page's defaults (M 16,
        # efConstruction 200, efRuntime 10). efRuntime is an index option (no
        # per-query syntax), and the HNSW search uses max(efRuntime, k)
        # candidates, so the sweep varies k (the candidate count asked of
        # queryNodes) and keeps the top 10.
        sweep = [{"candidates": ef} for ef in ef_sweep]
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw (index defaults)", "hnsw", {}, sweep),
        ]

    def _create_vector_index(self, label: str, dims: int, metric: str, build: dict[str, Any], filter_fields: Sequence[str] = ()) -> None:
        opts = [f"dimension: {int(dims)}", f"similarityFunction: '{'euclidean' if metric == 'l2' else 'cosine'}'"]
        if "m" in build:
            opts.append(f"M: {int(build['m'])}")
        if "ef_construction" in build:
            opts.append(f"efConstruction: {int(build['ef_construction'])}")
        if "ef_runtime" in build:
            opts.append(f"efRuntime: {int(build['ef_runtime'])}")
        self._run(f"CREATE VECTOR INDEX FOR (n:{ident(label)}) ON (n.embedding) OPTIONS {{{', '.join(opts)}}}")

    def _ann(self, label: str, vector: Sequence[float], k: int, candidates: int, filter: Optional[Filter]) -> list[tuple[int, float]]:
        pred, params = where(filter, "node")
        params.update(q=[float(x) for x in vector])
        rows = self._run(
            f"CALL db.idx.vector.queryNodes('{label}', 'embedding', {int(candidates)}, vecf32($q)) YIELD node, score "
            f"WITH node, score {and_where(pred)} RETURN node.doc_id AS id, score ORDER BY score ASC LIMIT {int(k)}",
            params,
        )
        # score is a distance (lower is closer); 1 - distance is the cosine similarity
        return [(int(r["id"]), 1.0 - float(r["score"])) for r in rows]

    def _exact(self, label: str, vector: Sequence[float], k: int, filter: Optional[Filter], metric: str) -> list[int]:
        v = self.V
        pred, params = where(filter, v)
        params["q"] = [float(x) for x in vector]
        fn = "vec.euclideanDistance" if metric == "l2" else "vec.cosineDistance"
        rows = self._run(
            f"MATCH ({v}:{ident(label)}) {and_where(pred)} WITH {v}, {fn}({v}.embedding, vecf32($q)) AS d "
            f"ORDER BY d ASC LIMIT {int(k)} RETURN {v}.doc_id AS id",
            params,
        )
        return [int(r["id"]) for r in rows]

    # text -----------------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        # No index before the load: a label's language and stop words are set
        # by its first index (with a range or vector index first, 6.0 drops the
        # stop words silently), so finish_text_load creates the full-text
        # index first, then the doc_id range index and the vector index.
        if spec.analyzer not in self.text_analyzers:
            raise NotSupported(f"{spec.analyzer} analyzer")

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        self._create_text_index(spec)
        self._create_index(spec.name, "doc_id")
        if spec.dims:
            self._create_vector_index(spec.name, spec.dims, spec.metric, {}, ())
        self._wait_indexes()

    def _create_text_index(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in ("default", "english"):
            raise NotSupported(f"{spec.analyzer} analyzer")
        # Both analyzers are language 'english' (FalkorDB's default); the index
        # sets RediSearch's default stop words, which FalkorDB leaves empty.
        # DDL form: on 6.0 db.idx.fulltext.createNodeIndex creates no index.
        sw = ", ".join(f"'{w}'" for w in STOPWORDS)
        self._run(
            f"CREATE FULLTEXT INDEX FOR (n:{ident(spec.name)}) ON (n.title, n.body) "
            f"OPTIONS {{language: 'english', stopwords: [{sw}]}}"
        )

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        q = redisearch_query(query)
        if not q:
            return []
        rows = self._run(
            f"CALL db.idx.fulltext.queryNodes('{spec.name}', $q) YIELD node, score RETURN node.doc_id AS id, score ORDER BY score DESC LIMIT {int(k)}",
            {"q": q},
        )
        return [(int(r["id"]), float(r["score"])) for r in rows]

    # schema ---------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        rows = self._run("MATCH (n) UNWIND labels(n) AS label UNWIND keys(n) AS key RETURN label, key, collect(DISTINCT typeOf(n[key])) AS types")
        labels: dict[str, dict[str, set[str]]] = {}
        for r in rows:
            labels.setdefault(r["label"], {}).setdefault(r["key"], set()).update(schema_type(t) for t in r["types"])
        raw = dumps(rows)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=1, raw_sample=raw)

    # write path -----------------------------------------------------------------
    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        before = self.count(table)
        self._run(
            f"LOAD CSV WITH HEADERS FROM $url AS r CREATE (:{ident(table)} {csv_props(columns)})",
            {"url": "file://" + container_path(path)},
        )
        return self.count(table) - before

    #: set by the write area for a route from write_routes(); None = the default route
    write_route: Optional[str] = None

    def write_routes(self) -> list[dict[str, Any]]:
        """Further documented load routes, each its own series: the vendor's CSV bulk loader."""
        return [{"label": "falkordb-bulk-insert", "route": self.bulk_loader_route, "json_batches": [], "csv": True, "ingest_csv": self.ingest_csv_bulk_loader}]

    def ingest_csv_bulk_loader(self, table: str, path: str, columns: dict[str, str]) -> int:
        """The vendor's bulk loader (falkordb-bulk-loader on PyPI): it parses the
        CSV on the client and sends binary GRAPH.BULK batches. It only creates
        a new graph, so it loads into the graph key reset() has just deleted.
        Default (schemaless) mode, as documented: property types are inferred
        per value, which gives the same types as the LOAD CSV casts for this
        file (integers, floats with a decimal point, strings); `columns` is
        not needed."""
        graph = self.endpoint.get("graph", self.GRAPH)
        assert self.db is not None
        if self.db.connection.exists(graph):
            raise RuntimeError(f"falkordb-bulk-insert creates new graphs only; '{graph}' exists (reset() first)")
        url = "redis://:{}@{}:{}".format(
            self.endpoint.get("password", "rbench-password"), self.endpoint.get("host", "127.0.0.1"), int(self.endpoint.get("port", 16379))
        )
        out = subprocess.run([bulk_insert_exe(), graph, "-u", url, "-N", table, os.path.abspath(path)], capture_output=True, text=True)
        if out.returncode != 0:
            raise RuntimeError(f"falkordb-bulk-insert exited {out.returncode}: {(out.stderr or out.stdout).strip()[-2000:]}")
        return self.count(table)

    # aggregations ---------------------------------------------------------------
    def agg_query(self, q):
        query, params = super().agg_query(q)
        if len(q.group_by) < 2:
            return query, params
        # 6.0.4 repeats the first aggregate's value in the second when two
        # grouping keys are read from node properties in the RETURN; projecting
        # the keys in a WITH first gives the right values (TUNING.md).
        v = self.V
        keys = ", ".join(f"{v}.{ident(g)} AS {ident(g)}" for g in q.group_by)
        head, ret = query.split(" RETURN ", 1)
        for g in q.group_by:
            ret = ret.replace(f"{v}.{ident(g)} AS {ident(g)}", ident(g), 1)
        return f"{head} WITH {v}, {keys} RETURN {ret}", params

    # graph ----------------------------------------------------------------------
    def shortest_path_len(self, spec: GraphSpec, a: int, b: int, max_hops: int = 6) -> Optional[int]:
        # 6.0 evaluates an undirected shortestPath() with a bidirectional BFS
        # (4.x accepted directed patterns only, so allShortestPaths ... LIMIT 1
        # was used): far faster on the dev graph, same lengths
        # (probes/falkordb-shortest-path.py).
        if a == b:
            return 0
        label = ident(spec.node_label)
        rows = self._run(
            f"MATCH (s:{label} {{node_id: $a}}), (t:{label} {{node_id: $b}}) "
            f"WITH s, t, shortestPath((s)-[:{ident(spec.edge_type)}*1..{int(max_hops)}]-(t)) AS p "
            f"RETURN length(p) AS d",
            {"a": int(a), "b": int(b)},
        )
        return int(rows[0]["d"]) if rows and rows[0]["d"] is not None else None
