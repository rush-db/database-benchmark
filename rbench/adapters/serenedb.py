"""SereneDB 26.11 over the PostgreSQL wire protocol (psycopg 3).

SereneDB is a search-analytics engine with its own SQL dialect (DuckDB
lineage) behind a pg-wire server. Search runs through an inverted index
(`CREATE INDEX ... USING inverted`), which is queried *by name* as a
relation and is eventually consistent: `VACUUM (REFRESH_TABLE)` publishes a
bulk load before it is queried, as the docs recommend. One index covers
BM25 text, vectors (`hnsw (...)`, `ivf (...)`) and filter columns. Hybrid
search is the single SQL statement the docs give (no fusion operator).
Traversals are recursive CTEs (emulated). SQL shared with the PostgreSQL
family comes from _postgres.py.
"""

from __future__ import annotations

import json
import re
from typing import Any, Optional, Sequence

from ._postgres import SCHEMA, PostgresAdapter, hybrid_sql, q, sql_facts, sql_literal, vec_literal, where_sql
from .base import (
    Doc,
    FieldDef,
    GraphSpec,
    NotSupported,
    SchemaDescription,
    SchemaFacts,
    Support,
    TextCollectionSpec,
    VectorCollectionSpec,
    VectorSeries,
)

SQL_TYPES = {"str": "TEXT", "int": "BIGINT", "float": "DOUBLE", "bool": "BOOLEAN"}
DIST = {"cosine": ("<=>", "cosine"), "l2": ("<->", "l2"), "dot": ("<#>", "ip")}
# Text search dictionaries (docs: sql/indexes/inverted/text-analysis.md, cookbook/search/stemming.md).
# BM25 reads term frequencies and length norms, so both flags are on.
DICTS = {
    "default": "split_text(case := 'lower') WITH (frequency, position, norm)",
    "english": "split_text(case := 'lower') | stem_words('en_US.UTF-8') WITH (frequency, position, norm)",
}
JSON_TYPES = {"VARCHAR": "string", "BOOLEAN": "boolean", "NULL": "null", "ARRAY": "array", "OBJECT": "object"}  # everything else is numeric
CANON = {"VARCHAR": "string", "TEXT": "string", "BOOLEAN": "boolean", "JSON": "object"}
# sdb_columns data_type -> the schema-first series' type names
FIELD_TYPE = {"bigint": "int", "integer": "int", "double": "float", "float": "float", "varchar": "str", "text": "str", "boolean": "bool"}
INDEX_COLUMNS = re.compile(r"\bON\s+(?:\S+?)\s*\((.*)\)\s*;?\s*$", re.I | re.S)


def index_columns(sql: str) -> list[str]:
    """Key columns of a plain index from its CREATE INDEX text (sdb_indexes.sql;
    the `expressions` column is always NULL there)."""
    m = INDEX_COLUMNS.search(sql or "")
    return [c.strip().strip('"') for c in m.group(1).split(",")] if m else []


def index_fields(spec: VectorCollectionSpec) -> tuple[list[str], list[str]]:
    """Inverted-index key columns and INCLUDE columns for a vector collection.

    With payload indexes the filter columns are verbatim (or numeric) keys;
    without, they are only INCLUDEd (stored, filtered from the columnstore
    inside the walk)."""
    _, metric = DIST[spec.metric]
    p = spec.index_params
    opts = [f"metric = '{metric}'"] + [f"{k} = {v!r}" if isinstance(v, str) else f"{k} = {v}" for k, v in p.items()]
    keys = [f"embedding {spec.index} ({', '.join(opts)})"]
    keys += [q(f) for f in spec.indexed_payload_fields]
    include = ["doc_id"] + [q(f) for f in spec.payload_fields if f not in spec.indexed_payload_fields]
    return keys, include


class SereneDBAdapter(PostgresAdapter):
    name = "serenedb"
    durability = "A"  # commit durable once in the write-ahead log; fsync_mode = STANDARD (default)
    filter_strategy = (
        "in-index filtering: the WHERE is answered inside the HNSW walk / IVF scan, or by scoring the admitted rows "
        "exactly when selective (sdb_hnsw_filter_mode = auto)"
    )
    text_scoring = "BM25"
    text_analyzers = ("default", "english")
    schema_method = "information_schema.columns + one json_keys/json_type scan per JSON column"
    json_modelling = "JSON documents (one JSON value per top-level document; orders and items stay nested)"
    csv_route = "COPY ... FROM STDIN (FORMAT csv, HEADER), file streamed by psycopg"
    add_field_note = "JSON documents: a new key is written directly"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "hybrid": Support.EMULATED,  # documented single SQL statement; no fusion operator
        "schema.describe": Support.EMULATED,  # information_schema + a JSON key scan
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        # schema-first series: types, NOT NULL, UNIQUE / PRIMARY KEY and FOREIGN
        # KEY constraints checked on write (docs: Constraints); sdb_* metadata
        # functions; a plain (ART) CREATE INDEX
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,
        "schema.index": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "graph": Support.EMULATED,
        "traversal": Support.EMULATED,  # WITH RECURSIVE
        "traversal.shortest_path": Support.EMULATED,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self._indexed: set[str] = set()  # collections with an inverted index

    def server_version(self) -> str:
        return self.rows("SELECT version()")[0][0]

    def reset(self) -> None:
        super().reset()
        self._indexed.clear()

    def _refresh(self, table: str) -> None:
        # Publish pending writes to the inverted index now (docs: Maintenance).
        self.exec(f"VACUUM (REFRESH_TABLE) {q(table)}")

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # HNSW graphs use SereneDB's defaults (m = 32, ef_construction = 200).
        # Unquantized baselines (the suite's rule), then the index exactly as
        # SereneDB builds it by default (sq8 codes, default re-scoring) as its
        # own series. Search breadth: sdb_hnsw_ef_search and
        # sdb_ivf_search_nprobe (docs: Maintenance, session settings).
        return [
            VectorSeries("exact (full scan)", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw", "hnsw", {"quant": "none"}, [{"ef_search": ef} for ef in ef_sweep]),
            VectorSeries("ivf", "ivf", {"quant": "none"}, [{"nprobe": n} for n in (1, 2, 4, 8, 16, 32, 64, 128)]),
            VectorSeries("hnsw (sq8 + re-scoring, vendor default quantization)", "hnsw", {}, [{"ef_search": ef} for ef in ef_sweep], quantization="sq8"),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.metric not in DIST:
            raise NotSupported(spec.metric)
        if spec.index not in ("flat", "none", "hnsw", "ivf"):
            raise NotSupported(f"{spec.index} index")
        cols = "".join(f", {q(c)} {SQL_TYPES[t]}" for c, t in spec.payload_fields.items())
        self.exec(f"CREATE TABLE {q(spec.name)} (doc_id INTEGER PRIMARY KEY, embedding FLOAT[{spec.dims}] NOT NULL{cols})")

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # Load first, then build the index (docs: "Build then index" produces
        # a more compact index), then refresh so every row is searchable.
        if spec.index in ("hnsw", "ivf"):
            keys, include = index_fields(spec)
            self.exec(f"CREATE INDEX {q(spec.name + '_idx')} ON {q(spec.name)} USING inverted ({', '.join(keys)}) INCLUDE ({', '.join(include)})")
            self._indexed.add(spec.name)
        self._refresh(spec.name)

    def _source(self, name: str) -> str:
        # kNN through the index is read from the index relation by name; the
        # base table answers the same query with an exact full scan.
        return q(name + "_idx") if name in self._indexed else q(name)

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        op, _ = DIST[spec.metric]
        p = params or {}
        if spec.name in self._indexed:
            self.set_guc("sdb_ann_force_exact", "true" if exact else "false")
            if spec.index == "hnsw":
                self.set_guc("sdb_hnsw_ef_search", int(p.get("ef_search", -1)))
            elif spec.index == "ivf":
                self.set_guc("sdb_ivf_search_nprobe", int(p.get("nprobe", -1)))
        where, wp = where_sql(filter)
        sql = f"SELECT doc_id FROM {self._source(spec.name)} WHERE {where} ORDER BY embedding {op} %s::FLOAT[{spec.dims}] LIMIT %s"
        return [r[0] for r in self.rows(sql, [*wp, vec_literal(query), k])]

    def filter_query(self, spec, filter, limit) -> list[int]:
        # With payload keys in the index the filter is answered by the index;
        # otherwise by a scan of the table.
        src = self._source(spec.name) if spec.indexed_payload_fields else q(spec.name)
        where, wp = where_sql(filter)
        return [r[0] for r in self.rows(f"SELECT doc_id FROM {src} WHERE {where} LIMIT %s", [*wp, limit])]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in DICTS:
            raise NotSupported(f"{spec.analyzer} analyzer")
        if spec.metric not in DIST:
            raise NotSupported(spec.metric)
        self.exec(f"CREATE TEXT SEARCH DICTIONARY IF NOT EXISTS rbench.text_{spec.analyzer} AS {DICTS[spec.analyzer]}")
        emb = f", embedding FLOAT[{spec.dims}]" if spec.dims else ""
        self.exec(f"CREATE TABLE {q(spec.name)} (doc_id INTEGER PRIMARY KEY, title TEXT, body TEXT, content TEXT, payload JSON{emb})")

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        assert self.conn is not None
        cols = ["doc_id", "title", "body", "content", "payload"] + (["embedding"] if spec.dims else [])
        with self.conn.cursor() as cur, cur.copy(f"COPY {q(spec.name)} ({', '.join(cols)}) FROM STDIN") as cp:
            for d in docs:
                row = [d.doc_id, d.title, d.body, f"{d.title} {d.body}", json.dumps(d.payload)]
                if spec.dims:
                    row.append(vec_literal(d.vector) if d.vector is not None else None)
                cp.write_row(row)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        # One inverted index over the text (and, for hybrid, the vectors),
        # built after the load, with WAND top-k pruning for BM25 (docs:
        # Ranking, "Top-K queries and WAND pruning").
        keys = [f"content text_{spec.analyzer}"]
        if spec.dims:
            keys.append(f"embedding hnsw (metric = '{DIST[spec.metric][1]}', quant = 'none')")
        self.exec(
            f"CREATE INDEX {q(spec.name + '_idx')} ON {q(spec.name)} USING inverted ({', '.join(keys)}) "
            "INCLUDE (doc_id) WITH (optimize_top_k = 'bm25(1.2, 0.75)')"
        )
        self._indexed.add(spec.name)
        self._refresh(spec.name)

    def _text_leg(self, spec) -> str:
        idx = q(spec.name + "_idx")
        # A bare string is analyzed by the column's dictionary; several tokens
        # match any of them (OR), ranked by BM25 (k1 = 1.2, b = 0.75).
        return f"SELECT doc_id AS id, BM25({idx}.tableoid) AS s FROM {idx} WHERE content @@ %s ORDER BY s DESC LIMIT %s"

    def _vec_leg(self, spec) -> str:
        op, _ = DIST[spec.metric]
        cast = f"%s::FLOAT[{spec.dims}]"
        return f"SELECT doc_id AS id, -(embedding {op} {cast}) AS s FROM {q(spec.name + '_idx')} ORDER BY embedding {op} {cast} LIMIT %s"

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        return [(r[0], float(r[1])) for r in self.rows(self._text_leg(spec), [query, k])]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        v = vec_literal(vector)
        return [(r[0], float(r[1])) for r in self.rows(self._vec_leg(spec), [v, v, k])]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        if not spec.dims:
            raise NotSupported("hybrid search without vectors")
        v = vec_literal(vector)
        sql, params = hybrid_sql(self._text_leg(spec), [query], self._vec_leg(spec), [v, v], k, fusion, rrf_k)
        return [r[0] for r in self.rows(sql, params)]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        cols = self.rows(
            "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = %s ORDER BY table_name, ordinal_position",
            ["rbench"],
        )
        raw = "\n".join("\t".join(map(str, r)) for r in cols)
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for table, col, dtype in cols:
            if dtype.upper() == "JSON":
                # No catalog of JSON keys exists; one scan reports every key and type.
                keys = self.rows(f"SELECT k, json_type({q(col)} -> k), count(*) FROM {q(table)}, unnest(json_keys({q(col)})) AS t(k) GROUP BY 1, 2 ORDER BY 1, 2")
                trips += 1
                raw += "\n" + "\n".join("\t".join(map(str, r)) for r in keys)
                for k, t, _ in keys:
                    labels.setdefault(table, {}).setdefault(k, set()).add(JSON_TYPES.get(t, "number"))
            else:
                u = dtype.upper()
                labels.setdefault(table, {}).setdefault(col, set()).add(CANON.get(u, "array" if u.endswith("]") else "number"))
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first (schema area, series 2-6) -----------------------------------
    # The PostgreSQL statements of _postgres.py where SereneDB's docs give the
    # same ones (CREATE TABLE with inline constraints and REFERENCES, COPY,
    # ALTER COLUMN TYPE ... USING, RENAME COLUMN). The differences:
    # `CREATE INDEX CONCURRENTLY` does not parse (PostgreSQL Compatibility), so
    # the ART index is built by a plain CREATE INDEX; ADD COLUMN takes no
    # inline NOT NULL (ALTER TABLE, "ADD COLUMN"); and the catalog is read from
    # SereneDB's own metadata functions.
    field_sql = SQL_TYPES
    index_concurrently = False

    def describe_clean(self) -> SchemaFacts:
        # sdb_columns (types, nullability), sdb_constraints (PRIMARY KEY,
        # UNIQUE, FOREIGN KEY with its referenced table) and sdb_indexes (the
        # CREATE INDEX indexes only; constraint indexes are not listed there).
        cols = self.rows(
            "SELECT table_name, column_name, data_type, is_nullable FROM sdb_columns() WHERE schema_name = %s AND NOT internal ORDER BY table_name, column_index",
            [SCHEMA],
        )
        cons = self.rows(
            "SELECT constraint_type, table_name, constraint_column_names, referenced_table FROM sdb_constraints() "
            "WHERE schema_name = %s AND constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY') ORDER BY table_name, constraint_index",
            [SCHEMA],
        )
        idx = self.rows("SELECT table_name, index_name, sql FROM sdb_indexes() WHERE schema_name = %s ORDER BY table_name, index_name", [SCHEMA])
        raw = "\n".join("\t".join(map(str, r)) for part in (cols, cons, idx) for r in part)
        idx_cols = [(t, n, index_columns(sql)) for t, n, sql in idx]
        return SchemaFacts(facts=sql_facts(cols, cons, idx_cols, FIELD_TYPE), raw_bytes=len(raw.encode()), round_trips=3, raw_sample=raw)

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # ADD COLUMN fills existing rows with the DEFAULT; NOT NULL is a
        # separate ALTER COLUMN ... SET NOT NULL step (docs: ALTER TABLE, "ADD COLUMN").
        self.exec(f"ALTER TABLE {q(entity)} ADD COLUMN {q(field.name)} {self.field_sql[field.type]} DEFAULT {sql_literal(field.default)}")
        self.exec(f"ALTER TABLE {q(entity)} ALTER COLUMN {q(field.name)} SET NOT NULL")
        return Support.BUILTIN

    def index_usable(self, entity: str, field: str) -> bool:
        # CREATE INDEX returns once the ART index is built; it is listed then.
        rows = self.rows("SELECT count(*) FROM sdb_indexes() WHERE schema_name = %s AND index_name = %s", [SCHEMA, f"{entity}_{field}_idx"])
        return bool(rows and rows[0][0])

    # write path ---------------------------------------------------------------
    def _json_table(self, label: str) -> None:
        if label not in self._tables:
            self.exec(f"CREATE TABLE IF NOT EXISTS {q(label)} (doc JSON NOT NULL)")
            self._tables.add(label)

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        cols = ", ".join(f"{q(c)} {SQL_TYPES[t]}" for c, t in columns.items())
        self.exec(f"CREATE TABLE IF NOT EXISTS {q(table)} ({cols})")
        self._tables.add(table)

    # graph (recursive CTEs) ---------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        assert self.conn is not None
        props = [k for k in nodes[0] if k != "node_id"]
        types = {k: ("BIGINT" if isinstance(nodes[0][k], int) else "DOUBLE" if isinstance(nodes[0][k], float) else "TEXT") for k in props}
        nt, et = f"{spec.name}_nodes", f"{spec.name}_edges"
        self.exec(f"CREATE TABLE {q(nt)} (node_id INTEGER PRIMARY KEY{''.join(f', {q(k)} {types[k]}' for k in props)})")
        self.exec(f"CREATE TABLE {q(et)} (src INTEGER NOT NULL, dst INTEGER NOT NULL)")
        with self.conn.cursor() as cur:
            with cur.copy(f"COPY {q(nt)} (node_id{''.join(', ' + q(k) for k in props)}) FROM STDIN") as cp:
                for n in nodes:
                    cp.write_row([n["node_id"]] + [n.get(k) for k in props])
            with cur.copy(f"COPY {q(et)} (src, dst) FROM STDIN") as cp:
                for a, b in edges:
                    cp.write_row([a, b])
                    if not spec.directed:
                        cp.write_row([b, a])
        self.exec(f"CREATE INDEX {q(et + '_src')} ON {q(et)} (src)")
        self.exec(f"ANALYZE {q(nt)}")
        self.exec(f"ANALYZE {q(et)}")

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        # Recursive CTEs are materialised here, so take the minimum depth.
        rows = self.rows(self._reach_sql(spec) + "SELECT min(d) FROM r WHERE n = %s", [a, max_hops, b])
        return int(rows[0][0]) if rows and rows[0][0] is not None else None
