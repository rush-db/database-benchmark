"""LanceDB OSS, embedded, over its Python package (``lancedb``).

LanceDB runs in the application process on Lance files; no server (LanceDB
Cloud and Enterprise are not used). Vectors: exact (no index) and the index
types the docs present (``IVF_PQ``, the default, and ``IVF_HNSW_SQ``),
filtering with ``prefilter=True`` and scalar indexes for the "indexed" series,
native full-text search (BM25) and hybrid search with the built-in RRF
reranker. No aggregation API: aggregations are not supported. Every route is
described in systems/lancedb/TUNING.md.
"""

from __future__ import annotations

import os
import re
import shutil
import threading
import time
from typing import Any, Optional, Sequence

from .base import (
    Adapter,
    Doc,
    FieldDef,
    Filter,
    NotSupported,
    Rejected,
    SchemaDef,
    SchemaDescription,
    SchemaFacts,
    Support,
    TextCollectionSpec,
    VectorCollectionSpec,
    VectorItem,
    VectorSeries,
    batched,
    settle_s,
)
from .duckdb import sql_filter  # the same SQL predicate dialect (DataFusion): "col" = 'v', IN (...), >=, <

ARROW_TYPES = {"int": "int64", "float": "float64", "str": "string", "bool": "bool_"}  # pyarrow factory names (pa.bool_())
SCALAR_INDEX = {"int": "BTREE", "float": "BTREE", "str": "BITMAP", "bool": "BITMAP"}  # BITMAP for low-cardinality columns, as the docs advise
NPROBES = [5, 10, 20, 40, 80, 160]
_LOCK = threading.Lock()
# The marker Lance writes into a field's metadata for the table's unenforced
# primary key (lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY).
PK_METADATA = b"unenforced-primary-key"
# The suite's types as DataFusion arrow_cast() type names (Utf8, not VARCHAR,
# which may map to Utf8View).
ARROW_CAST = {"int": "Int64", "float": "Float64", "str": "Utf8", "bool": "Boolean"}
# Messages of a write refused by the table's Arrow schema: a value that does
# not cast to the column type ("Cast error"), or a missing / null value for a
# non-nullable column. The Python package re-raises Rust cast errors as
# ValueError; the exact wording of the nullability error is checked at the
# first smoke run.
# A write the table schema refuses: a cast error, a null in a non-nullable
# field, a non-nullable column missing ("Append with different schema: fields
# did not match, missing=[...]") or a field the schema does not have.
REJECTED = re.compile(r"cast|non-nullable|nullable|null values|contains null|not nullable|different schema|does not exist in table schema", re.IGNORECASE)
# Optimistic concurrency: a commit preempted by a concurrent one is reported
# as retryable ("Retryable commit conflict ... Please retry").
RETRYABLE = re.compile(r"Retryable commit conflict", re.IGNORECASE)


def _retry(fn):
    """Run fn, retrying a retryable commit conflict within the settle limit."""
    deadline = time.monotonic() + settle_s()
    while True:
        try:
            return fn()
        except Exception as e:  # noqa: BLE001 - only a retryable conflict is retried
            if not RETRYABLE.search(str(e)) or time.monotonic() > deadline:
                raise
            time.sleep(0.05)


def suite_type(t: Any) -> Optional[str]:
    """Arrow type -> the suite's int|float|str|bool."""
    import pyarrow as pa

    if pa.types.is_boolean(t):
        return "bool"
    if pa.types.is_integer(t):
        return "int"
    if pa.types.is_floating(t):
        return "float"
    if pa.types.is_string(t) or pa.types.is_large_string(t) or (hasattr(pa.types, "is_string_view") and pa.types.is_string_view(t)):
        return "str"
    return None


def canonical(t: Any) -> str:
    import pyarrow as pa

    if pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t):
        return "number"
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_timestamp(t) or pa.types.is_date(t):
        return "string"
    if pa.types.is_boolean(t):
        return "boolean"
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return "array"
    if pa.types.is_struct(t) or pa.types.is_map(t):
        return "object"
    if pa.types.is_null(t):
        return "null"
    return str(t)


class LanceDBAdapter(Adapter):
    name = "lancedb"
    durability = "C"  # a write commits new Lance files and a manifest; no fsync guarantee is documented (to be confirmed)
    filter_strategy = "pre-filter (where(..., prefilter=True): the filter selects rows before the vector search)"
    text_scoring = "BM25 (native full-text index)"
    text_analyzers = ("default", "english")
    schema_method = "Table.schema (the Arrow schema of the Lance dataset)"
    json_modelling = "one row per customer; orders and items as Arrow lists of structs (types fixed by the first batch)"
    csv_route = "client-side CSV parse (pyarrow.csv), Table.add of Arrow batches"
    add_field_note = "Table.add_columns (schema evolution) declares the new column before the write"
    noop_route = "db.table_names() (in-process call)"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "hybrid": Support.BUILTIN,  # RRFReranker
        "schema.describe": Support.BUILTIN,
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.CLIENT_SIDE,
        "write.rows": Support.BUILTIN,
        # schema-first series (2-6): the Arrow schema of the table
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,  # non-nullable fields
        "schema.enforce.unique": Support.NOT_SUPPORTED,
        "schema.describe_clean": Support.BUILTIN,  # Table.schema + list_indices
        "schema.index": Support.BUILTIN,
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.db = None
        self._metric: dict[str, str] = {}
        self._pending_indexes: dict[str, list[str]] = {}
        self._keys: dict[str, str] = {}

    @staticmethod
    def db_path(endpoint: dict[str, Any]) -> str:
        return os.path.abspath(endpoint.get("path", ".embedded/lancedb"))

    def connect(self) -> None:
        import lancedb

        os.makedirs(self.db_path(self.endpoint), exist_ok=True)
        self.db = lancedb.connect(self.db_path(self.endpoint))

    def close(self) -> None:
        self.db = None

    @classmethod
    def teardown(cls, endpoint: dict[str, Any], remove: bool = True) -> None:
        if remove:
            shutil.rmtree(cls.db_path(endpoint), ignore_errors=True)

    def noop(self) -> None:
        self.db.table_names()

    def server_version(self) -> str:
        import lancedb

        return f"lancedb {lancedb.__version__}"

    def reset(self) -> None:
        for name in list(self.db.table_names()):
            self.db.drop_table(name)
        self._metric.clear()
        self._pending_indexes.clear()
        self._keys.clear()

    def _table(self, name: str):
        return self.db.open_table(name)

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Exact: bypass_vector_index (a flat scan). IVF_PQ, the default index
        # type, at its default partitions and sub-vectors, nprobes swept with
        # refine_factor 10 (re-ranking with the full vectors, as the docs
        # suggest for recall). IVF_HNSW_SQ with ef swept.
        return [
            VectorSeries("exact (bypass_vector_index, flat scan)", "flat", {}, [{}], exact=True),
            VectorSeries("IVF_PQ (defaults) + refine_factor=10", "ivf", {"index_type": "IVF_PQ"}, [{"nprobes": n, "refine_factor": 10} for n in NPROBES], quantization="pq"),
            VectorSeries("IVF_HNSW_SQ (defaults)", "hnsw", {"index_type": "IVF_HNSW_SQ"}, [{"ef": ef} for ef in ef_sweep], quantization="sq8"),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        import pyarrow as pa

        fields = [pa.field("doc_id", pa.int64()), pa.field("embedding", pa.list_(pa.float32(), int(spec.dims)))]
        fields += [pa.field(f, getattr(pa, ARROW_TYPES[k])()) for f, k in spec.payload_fields.items()]
        self.db.create_table(spec.name, schema=pa.schema(fields))
        self._metric[spec.name] = spec.metric

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        import numpy as np
        import pyarrow as pa

        x = np.asarray([it.vector for it in items], dtype=np.float32)
        cols = {"doc_id": pa.array([it.doc_id for it in items], pa.int64()), "embedding": pa.FixedSizeListArray.from_arrays(pa.array(x.reshape(-1)), int(spec.dims))}
        for f, k in spec.payload_fields.items():
            cols[f] = pa.array([it.payload.get(f) for it in items], getattr(pa, ARROW_TYPES[k])())
        self._table(spec.name).add(pa.table(cols))

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        t = self._table(spec.name)
        # Compact the many small fragments of a batched load into few, as the
        # docs recommend after many small appends, then build the indexes.
        t.optimize()
        if spec.index in ("ivf", "hnsw"):
            t.create_index(metric=spec.metric, vector_column_name="embedding", index_type=spec.index_params["index_type"])
        elif spec.index not in ("flat", "none"):
            raise NotSupported(f"{spec.index} index")
        for f in spec.indexed_payload_fields:
            t.create_scalar_index(f, index_type=SCALAR_INDEX[spec.payload_fields[f]])

    @staticmethod
    def _where(f: Optional[Filter]) -> Optional[str]:
        return None if f is None else sql_filter(f)

    def _vq(self, name: str, query: Sequence[float], k: int, filter: Optional[Filter], exact: bool, params: dict[str, Any]):
        q = self._table(name).search([float(x) for x in query], vector_column_name="embedding").distance_type(self._metric.get(name, "cosine")).limit(int(k))
        if filter is not None:
            q = q.where(self._where(filter), prefilter=True)
        if exact:
            q = q.bypass_vector_index()
        if "nprobes" in params:
            q = q.nprobes(int(params["nprobes"]))
        if params.get("refine_factor"):
            q = q.refine_factor(int(params["refine_factor"]))
        if "ef" in params:
            q = q.ef(int(params["ef"]))
        return q.select(["doc_id"])

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        return self._vq(spec.name, query, k, filter, exact, params or {}).to_arrow()["doc_id"].to_pylist()

    def filter_query(self, spec, filter, limit) -> list[int]:
        return self._table(spec.name).search().where(self._where(filter)).select(["doc_id"]).limit(int(limit)).to_arrow()["doc_id"].to_pylist()

    # text & hybrid ------------------------------------------------------------
    FTS_OPTIONS = {
        "default": {},  # the native index's defaults
        "english": {"language": "English", "stem": True, "remove_stop_words": True},
    }

    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        import pyarrow as pa

        if spec.analyzer not in self.FTS_OPTIONS:
            raise NotSupported(f"{spec.analyzer} analyzer")
        fields = [pa.field("doc_id", pa.int64()), pa.field("text", pa.string())]
        if spec.dims:
            fields.append(pa.field("embedding", pa.list_(pa.float32(), int(spec.dims))))
        self.db.create_table(spec.name, schema=pa.schema(fields))
        self._metric[spec.name] = spec.metric

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        import numpy as np
        import pyarrow as pa

        # One text column holding title and body: the native FTS index is per column.
        cols: dict[str, Any] = {"doc_id": pa.array([d.doc_id for d in docs], pa.int64()), "text": pa.array([f"{d.title}\n{d.body}" for d in docs])}
        if spec.dims:
            x = np.asarray([d.vector for d in docs], dtype=np.float32)
            cols["embedding"] = pa.FixedSizeListArray.from_arrays(pa.array(x.reshape(-1)), int(spec.dims))
        self._table(spec.name).add(pa.table(cols))

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        t = self._table(spec.name)
        t.optimize()
        t.create_fts_index("text", use_tantivy=False, **self.FTS_OPTIONS[spec.analyzer])

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        res = self._table(spec.name).search(query, query_type="fts", fts_columns="text").select(["doc_id"]).limit(int(k)).to_arrow()
        return list(zip(res["doc_id"].to_pylist(), res["_score"].to_pylist()))

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        # exact over a few thousand documents; distance -> similarity
        q = self._table(spec.name).search([float(x) for x in vector], vector_column_name="embedding").distance_type(self._metric.get(spec.name, "cosine")).bypass_vector_index().limit(int(k))
        res = q.select(["doc_id"]).to_arrow()
        return list(zip(res["doc_id"].to_pylist(), [-d for d in res["_distance"].to_pylist()]))

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        # Built-in RRFReranker over an FTS leg and a vector leg. LanceDB has no
        # DBSF reranker, so DBSF is fused in the harness.
        if fusion != "rrf":
            raise NotSupported(f"built-in {fusion}")
        from lancedb.rerankers import RRFReranker

        q = (
            self._table(spec.name)
            .search(query_type="hybrid", vector_column_name="embedding", fts_columns="text")
            .vector([float(x) for x in vector])
            .text(query)
            .rerank(RRFReranker(K=int(rrf_k)))
            .limit(int(k))
        )
        return q.select(["doc_id"]).to_arrow()["doc_id"].to_pylist()

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        labels: dict[str, dict[str, set[str]]] = {}
        raw: list[str] = []
        names = list(self.db.table_names())
        for name in names:
            schema = self._table(name).schema
            raw.append(f"{name}: {schema}")
            labels[name] = {f.name: {canonical(f.type)} for f in schema}
        text = "\n".join(raw)
        return SchemaDescription(labels=labels, raw_bytes=len(text.encode()), round_trips=1 + len(names), raw_sample=text)

    def add_field(self, table: str, field: str, type_name: str) -> None:
        import pyarrow as pa

        if table in self.db.table_names():
            self._table(table).add_columns(pa.field(field, getattr(pa, ARROW_TYPES.get(type_name, "string"))()))

    # schema-first (series 2-6) ------------------------------------------------
    # The declared schema is the table's Arrow schema: a column type per field
    # and nullable = not required ("If later writes omit a non-nullable
    # column, or provide actual nulls for it, ingestion fails", Create a
    # table). The key is recorded with set_unenforced_primary_key ("LanceDB
    # does not check uniqueness on writes"); no unique constraint exists, so
    # unique is not supported. Lance has no foreign keys.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        import pyarrow as pa

        if "unique" in enforce:
            raise NotSupported("unique: LanceDB has no unique constraint; the primary key is unenforced (set_unenforced_primary_key: \"LanceDB does not check uniqueness on writes\")")
        for e in schema.entities:
            fields = [pa.field(f.name, getattr(pa, ARROW_TYPES[f.type])(), nullable=not (f.required or f.name == e.key)) for f in e.fields]
            t = self.db.create_table(e.name, schema=pa.schema(fields))
            t.set_unenforced_primary_key(e.key)
            self._keys[e.name] = e.key
            # Scalar indexes are trained on data: built after the first load.
            self._pending_indexes[e.name] = list(e.indexes)

    def _key(self, entity: str) -> str:
        """The key column, read from the schema's primary-key metadata (the
        probe connection did not declare the schema itself)."""
        if entity not in self._keys:
            for f in self._table(entity).schema:
                if any(PK_METADATA in k for k in (f.metadata or {})):
                    self._keys[entity] = f.name
                    break
            else:
                raise KeyError(f"{entity} has no primary key")
        return self._keys[entity]

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        # One Table.add, which commits a new version. The table's schema is
        # applied by LanceDB itself (casts to the column types, nullability).
        import pyarrow as pa

        try:
            self._table(entity).add([dict(row)])
        except Exception as e:  # noqa: BLE001 - only a schema refusal becomes Rejected; the rest re-raises
            if isinstance(e, (ValueError, RuntimeError, OSError, pa.ArrowException)) and REJECTED.search(str(e)):
                raise Rejected(str(e)[:300]) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        import pyarrow as pa

        t = self._table(entity)
        schema = t.schema
        n = 0
        for chunk in batched(rows, batch_size):
            t.add(pa.Table.from_pylist([dict(r) for r in chunk], schema=schema))
            n += len(chunk)
        for f in self._pending_indexes.pop(entity, []):
            self._scalar_index(t, f)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        rows = self._table(entity).search().where(f"{self._key(entity)} = {int(key)}").limit(1).to_arrow().to_pylist()
        return rows[0] if rows else None

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self._table(entity).delete(f"{self._key(entity)} IN ({', '.join(str(int(k)) for k in chunk)})")

    def _scalar_index(self, t, field: str) -> None:
        kind = suite_type(t.schema.field(field).type) or "str"
        t.create_scalar_index(field, index_type=SCALAR_INDEX[kind], name=f"{field}_idx")

    def describe_clean(self) -> SchemaFacts:
        # Per table: Table.schema (Arrow types, nullability, the primary-key
        # field metadata) and list_indices() (scalar indexes and their columns).
        facts: set[tuple] = set()
        raw: list[str] = []
        names = sorted(self.db.table_names())
        trips = 1
        for name in names:
            t = self._table(name)
            schema = t.schema
            indices = list(t.list_indices())
            trips += 2
            raw.append(f"{name}: {schema.to_string(show_field_metadata=True, show_schema_metadata=False)}\nindices: {indices!r}")
            facts.add(("entity", name))
            key = None
            for f in schema:
                facts.add(("field", name, f.name))
                kind = suite_type(f.type)
                if kind:
                    facts.add(("type", name, f.name, kind))
                if any(PK_METADATA in k for k in (f.metadata or {})):
                    key = f.name
                    facts.add(("key", name, f.name))
            for f in schema:
                if not f.nullable and f.name != key:
                    facts.add(("required", name, f.name))
            for ix in indices:
                cols = list(getattr(ix, "columns", []) or [])
                if len(cols) == 1 and cols[0] != key:
                    facts.add(("index", name, cols[0]))
        text = "\n".join(raw)
        return SchemaFacts(facts=facts, raw_bytes=len(text.encode()), round_trips=trips, raw_sample=text)

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # alter_columns casts only within a type family ("integers to
        # integers, floats to floats, and strings to strings"), so int ->
        # string takes the documented expression route ("Expression-based type
        # changes": add a column from an SQL expression, drop the old one,
        # rename the new one). Three built-in schema-evolution calls; no
        # harness backfill.
        # Each call commits a new version; one preempted by a concurrent write
        # (the availability probe) is retried, as the error asks.
        tmp = f"{field}__{new_type}"
        _retry(lambda: self._table(entity).add_columns({tmp: f"arrow_cast({field}, '{ARROW_CAST[new_type]}')"}))
        _retry(lambda: self._table(entity).drop_columns([field]))
        _retry(lambda: self._table(entity).alter_columns({"path": tmp, "rename": field}))
        got = self._table(entity).schema.field(field).type
        self.method_check(suite_type(got) == new_type, f"{entity}.{field} is {got} after the change")
        return Support.BUILTIN

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # alter_columns rename: a metadata-only change; indexes on the column are kept.
        _retry(lambda: self._table(entity).alter_columns({"path": old, "rename": new}))
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # add_columns with an SQL expression fills every stored row. The new
        # column is nullable and LanceDB cannot make a nullable column
        # non-nullable ("Currently, you cannot change a nullable column to
        # non-nullable", alter_columns), and it has no column default: later
        # writes that omit the field store null (disclosed in TUNING.md), so
        # the series is labelled emulated: filled, not required.
        lit = "'" + str(field.default).replace("'", "''") + "'"
        _retry(lambda: self._table(entity).add_columns({field.name: f"arrow_cast({lit}, '{ARROW_CAST[field.type]}')"}))
        return Support.EMULATED  # filled on the server, but neither required nor defaulted for later writes

    def create_index(self, entity: str, field: str) -> None:
        # create_scalar_index on the loaded table; it returns once the index
        # is committed, and readers keep the previous version meanwhile.
        _retry(lambda: self._scalar_index(self._table(entity), field))

    def index_usable(self, entity: str, field: str) -> bool:
        return any(list(getattr(ix, "columns", []) or []) == [field] for ix in self._table(entity).list_indices())

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        """Documents as rows: the table is created from the first document
        (Arrow infers its types), and every later batch is one Table.add. A
        batch the table schema refuses (a field whose type changed, a field
        the schema does not have) is retried document by document, so each
        document is accepted or refused by LanceDB itself; refused documents
        are not stored, counted in a method check. Returns the documents
        stored."""
        import pyarrow as pa

        def refusal(e: Exception) -> bool:
            # Arrow cannot convert the batch to the table's types (client side,
            # before the append), or LanceDB refuses it against the schema.
            return isinstance(e, pa.ArrowException) or bool(REJECTED.search(str(e)))

        n = refused = 0
        first: Optional[str] = None
        for chunk in batched(docs, batch_size):
            rows = [dict(d) for d in chunk]
            with _LOCK:
                if label not in self.db.table_names():
                    self.db.create_table(label, data=rows[:1])
                    first = f"{label} created from its first document"
                    n, rows = n + 1, rows[1:]
            if not rows:
                continue
            try:
                self._table(label).add(rows)
                n += len(rows)
            except Exception as e:  # noqa: BLE001 - only a schema refusal is retried per document
                if not refusal(e):
                    raise
                for r in rows:
                    try:
                        self._table(label).add([r])
                        n += 1
                    except Exception as e1:  # noqa: BLE001
                        if not refusal(e1):
                            raise
                        refused += 1
        if first or refused:
            self.method_check(True, f"{label}: {refused} of {len(docs)} documents refused by the table schema (types and fields fixed by the first document)")
        return n

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        import pyarrow as pa

        self.db.create_table(table, schema=pa.schema([pa.field(c, getattr(pa, ARROW_TYPES[t])()) for c, t in columns.items()]), exist_ok=True)

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        n = 0
        t = self._table(table)
        for chunk in batched(rows, batch_size):
            t.add([dict(r) for r in chunk])
            n += len(chunk)
        return n

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        import pyarrow as pa
        from pyarrow import csv as pcsv

        types = {c: getattr(pa, ARROW_TYPES[t])() for c, t in columns.items()}
        data = pcsv.read_csv(path, convert_options=pcsv.ConvertOptions(column_types=types))
        self.db.create_table(table, data=data)
        return data.num_rows

    def count(self, table: str) -> int:
        return self._table(table).count_rows() if table in self.db.table_names() else 0
