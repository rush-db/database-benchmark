"""The adapter contract every system implements.

An adapter translates the suite's portable workload (vectors with payloads,
documents, nested JSON, rows, graphs, and a small filter language) into one
system's own API, following that vendor's documented best practice. Workload
code never talks to a database directly.

Rules that keep the comparison honest (see CHARTER.md):

* Every method an adapter cannot serve natively raises :class:`NotSupported`.
  The report shows "not supported", never 0 or "slow".
* :attr:`Adapter.support` labels how each feature is served: built-in,
  extension, client-side (computed in the harness) or emulated (expressed with
  a general mechanism, e.g. recursive CTEs for traversals).
* Results are returned as the suite's integer ids (``doc_id`` / ``node_id``),
  so recall and correctness are computed the same way for every system.
"""

from __future__ import annotations

import enum
import time
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional, Sequence


class Support(str, enum.Enum):
    BUILTIN = "built-in"
    EXTENSION = "extension"
    CLIENT_SIDE = "client-side"
    EMULATED = "emulated"
    PREVIEW = "preview"
    NOT_SUPPORTED = "not supported"


class NotSupported(Exception):
    """The system has no way to serve this operation (reported, never scored)."""


# --- Portable filter language -------------------------------------------------
#
# A filter is a nested tuple tree, small enough that every adapter can translate
# it without ambiguity:
#
#   ("eq", field, value)            field == value
#   ("in", field, [v1, v2, ...])    field is one of the values
#   ("range", field, lo, hi)        lo <= field < hi   (either bound may be None)
#   ("and", f1, f2, ...)
#
# Fields are flat payload keys. Values are str, int, float or bool.

Filter = tuple


def filter_fields(f: Optional[Filter]) -> list[str]:
    if f is None:
        return []
    op = f[0]
    if op == "and":
        out: list[str] = []
        for sub in f[1:]:
            out += filter_fields(sub)
        return out
    return [f[1]]


def matches(f: Optional[Filter], payload: dict) -> bool:
    """Evaluate a filter in Python: the oracle every adapter is checked against."""
    if f is None:
        return True
    op = f[0]
    if op == "and":
        return all(matches(sub, payload) for sub in f[1:])
    v = payload.get(f[1])
    if op == "eq":
        return v == f[2]
    if op == "in":
        return v in f[2]
    if op == "range":
        lo, hi = f[2], f[3]
        if v is None:
            return False
        return (lo is None or v >= lo) and (hi is None or v < hi)
    raise ValueError(f"unknown filter op {op!r}")


# --- Workload records ---------------------------------------------------------

@dataclass(frozen=True)
class VectorItem:
    doc_id: int
    vector: Sequence[float]
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class VectorCollectionSpec:
    name: str
    dims: int
    metric: str = "cosine"  # cosine | dot | l2
    index: str = "hnsw"  # hnsw | flat | ivf | diskann | dynamic | none
    index_params: dict[str, Any] = field(default_factory=dict)
    payload_fields: dict[str, str] = field(default_factory=dict)  # name -> str|int|float|bool
    indexed_payload_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class VectorSeries:
    """One labelled index configuration and its search-parameter sweep."""

    label: str  # shown on the page, e.g. "hnsw", "exact", "ivf_flat", "hnsw (defaults)"
    index: str  # passed to VectorCollectionSpec.index
    build: dict[str, Any]  # passed to VectorCollectionSpec.index_params
    sweep: list[dict[str, Any]]  # each dict is passed as vector_search(params=...)
    exact: bool = False  # vector_search(exact=True): the system's exact mode
    support: Support = Support.BUILTIN
    # What the ANN index stores and compares: "none" (full-precision vectors)
    # or the compression, e.g. "int8", "binary", "f16", "rq8", "sq8". Quantized
    # and full-precision series are placed separately (CHARTER §6); a re-score
    # against full-precision vectors does not make a series unquantized.
    quantization: str = "none"
    # Documented server settings this series needs at startup (environment
    # variables of the system's container), e.g. a graph precision that only a
    # server setting selects. The area runs the series on a new, empty stack
    # started with them and brings the default stack back afterwards; the
    # settings are recorded on every row of the series.
    server_env: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Doc:
    doc_id: int
    title: str
    body: str
    vector: Optional[Sequence[float]] = None
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class TextCollectionSpec:
    name: str
    dims: Optional[int] = None  # set when documents also carry vectors (hybrid)
    analyzer: str = "default"  # default | english
    metric: str = "cosine"


@dataclass(frozen=True)
class AggQuery:
    """A group-by over one flat table/label.

    ``group_by`` may be empty (a global aggregate). ``aggs`` maps an output
    name to (function, field) with function in count|sum|avg|min|max|count_distinct;
    ``field`` is None for count(*).
    """

    table: str
    group_by: tuple[str, ...]
    aggs: dict[str, tuple[str, Optional[str]]]
    filter: Optional[Filter] = None


@dataclass(frozen=True)
class GraphSpec:
    name: str
    node_label: str = "Person"
    edge_type: str = "KNOWS"
    directed: bool = False


@dataclass
class SchemaDescription:
    """What a system reports about its own contents, normalised for scoring."""

    labels: dict[str, dict[str, set[str]]]  # label -> field -> set of type names
    raw_bytes: int  # size of the raw introspection response(s)
    round_trips: int
    raw_sample: str = ""  # the full raw response text (tokens are counted on it; 4 KB is published)


@dataclass(frozen=True)
class FieldDef:
    """One declared field of a schema-first entity (schema area, series 2-6)."""

    name: str
    type: str  # int | float | str | bool
    required: bool = False  # NOT NULL / mandatory / existence
    unique: bool = False
    default: Any = None


@dataclass(frozen=True)
class EntityDef:
    name: str
    key: str  # primary key / record id field
    fields: tuple[FieldDef, ...]
    indexes: tuple[str, ...] = ()  # secondary indexes (single field)


@dataclass(frozen=True)
class RelationDef:
    """A foreign key (relational) or a relationship type (graph): source.field
    references target's key. Graph systems create a relationship `name` from
    each source record to the target record."""

    name: str
    source: str
    field: str
    target: str


@dataclass(frozen=True)
class SchemaDef:
    entities: tuple[EntityDef, ...]
    relations: tuple[RelationDef, ...] = ()

    def entity(self, name: str) -> EntityDef:
        return next(e for e in self.entities if e.name == name)


# Rules a schema can ask the system to enforce (series 2: one rule at a time).
ENFORCE_RULES = ("type", "required", "unique")


class Rejected(Exception):
    """A write the system refused because it violates the declared schema."""


@dataclass
class SchemaFacts:
    """A clean schema description as canonical facts (series 3), derived only
    from the system's own introspection response (raw text kept for review):

    ("entity", E), ("field", E, f), ("type", E, f, t), ("key", E, f),
    ("required", E, f), ("unique", E, f), ("index", E, f),
    ("relation", source, target): a foreign key from source to target, or a
    relationship type between the two labels
    """

    facts: set[tuple]
    raw_bytes: int
    round_trips: int
    raw_sample: str = ""


# --- The adapter --------------------------------------------------------------

# The settle limit (METHOD.md §1): how long an adapter waits for an index to
# become ready, a background build or schema change to finish, or a setting to
# apply. One value per scale (SCALES["settle_s"]), set by the runner before
# any adapter connects and recorded in env.json; with the request timeout it is
# the only limit the suite applies.
_SETTLE_S = 600.0


def set_settle_limit(seconds: float) -> None:
    global _SETTLE_S
    _SETTLE_S = float(seconds)


def settle_s() -> float:
    return _SETTLE_S


# Infrastructure limits (METHOD.md §1): outside every measured series, the same
# at every scale, recorded in env.json (limits).
INFRA_LIMITS = {
    "duckdb_worker_start_s": 120.0,  # the DuckDB worker process opens its socket
    "duckdb_worker_close_s": 60.0,  # the worker exits after close, else it is killed
}


class Adapter:
    """Base class. Subclasses override what their system supports."""

    #: short id used on the command line and in results ("rushdb", "qdrant", ...)
    name: str = ""
    #: durability class used for this adapter's write runs (CHARTER §4): A | B | C
    durability: str = "B"
    #: how each feature is served; keys are feature ids listed in disciplines/*/spec.md
    support: dict[str, Support] = {}

    def __init__(self, endpoint: dict[str, Any]):
        self.endpoint = endpoint

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        raise NotImplementedError

    def close(self) -> None:
        pass

    def reset(self) -> None:
        """Drop everything this suite created, so each discipline starts empty."""
        raise NotImplementedError

    def server_version(self) -> str:
        return "unknown"

    # Checks an adapter makes on its own route (a plan uses the documented
    # scan, an index has the storage it claims). The harness records them as
    # outcome checks of the series that was running (disciplines/common.py).
    def method_check(self, ok: bool, detail: str) -> None:
        self.__dict__.setdefault("_method_checks", []).append((ok, detail))

    def take_method_checks(self) -> list[tuple[bool, str]]:
        out = self.__dict__.get("_method_checks", [])
        self._method_checks: list[tuple[bool, str]] = []
        return out

    # The cheapest request on the adapter's own client and connection. Timed
    # as the client round-trip floor recorded next to every area's latencies
    # (CHARTER §12); `noop_route` says what it sends.
    noop_route = "not measured"

    def noop(self) -> None:
        raise NotSupported("no-op round trip")

    # vector search & metadata filtering ---------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list["VectorSeries"]:
        """The index configurations this system is measured with, each its own
        labelled series. Default: an exact series and HNSW with the suite's
        ef sweep. Adapters override with their vendor's index types and the
        name of their own search-breadth parameter (TUNING.md cites the source)."""
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw", "hnsw", {"m": 16, "ef_construction": 128}, [{"ef": ef} for ef in ef_sweep]),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        raise NotSupported("vector search")

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        raise NotSupported("vector search")

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        """Build or wait for indexes after the load, as the vendor recommends."""

    def vector_build_info(self, spec: VectorCollectionSpec) -> dict[str, Any]:
        """What the system reports about the index it built (for example the
        precision of its graph segments), recorded on the series' load row."""
        return {}

    def vector_search(
        self,
        spec: VectorCollectionSpec,
        query: Sequence[float],
        k: int,
        *,
        filter: Optional[Filter] = None,
        exact: bool = False,
        params: Optional[dict[str, Any]] = None,
    ) -> list[int]:
        raise NotSupported("vector search")

    def filter_query(self, spec: VectorCollectionSpec, filter: Filter, limit: int) -> list[int]:
        """Pure metadata filter, no vector ranking. Returns matching doc ids."""
        raise NotSupported("metadata filter")

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        raise NotSupported("text search")

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        raise NotSupported("text search")

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        pass

    def text_search(self, spec: TextCollectionSpec, query: str, k: int) -> list[int]:
        raise NotSupported("text search")

    def hybrid_search(
        self,
        spec: TextCollectionSpec,
        query: str,
        vector: Sequence[float],
        k: int,
        *,
        fusion: str = "rrf",
        rrf_k: int = 60,
    ) -> list[int]:
        """Built-in fusion only. The harness does client-side fusion itself
        from text_search + vector-on-docs results when this raises NotSupported."""
        raise NotSupported("built-in hybrid search")

    def doc_vector_search(self, spec: TextCollectionSpec, vector: Sequence[float], k: int) -> list[int]:
        """Vector leg over the text collection, used for client-side fusion."""
        raise NotSupported("vector search over documents")

    # schema operations --------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        raise NotSupported("schema introspection")

    def add_field(self, table: str, field: str, type_name: str) -> None:
        """Schema change: make a new field writable (no-op for schemaless systems)."""

    # schema-first operations (schema area, series 2-6; disciplines/schema/spec.md).
    # Each uses the system's documented best route; a rule or operation the
    # system cannot serve raises NotSupported, and one the harness has to carry
    # out with general writes (a batched backfill) is labelled emulated by
    # returning Support.EMULATED from the change methods.
    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        """Declare every entity of `schema` (fields, types, keys, relations,
        secondary indexes) the way the system declares a schema. `enforce` names
        the rules (ENFORCE_RULES) that must make the system reject a violating
        write; raise NotSupported(rule) if it cannot enforce one."""
        raise NotSupported("declared schema")

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        """One write, committed. Raise Rejected when the system refuses it for a
        schema violation (any other failure raises its own exception)."""
        raise NotSupported("single-record insert")

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        """Bulk load into a declared entity (relations included where the
        schema has them); returns the number of records stored."""
        raise NotSupported("bulk insert into a declared schema")

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        """Point read by key; None when absent. Field names as currently stored."""
        raise NotSupported("point read")

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        """Delete these records by key (absent keys are ignored). Not measured:
        the schema area removes its probe's writes with it after each series,
        so every change runs on the same row count."""
        raise NotSupported("delete by key")

    #: time.monotonic() by which a schema-area change must finish (the settle
    #: limit, set by the harness for the duration of a change); emulated
    #: changes that loop on the client stop there (check_deadline).
    deadline: Optional[float] = None

    def check_deadline(self, what: str) -> None:
        if self.deadline is not None and time.monotonic() > self.deadline:
            raise TimeoutError(f"{what} not done within the settle limit ({settle_s():.0f} s)")

    def describe_clean(self) -> SchemaFacts:
        """Describe the declared schema with the system's best introspection."""
        raise NotSupported("schema introspection")

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        """Change a populated field's type, converting stored values."""
        raise NotSupported("type change")

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        raise NotSupported("field rename")

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        """Add a field that every record must have, filled with field.default."""
        raise NotSupported("add a required field")

    def create_index(self, entity: str, field: str) -> None:
        """Start building a secondary index on loaded data (may return before it is usable)."""
        raise NotSupported("secondary index")

    def index_usable(self, entity: str, field: str) -> bool:
        """True once the index serves queries (status ready / used by the planner)."""
        raise NotSupported("index status")

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        """Load nested JSON documents however the system models them (documented
        in TUNING.md). Returns the number of top-level documents stored."""
        raise NotSupported("JSON ingest")

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        """Load a flat CSV with the system's own bulk route. Returns rows stored."""
        raise NotSupported("CSV ingest")

    def create_table(self, table: str, columns: dict[str, str]) -> None:
        """Schema-first series: declare the table/collection before loading."""

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        raise NotSupported("row insert")

    def count(self, table: str) -> int:
        raise NotSupported("count")

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        raise NotSupported("aggregations")

    # traversals ---------------------------------------------------------------
    # Why an adapter that overrides load_graph only to refuse it has no
    # traversals; with it (or without an override) the area records its series
    # as not supported without loading the graph, and a host running only such
    # systems never fetches it.
    no_graph: str = ""

    @classmethod
    def graph_supported(cls) -> bool:
        return cls.load_graph is not Adapter.load_graph and not cls.no_graph

    def load_graph(self, spec: GraphSpec, nodes: Sequence[dict], edges: Sequence[tuple[int, int]]) -> None:
        raise NotSupported("graph")

    def neighbourhood(self, spec: GraphSpec, node_id: int, hops: int) -> set[int]:
        """Distinct node ids reachable in 1..hops steps, excluding the start."""
        raise NotSupported("traversal")

    def shortest_path_len(self, spec: GraphSpec, a: int, b: int, max_hops: int = 6) -> Optional[int]:
        raise NotSupported("shortest path")

    def filtered_neighbourhood(self, spec: GraphSpec, node_id: int, hops: int, filter: Filter) -> set[int]:
        raise NotSupported("traversal with filter")


def batched(items: Sequence[Any] | Iterable[Any], n: int) -> Iterable[list[Any]]:
    buf: list[Any] = []
    for x in items:
        buf.append(x)
        if len(buf) >= n:
            yield buf
            buf = []
    if buf:
        yield buf
