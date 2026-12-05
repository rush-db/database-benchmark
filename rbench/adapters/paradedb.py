"""PostgreSQL 18 + ParadeDB pg_search 0.27: the BM25 column for PostgreSQL.

Text is BM25 from the ParadeDB index (`USING paradedb`, `|||` match
disjunction, `pdb.score`). Vectors use ParadeDB's own vector index over
pgvector's `vector` type (a beta feature since 0.25, labelled preview), and
filtered vector search pushes the filter into that index scan (filter-aware
vector search, 0.27.0). Hybrid search is the single SQL statement ParadeDB
documents (docs/reference/hybrid/rrf.mdx): both legs read the same index and
are fused in one round trip. Other areas are served by the pgvector column.

Method checks from the replies to paradedb/paradedb discussion #7611
(systems/paradedb/TUNING.md): the recall baseline is a PostgreSQL scan and
distance sort with no ParadeDB index; `paradedb.vector_info` is read after
every index build and after the VACUUM that follows; the first query of each
shape is EXPLAINed for `TopKScanExecState`; each query vector is its own
statement.
"""

from __future__ import annotations

from typing import Any, Sequence

from ._postgres import DIST_OPS, PostgresAdapter, hybrid_sql, q, where_sql
from .base import NotSupported, Support, TextCollectionSpec, VectorCollectionSpec, VectorSeries, filter_fields

TOKENIZER = {"default": "pdb.unicode_words", "english": "pdb.unicode_words('stemmer=english')"}
# paradedb.vector_cluster_max_probe in 0.27.0: an integer probe budget "in
# units of an average cluster's search cost, adjusted for filter selectivity",
# 1-1000000, default 100 (docs/reference/vector/tuning.mdx and
# pg_search common/src/gucs.rs at v0.27.0; in 0.26.x it was a fraction, so
# re-check on every re-pin). A filter scales the budget by 0.1 + 0.9 x
# selectivity, so the top points keep selective filters probing widely.
PROBE_SWEEP = [10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 20000]
DEFAULT_MAX_PROBE = 100
# paradedb.vector_clustering_threshold default (docs/reference/configuration.mdx).
CLUSTERING_THRESHOLD_DEFAULT = 500
FIELD = "embedding"


class ParadeDBAdapter(PostgresAdapter):
    name = "paradedb"
    extensions = ("vector", "pg_search")
    filter_strategy = (
        "filter pushed into the ParadeDB index scan (filter-aware vector search, 0.27.0); "
        "fields outside the index are rechecked by PostgreSQL after the scan"
    )
    text_scoring = "BM25"
    text_analyzers = ("default", "english")  # unicode_words, and unicode_words + English Snowball stemmer
    support = {
        "vector.docs": Support.PREVIEW,  # ParadeDB vector index: beta
        "filter.vector": Support.PREVIEW,
        "filter.only": Support.EXTENSION,
        "text.bm25": Support.EXTENSION,
        "hybrid": Support.EMULATED,  # one SQL statement fusing two index scans; no fusion operator
    }

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self._planned: set[tuple] = set()

    def reset(self) -> None:
        super().reset()
        self._planned.clear()

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # The ANN series comes first among the non-exact ones: the filtering
        # area builds its collection with it.
        return [
            # The recall baseline (#7611): pgvector's distance operator over a
            # PostgreSQL scan and sort, no ParadeDB index on the table.
            VectorSeries("exact (PostgreSQL scan, distance sort; no ParadeDB index)", "none", {}, [{}], exact=True, support=Support.EXTENSION),
            VectorSeries(
                "paradedb vector index (beta)", "paradedb", {}, [{"max_probe": p} for p in PROBE_SWEEP], support=Support.PREVIEW, quantization="vendor default"
            ),
            # The same index with flat vector storage, kept as its own series
            # (#7611), not as the baseline: vector_info must report every
            # segment flat and unquantized, or the series fails its check.
            VectorSeries("paradedb index, flat vector storage", "paradedb", {"flat": True}, [{}], support=Support.PREVIEW),
        ]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        if spec.index not in ("paradedb", "none"):
            raise NotSupported(f"{spec.index} index")
        super().create_vector_collection(spec)

    def _index_name(self, table: str) -> str:
        return f"{table}_pdb"

    def _create_index(self, table: str, cols: list[str], flat: bool, opts: str = "") -> None:
        """CREATE INDEX ... USING paradedb. With `flat`, the session's
        paradedb.vector_clustering_threshold ("segment document-count
        threshold at which merged vector storage switches from flat to IVF",
        docs/reference/configuration.mdx) is set above the row count for the
        build, so no merged segment is clustered; it is put back afterwards.
        vector_info confirms the storage after the build."""
        if flat:
            n = self.rows(f"SELECT count(*) FROM {q(table)}")[0][0]
            self.set_guc("paradedb.vector_clustering_threshold", n + 1)
        try:
            self.exec(f"CREATE INDEX {q(self._index_name(table))} ON {q(table)} USING paradedb ({', '.join(cols)}){f' WITH ({opts})' if opts else ''}")
        finally:
            self.set_guc("paradedb.vector_clustering_threshold", CLUSTERING_THRESHOLD_DEFAULT)

    def _check_vector_info(self, table: str, flat: bool, when: str) -> None:
        """paradedb.vector_info (docs/reference/sql-functions.mdx): one row per
        segment. Flat storage: every segment `flat` and unquantized. Clustered:
        at least one `ivf` segment, or the ANN series measures no ANN index."""
        rows = self.rows(
            "SELECT vector_format, quantized, count(*), sum(vector_num_vectors) FROM paradedb.vector_info(%s::regclass, %s) GROUP BY 1, 2 ORDER BY 1, 2",
            [f"{q(self._index_name(table))}", FIELD],
        )
        seen = ", ".join(f"{fmt}{' quantized' if qz else ''} {n} segments / {int(v)} vectors" for fmt, qz, n, v in rows) or "no segments"
        ok = bool(rows) and (all(fmt == "flat" and not qz for fmt, qz, _, _ in rows) if flat else any(fmt == "ivf" for fmt, _, _, _ in rows))
        self.method_check(ok, f"paradedb.vector_info {table} {when}: {seen} (expected {'all flat, unquantized' if flat else 'ivf segments'})")

    def _build(self, table: str, cols: list[str], flat: bool, opts: str = "") -> None:
        # Index after the load, then VACUUM ANALYZE (ParadeDB performance
        # tuning: "running a manual VACUUM immediately after large bulk loads").
        self._create_index(table, cols, flat, opts)
        self._check_vector_info(table, flat, "after CREATE INDEX")
        self.exec(f"VACUUM ANALYZE {q(table)}")
        self._check_vector_info(table, flat, "after VACUUM")

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        t = q(spec.name)
        if spec.index == "none":
            self.exec(f"ANALYZE {t}")
            return
        _, ops = DIST_OPS[spec.metric]
        params = dict(spec.index_params)
        flat = bool(params.pop("flat", False))
        cols = ["doc_id", f"{FIELD} {ops}"]
        # Filtered fields go in the index ("every column you filter on must
        # also be part of the ParadeDB index", docs/reference/vector/querying.mdx);
        # text needs the literal tokenizer for = and IN to push down
        # (docs/reference/filtering/indexed.mdx).
        for f in spec.indexed_payload_fields:
            cols.append(f"({q(f)}::pdb.literal)" if spec.payload_fields.get(f) == "str" else q(f))
        self._build(spec.name, cols, flat, ", ".join(f"{k} = {v}" for k, v in params.items()))

    def _vector_sql(self, table: str, metric: str, filter, exact: bool) -> tuple[str, list[Any]]:
        op, _ = DIST_OPS[metric]
        where, wp = where_sql(filter)
        conds = ([] if exact else ["doc_id @@@ pdb.all()"]) + ([where] if filter is not None else [])
        sql = f"SELECT doc_id FROM {q(table)}{' WHERE ' + ' AND '.join(conds) if conds else ''} ORDER BY {FIELD} {op} %s::vector, doc_id LIMIT %s"
        return sql, wp

    def _check_plan(self, spec: VectorCollectionSpec, sql: str, args: list[Any], exact: bool, filter) -> None:
        """EXPLAIN the first query of each shape (docs/reference/vector/querying.mdx,
        "Verifying Pushdown"). The ParadeDB routes must show `TopKScanExecState`
        when every filtered field is in the index; the exact baseline must
        not use the ParadeDB scan at all."""
        key = (spec.name, exact, repr(filter))
        if key in self._planned:
            return
        self._planned.add(key)
        plan = "\n".join(r[0] for r in self.rows("EXPLAIN " + sql, args))
        topk = "TopKScanExecState" in plan
        pdb = "ParadeDB" in plan
        shape = f"{spec.name}, {'exact' if exact else 'index'}, filter {filter!r}"
        if exact:
            self.method_check(not pdb, f"plan ({shape}): {'ParadeDB custom scan' if pdb else 'PostgreSQL scan and sort'} (expected no ParadeDB scan)")
        elif set(filter_fields(filter)) <= set(spec.indexed_payload_fields):
            self.method_check(topk, f"plan ({shape}): {'TopKScanExecState' if topk else 'no TopKScanExecState'} (expected TopKScanExecState)")
        else:
            # Filtered fields outside the index: the docs say PostgreSQL rechecks
            # them after the scan. Recorded, not asserted.
            self.method_check(True, f"plan ({shape}, fields not in the index): {'TopKScanExecState' if topk else 'no TopKScanExecState'}")

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        exact = exact or spec.index == "none"
        self.set_guc("paradedb.enable_custom_scan", "off" if exact else "on")
        self.set_guc("enable_indexscan", "off" if exact else "on")
        if not exact:
            self.set_guc("paradedb.vector_cluster_max_probe", int((params or {}).get("max_probe", DEFAULT_MAX_PROBE)))
        sql, wp = self._vector_sql(spec.name, spec.metric, filter, exact)
        # One statement per query vector (#7611).
        args = [*wp, self._vec(query), k]
        self._check_plan(spec, sql, args, exact, filter)
        return [r[0] for r in self.rows(sql, args)]

    def filter_query(self, spec, filter, limit) -> list[int]:
        self.set_guc("paradedb.enable_custom_scan", "on")
        self.set_guc("enable_indexscan", "on")
        where, wp = where_sql(filter)
        return [r[0] for r in self.rows(f"SELECT doc_id FROM {q(spec.name)} WHERE doc_id @@@ pdb.all() AND {where} LIMIT %s", [*wp, limit])]

    # text ---------------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in TOKENIZER:
            raise NotSupported(f"{spec.analyzer} analyzer")
        emb = f", {FIELD} vector({spec.dims})" if spec.dims else ""
        self.exec(
            f"CREATE TABLE {q(spec.name)} (doc_id integer PRIMARY KEY, title text, body text, payload jsonb{emb}, "
            "content text GENERATED ALWAYS AS (coalesce(title, '') || ' ' || coalesce(body, '')) STORED)"
        )

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        # One ParadeDB index per table, built after the load (docs: "Deferring
        # Index Creation"); in hybrid it holds both the text and the vectors.
        cols = ["doc_id", f"(content::{TOKENIZER[spec.analyzer]})"]
        if not spec.dims:
            self._create_index(spec.name, cols, flat=False)
            self.exec(f"VACUUM ANALYZE {q(spec.name)}")
            return
        # Flat vector storage for the document collections, as on 0.26.x
        # (recall@10 1.0 on SciFact there, 0.77 clustered); TUNING.md says why
        # the 0.27.0 run re-measures this.
        cols.append(f"{FIELD} {DIST_OPS[spec.metric][1]}")
        self._build(spec.name, cols, flat=True)

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        sql = f"SELECT doc_id, pdb.score(doc_id) FROM {q(spec.name)} WHERE content ||| %s ORDER BY pdb.score(doc_id) DESC, doc_id LIMIT %s"
        return [(r[0], float(r[1])) for r in self.rows(sql, [query, k])]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        op, _ = DIST_OPS[spec.metric]
        self.set_guc("paradedb.enable_custom_scan", "on")
        sql = f"SELECT doc_id, {FIELD} {op} %s::vector AS d FROM {q(spec.name)} WHERE doc_id @@@ pdb.all() ORDER BY d, doc_id LIMIT %s"
        return [(r[0], -float(r[1])) for r in self.rows(sql, [self._vec(vector), k])]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        if not spec.dims:
            raise NotSupported("hybrid search without vectors")
        op = DIST_OPS[spec.metric][0]
        self.set_guc("paradedb.enable_custom_scan", "on")
        t = q(spec.name)
        sql, params = hybrid_sql(
            text_leg=f"SELECT doc_id AS id, pdb.score(doc_id) AS s FROM {t} WHERE content ||| %s ORDER BY pdb.score(doc_id) DESC, doc_id LIMIT %s",
            text_params=[query],
            vec_leg=f"SELECT doc_id AS id, -({FIELD} {op} %s::vector) AS s FROM {t} WHERE doc_id @@@ pdb.all() ORDER BY {FIELD} {op} %s::vector, doc_id LIMIT %s",
            vec_params=[self._vec(vector), self._vec(vector)],
            k=k,
            fusion=fusion,
            rrf_k=rrf_k,
        )
        return [r[0] for r in self.rows(sql, params)]
