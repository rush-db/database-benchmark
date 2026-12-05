"""The documented quantized and reduced-precision series (METHOD.md §4): what
each adapter declares and the commands it would send. No servers."""

from __future__ import annotations

import numpy as np
import pytest

from rbench.adapters.base import NotSupported, VectorCollectionSpec


def _spec(index="hnsw", params=None, dims=4):
    return VectorCollectionSpec(name="v", dims=dims, metric="cosine", index=index, index_params=params or {}, payload_fields={}, indexed_payload_fields=())


def test_redis_declares_float16_and_svs_vamana_series():
    pytest.importorskip("redis")
    from rbench.adapters._redisearch import blob
    from rbench.adapters.redisdb import RedisAdapter

    a = RedisAdapter({})
    by = {s.label: s for s in a.vector_series([16, 64])}
    f16 = next(s for s in by.values() if s.build.get("TYPE") == "FLOAT16")
    svs = next(s for s in by.values() if s.index == "svs")
    assert f16.quantization == "f16" and svs.quantization == "sq8"
    assert svs.sweep == [{"SEARCH_WINDOW_SIZE": 16}, {"SEARCH_WINDOW_SIZE": 64}]
    field = a._vector_field(_spec("svs", svs.build), "svs", svs.build)
    assert field[:3] == ["embedding", "VECTOR", "SVS-VAMANA"] and field[field.index("COMPRESSION") + 1] == "LVQ8"
    assert a._vector_field(_spec("hnsw", f16.build), "hnsw", f16.build)[5] == "FLOAT16"
    assert len(blob([1.0, 2.0], "FLOAT16")) == 4 and len(blob([1.0, 2.0])) == 8
    assert np.frombuffer(blob([0.5, 2.0], "FLOAT16"), dtype=np.float16).tolist() == [0.5, 2.0]


def test_valkey_refuses_what_its_search_module_lacks():
    pytest.importorskip("redis")
    from rbench.adapters.valkey import ValkeyAdapter

    a = ValkeyAdapter({})
    a.search_version = (1, 2, 1)
    with pytest.raises(NotSupported, match="FLOAT32 only"):
        a._check_vector_type("hnsw", {"TYPE": "FLOAT16"})
    with pytest.raises(NotSupported, match="SVS-VAMANA"):
        a._check_vector_type("svs", {})
    a.search_version = (1, 3, 0)
    a._check_vector_type("hnsw", {"TYPE": "FLOAT16"})  # supported from 1.3
    assert not any(s.index == "svs" for s in a.vector_series([16]))


def test_surrealdb_declares_f16_hnsw_and_diskann():
    from rbench.adapters.surrealdb import SurrealDBAdapter

    a = SurrealDBAdapter({"url": "http://127.0.0.1:1"})
    sent = []
    a._define_index = lambda table, name, body: sent.append(body)
    a._wait_index = lambda table, name: None
    series = {s.label: s for s in a.vector_series([16])}
    f16 = next(s for s in series.values() if s.build.get("TYPE") == "F16")
    disk = next(s for s in series.values() if s.index == "diskann")
    assert f16.quantization == "f16" and disk.quantization == "sq8"
    a.finish_vector_load(_spec("hnsw", f16.build))
    a.finish_vector_load(_spec("diskann", disk.build))
    assert "HNSW DIMENSION 4" in sent[0] and sent[0].split("TYPE ")[1].startswith("F16")
    assert "DISKANN DIMENSION 4" in sent[1] and sent[1].endswith("TYPE F32")


def test_pgvector_binary_series_indexes_and_reranks():
    from rbench.adapters.pgvector import PgvectorAdapter

    a = PgvectorAdapter({})
    binary = next(s for s in a.vector_series([16, 64]) if s.quantization == "binary")
    sql, args = [], []
    a.exec = lambda s, p=None: sql.append(s)
    a.rows = lambda s, p=None: (sql.append(s), args.append(p), [(3,), (1,)])[2]
    a.set_guc = lambda n, v: None
    a._vec = lambda v: list(v)
    spec = _spec("hnsw", binary.build)
    a.finish_vector_load(spec)
    assert any("binary_quantize(embedding)::bit(4)" in s and "bit_hamming_ops" in s for s in sql)
    assert a.vector_search(spec, [0.1, 0.2, 0.3, 0.4], 2, params={"ef_search": 16}) == [3, 1]
    q = sql[-1]
    assert "<~> binary_quantize(" in q and q.rstrip().endswith("LIMIT %s") and "ORDER BY embedding <=>" in q
    assert args[-1][-3:] == [16, [0.1, 0.2, 0.3, 0.4], 2]  # 16 Hamming candidates, re-ranked to the top 2


def test_rushdb_declares_i8_default_and_f16_graph_series():
    """Graph precision is the server setting RUSHDB_VECTOR_GRAPH_SCALAR (i8 by
    default since 3.0.16, or f16): docs/manual/indexes-and-search/vector-search.md,
    "Graph precision", and the configuration reference's vector indexes table."""
    import os

    pytest.importorskip("rushdb")
    from rbench.adapters.rushdb import RushDBAdapter

    series = {s.label: s for s in RushDBAdapter({}).vector_series([16, 64])}
    i8 = series["hnsw (engine defaults, I8 graph, exact rerank)"]
    f16 = series["hnsw (F16 graph, exact rerank)"]
    assert i8.quantization == "int8" and not i8.server_env
    assert f16.quantization == "f16" and f16.server_env == {"RUSHDB_VECTOR_GRAPH_SCALAR": "f16"}
    assert f16.index == i8.index == "hnsw" and f16.sweep == i8.sweep
    assert not any(s.quantization == "none" and not s.exact for s in series.values())  # no full-precision ANN series
    for name in ("compose.yml", "compose.defaults.yml"):  # the defaults profile must not drop it
        compose = open(os.path.join(os.path.dirname(__file__), "..", "systems", "rushdb", name), encoding="utf-8").read()
        assert "RUSHDB_VECTOR_GRAPH_SCALAR: ${RUSHDB_VECTOR_GRAPH_SCALAR:-i8}" in compose, name


def test_series_with_server_settings_run_last_on_their_own_stack(monkeypatch):
    from rbench.adapters.base import VectorSeries
    from rbench.disciplines import vector
    from rbench.disciplines.common import Ctx

    events = []

    class A:
        def vector_series(self, sweep):
            return [VectorSeries("f16", "hnsw", {}, [{}], quantization="f16", server_env={"X": "f16"}),
                    VectorSeries("exact", "flat", {}, [{}], exact=True), VectorSeries("i8", "hnsw", {}, [{}], quantization="int8")]

        def close(self):
            events.append("close")

        def connect(self):
            events.append("connect")

    monkeypatch.setattr(vector, "load_vectors", lambda ctx: type("VS", (), {"items": [], "queries": [], "metric": "cosine"})())
    monkeypatch.setattr(vector, "exact_knn", lambda *a: [])
    monkeypatch.setattr(vector, "_run_series", lambda ctx, vs, truth, s, cold=False: events.append(f"run {s.label}"))
    ctx = Ctx(adapter=A(), rec=None, scale="smoke", params={"ef_sweep": [16]}, restack=lambda env: events.append(f"restack {env}"))
    vector.run(ctx)
    assert events == ["run exact", "run i8", "close", "restack {'X': 'f16'}", "connect", "run f16", "close", "restack {}", "connect"]


@pytest.mark.parametrize(("want", "reported", "ok"), [
    ("f16", {"f16": 3}, True),
    ("i8", {"i8": 2}, True),
    ("f16", {"f16": 2, "i8": 1}, False),  # a mixed graph: some segments built before the setting
    ("f16", {"i8": 3}, False),  # the setting did not take
    ("i8", None, False),  # graph not resident: nothing to verify
])
def test_rushdb_verifies_graph_precision_from_index_stats(want, reported, ok):
    """After the ANN graph is built, annLifecycle.graphScalars of the index stats
    must show only segments of the series' precision; otherwise the series is
    not verified (a failed check marks its numbers wrong). The counts go on the
    load row. docs/manual/indexes-and-search/vector-search.md, "Index status"."""
    pytest.importorskip("rushdb")
    from rbench.adapters.rushdb import RushDBAdapter

    a = RushDBAdapter({})
    seen = []

    def op(o):
        seen.append(o)
        d = o.get("describe") or {}
        if d.get("kind") == "indexes":
            return {"indexes": [{"state": "ready"}]}
        if d.get("kind") == "vectorIndex":
            return {"stats": {"annLifecycle": {"providerState": "memoryCached", "graphScalars": reported}}}
        return {"vectorSearch": {"mode": "ann"}, "records": []}

    a._op = op
    series = {s.quantization: s for s in a.vector_series([16])}
    spec = _spec("hnsw", series["int8" if want == "i8" else "f16"].build)
    a.finish_vector_load(spec)
    assert {"kind": "describe", "describe": {"kind": "vectorIndex", "name": "v-embedding"}} in seen
    [(got_ok, detail)] = a.take_method_checks()
    assert got_ok is ok and ("not verified" in detail) is not ok
    assert a.vector_build_info(spec) == {"graph_scalars": reported}  # null recorded too
    assert a.vector_build_info(spec) == {}  # once per build
