"""Unit tests for the pieces every published number depends on. No Docker."""

import json
import math
import os

import numpy as np
import pytest

from rbench import fusion
from rbench.adapters.base import AggQuery, matches
from rbench.adapters.rushdb import RushDBAdapter, f32_vector
from rbench.datasets import synthetic
from rbench.metrics import latency_summary, ndcg_at_k, percentile, recall_at_k
from rbench.oracle import adjacency, aggregate_rows, bfs_filtered, bfs_neighbourhood, compare_agg, exact_knn, shortest_path_len


def test_recall():
    assert recall_at_k([1, 2, 3], [1, 2, 3], 3) == 1.0
    assert recall_at_k([1, 9, 8], [1, 2, 3], 3) == 1 / 3
    assert recall_at_k([], [], 10) == 1.0


def test_ndcg_matches_hand_computation():
    q = {1: 2, 2: 1}
    assert ndcg_at_k([1, 2], q) == 1.0
    dcg = 1 / math.log2(2) + 2 / math.log2(3)
    idcg = 2 / math.log2(2) + 1 / math.log2(3)
    assert abs(ndcg_at_k([2, 1], q) - dcg / idcg) < 1e-12
    assert ndcg_at_k([5, 6], q) == 0.0


def test_percentile_interpolates_like_numpy():
    xs = [1.0, 2.0, 3.0, 4.0, 10.0]
    for p in (0, 25, 50, 90, 99, 100):
        assert abs(percentile(xs, p) - float(np.percentile(xs, p))) < 1e-9
    assert latency_summary([])["n"] == 0


def test_rrf_definition():
    # doc 2 is rank 1 in leg A and rank 0 in leg B: 1/62 + 1/61 beats 1/61 alone
    out = fusion.rrf([[1, 2], [2, 3]], k=60, limit=3)
    assert out[0] == 2
    assert set(out) == {1, 2, 3}


def test_dbsf_flat_leg_is_half():
    out = fusion.dbsf([[(1, 5.0)], [(2, 0.9), (1, 0.1)]], limit=2)
    assert out[0] in (1, 2)


def test_filter_language():
    p = {"tenant": 3, "category": "books", "price": 9.5, "active": True}
    assert matches(("eq", "category", "books"), p)
    assert matches(("in", "tenant", [1, 3]), p)
    assert matches(("range", "price", None, 10.0), p)
    assert not matches(("range", "price", 9.5, 9.5), p)
    assert matches(("and", ("eq", "active", True), ("range", "price", 9.0, None)), p)


def test_exact_knn_ties_break_by_id():
    vs = synthetic.vector_set(200, 8, n_queries=5)
    truth = exact_knn(vs.items, vs.queries, 10)
    assert all(len(t) == 10 for t in truth)
    x = vs.matrix
    s = vs.queries[0] @ x.T
    assert truth[0][0] == int(np.argmax(s))


def test_filtered_knn_respects_filter():
    vs = synthetic.vector_set(300, 8, n_queries=3)
    f = ("eq", "category", "books")
    for row in exact_knn(vs.items, vs.queries, 10, filter=f):
        assert all(vs.items[d].payload["category"] == "books" for d in row)


def test_synthetic_is_deterministic():
    assert synthetic.vector_set(50, 4).items[7] == synthetic.vector_set(50, 4).items[7]
    assert synthetic.doc_set(40, 5).qrels == synthetic.doc_set(40, 5).qrels
    assert synthetic.social_graph(100) == synthetic.social_graph(100)


def test_doc_set_has_relevant_docs():
    ds = synthetic.doc_set(300, 20)
    assert sum(1 for r in ds.qrels.values() if r) >= 15


def test_aggregation_oracle_and_compare():
    rows = synthetic.trips(500)
    q = AggQuery("trips", ("payment",), {"n": ("count", None), "fare": ("sum", "fare")})
    want = aggregate_rows(rows, q)
    assert sum(r["n"] for r in want) == 500
    ok, _ = compare_agg(list(reversed(want)), want, q)
    assert ok
    bad = [dict(want[0], n=want[0]["n"] + 1)] + want[1:]
    assert not compare_agg(bad, want, q)[0]


def test_graph_oracles():
    adj = adjacency([(0, 1), (1, 2), (2, 3)])
    assert bfs_neighbourhood(adj, 0, 2) == {1, 2}
    assert shortest_path_len(adj, 0, 3) == 3
    assert shortest_path_len(adj, 0, 3, max_hops=2) is None
    nodes = {i: {"city": "Oslo" if i % 2 else "Riga"} for i in range(4)}
    assert bfs_filtered(adj, nodes, 0, 3, ("eq", "city", "Oslo")) == {1, 3}


def test_rushdb_predicate_translation():
    P = RushDBAdapter.predicate
    assert P(("eq", "a", 1)) == {"a": 1}
    assert P(("in", "a", [1, 2])) == {"a": {"$in": [1, 2]}}
    assert P(("range", "p", 1.0, None)) == {"p": {"$gte": 1.0}}
    assert P(("and", ("eq", "a", 1), ("range", "p", None, 5))) == {"a": 1, "p": {"$lt": 5}}
    assert P(("and", ("range", "p", 1, None), ("range", "p", None, 5))) == {"$and": [{"p": {"$gte": 1}}, {"p": {"$lt": 5}}]}


def test_rushdb_f32_vector_round_trips_every_bit():
    import base64
    import json

    # The example in RushDB's docs (indexes-and-search/vector-search.md).
    assert f32_vector([0.1, 1.0, 0.0]) == {"f32": "zczMPQAAgD8AAAAA"}
    edge = np.array([np.float32(1e-45), -0.0, np.finfo(np.float32).max, np.finfo(np.float32).tiny, 0.1, -1e-30, math.pi], dtype=np.float32)
    rows = np.random.default_rng(7).normal(size=(50, 1536)).astype(np.float32)
    for v in [edge, *rows]:
        # Decoded as the engine does (standard base64, little-endian f32), from
        # a numpy row and from the Python list a VectorItem carries.
        for sent in (v, v.tolist()):
            wire = json.loads(json.dumps(f32_vector(sent)))["f32"]
            got = np.frombuffer(base64.b64decode(wire, validate=True), dtype="<f4")
            assert got.tobytes() == v.astype("<f4").tobytes()
        # The JSON array the adapter sent before gives the engine the same bits.
        assert np.array(json.loads(json.dumps(v.tolist())), dtype=np.float32).tobytes() == v.tobytes()


def test_exact_knn_matrix_path_matches_naive():
    import numpy as np

    from rbench.adapters.base import VectorItem
    from rbench.datasets.synthetic import VectorItems
    from rbench.oracle import exact_knn

    rng = np.random.default_rng(3)
    x = rng.normal(size=(300, 8)).astype(np.float32)
    x[5] = x[9]  # a tie: the lower id must win
    q = np.vstack([x[9], rng.normal(size=(4, 8))]).astype(np.float32)
    payloads = [{"tenant": i % 3} for i in range(300)]
    lazy = VectorItems(x, payloads)
    plain = [VectorItem(i, x[i].tolist(), payloads[i]) for i in range(300)]
    for metric in ("cosine", "dot", "l2"):
        for f in (None, ("eq", "tenant", 2)):
            got = exact_knn(lazy, q, 10, metric, filter=f)
            assert got == exact_knn(plain, q, 10, metric, filter=f)
            keep = [i for i in range(300) if f is None or payloads[i]["tenant"] == 2]
            xs = x[keep]
            if metric == "cosine":
                s = (q / np.linalg.norm(q, axis=1, keepdims=True)) @ (xs / np.linalg.norm(xs, axis=1, keepdims=True)).T
            elif metric == "dot":
                s = q @ xs.T
            else:
                s = -((q[:, None, :] - xs[None, :, :]) ** 2).sum(-1)
            for row, g in zip(s, got):
                assert set(g) == {keep[j] for j in np.argsort(-row, kind="stable")[:10]}
    assert exact_knn(lazy, q[:1], 2, "cosine")[0][:2] == [5, 9]


def test_vector_items_view():
    import numpy as np

    from rbench.datasets.synthetic import VectorItems

    v = VectorItems(np.arange(12, dtype=np.float32).reshape(4, 3), [{"a": i} for i in range(4)])
    assert len(v) == 4 and v[2].vector == [6.0, 7.0, 8.0] and v[2].doc_id == 2
    assert [it.doc_id for it in v[1:3]] == [1, 2] and [it.payload["a"] for it in v] == [0, 1, 2, 3]


def test_rushdb_sends_json_vectors_unless_binary_is_asked(monkeypatch):
    from rbench.adapters.rushdb import wire_vector

    monkeypatch.delenv("RBENCH_VECTOR_WIRE", raising=False)
    assert wire_vector([0.5, 1.0]) == [0.5, 1.0]
    monkeypatch.setenv("RBENCH_VECTOR_WIRE", "binary")
    assert wire_vector([0.1, 1.0, 0.0]) == {"f32": "zczMPQAAgD8AAAAA"}


def test_mongodb_vectors_are_bindata_float32():
    from rbench.adapters.mongodb import bindata

    b = bindata([0.5, 1.0])
    assert b.subtype == 9
    assert b.as_vector().data == [0.5, 1.0]


def test_quantized_series_are_labelled():
    from rbench.adapters.milvus import MilvusAdapter
    from rbench.adapters.pgvector import PgvectorAdapter
    from rbench.adapters.qdrant import QdrantAdapter

    for cls in (QdrantAdapter, PgvectorAdapter, MilvusAdapter):
        series = cls({}).vector_series([16, 512])
        assert any(s.quantization == "none" and not s.exact for s in series)
        assert any(s.quantization != "none" for s in series)
        assert all(s.quantization == "none" for s in series if s.exact)


def test_pgvector_filter_sweep_keeps_iterative_scan():
    from rbench.adapters.pgvector import PgvectorAdapter

    a = PgvectorAdapter({})
    hnsw = next(s for s in a.vector_series([16, 64]) if s.label == "hnsw")
    assert a.filter_sweep(hnsw) == [{"ef_search": 16, "iterative_scan": "relaxed_order"}, {"ef_search": 64, "iterative_scan": "relaxed_order"}]


def test_rank_places_separates_quantized_and_write_classes():
    import importlib.util
    import os

    path = os.path.join(os.path.dirname(__file__), "..", "scripts", "rank-places.py")
    spec = importlib.util.spec_from_file_location("rank_places", path)
    rp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rp)

    def g(p50, recall=0.97, quant="none"):
        return {"metrics": {"p50_ms": [p50], "recall_at_10": [recall]}, "support": "built-in", "errors": 0, "wrong": False, "reps": {1}, "quantization": quant}

    area = {"hnsw ef=64": g(2.0), "hnsw + int8 ef=64": g(1.0, quant="int8"), "hnsw ef=16": g(0.5, recall=0.9)}
    assert rp.best_ann(area, quant=False) == 2.0
    assert rp.best_ann(area, quant=True) == 1.0
    assert rp.durability("qdrant") == "C" and rp.durability("rushdb@3.0.6") == "A"


def test_legacy_labels_say_whether_a_series_is_quantized():
    import importlib.util
    import os

    path = os.path.join(os.path.dirname(__file__), "..", "scripts", "mid-compare.py")
    spec = importlib.util.spec_from_file_location("mid_compare", path)
    mc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mc)

    def q(series):
        return mc.quantization({"series": series})

    assert q("hnsw (no quantization) candidates=64") == "none"
    assert q("hnsw (index defaults, f32) candidates=128") == "none"
    assert q("hnsw ef=64") == "none"
    assert q("hnsw (index defaults: binary quantization, expansion 3.0) candidates=64") == "labelled"
    assert q("hnsw + int8 scalar quantization (rescore, oversampling 2) hnsw_ef=64") == "labelled"
    assert q("hnsw (engine defaults, F16 graph, exact rerank) ef=128") == "labelled"
    assert q("hnsw + rq (8-bit, rescoreLimit 20, vendor defaults) ef=128") == "labelled"
    # a recorded field wins over the label
    assert mc.quantization({"series": "hnsw (no quantization)", "quantization": "int8"}) == "int8"


def _env(scale="dev", profile="workstation-12g", commit="a" * 40, dirty=False, digest="img@sha256:00", reviewed=False, registry=True,
         method="method-v1.0", timeout=60.0):
    return {
        "scale": scale, "harness_commit": commit, "harness_dirty": dirty, "profile": profile, "method_version": method,
        "host": {"cpu": "Test CPU", "cpus": 20, "mem_gb": 31.1, "disk": "nvme0n1 Test SSD 0 1.8T"},
        "limits": {"DB_CPUSET": "0-7", "DB_CPUS": "8", "DB_MEM": "12g", "request_timeout_s": timeout},
        "systems": {"x": {"images": {"img:1": digest}, "on_registry": {"img:1": registry}, "vendor_reviewed": reviewed}},
    }


def _provenance(tmp_path, envs):
    from rbench.harness.results import provenance
    for name, e in envs.items():
        e = dict(e, systems={name: e["systems"]["x"]})
        (tmp_path / f"env-{name}.json").write_text(json.dumps(e))
    return provenance(str(tmp_path))


def test_dev_scale_is_publishable_with_the_host_stated(tmp_path):
    p = _provenance(tmp_path, {"a": _env(), "b": _env(reviewed=True)})
    assert p["publishable"], p["not_publishable_because"]
    assert p["host"].startswith("dev scale (full scale is a future series), host profile workstation-12g: Test CPU")
    assert "12g" in p["host"] and "Test SSD" in p["host"]
    assert p["systems"]["a"]["vendor_reviewed"] == "no" and p["systems"]["b"]["vendor_reviewed"] == "yes"


def test_provenance_refuses_mixed_or_unpinned_runs(tmp_path):
    cases = {
        "smoke": ({"a": _env(scale="smoke")}, "smoke scale (or unrecorded scale)"),
        "mixed": ({"a": _env(), "b": _env(scale="full")}, "systems ran at different scales"),
        "noprofile": ({"a": _env(profile=None)}, "host profile not recorded"),
        "dirty": ({"a": _env(dirty=True)}, "uncommitted or unrecorded harness"),
        "commits": ({"a": _env(), "b": _env(commit="b" * 40)}, "systems ran on different harness commits"),
        "local": ({"a": _env(digest="local")}, "image not pinned by a registry digest"),
        # a local build's repo@sha256 RepoDigest (containerd store) is not a registry digest
        "local-build": ({"a": _env(), "b": _env(registry=False)}, "image digest not found on its registry (local build or unchecked)"),
        "release": ({"a": dict(_env(), release_check=True)}, "release check (RBENCH_RELEASE_CHECK), never published"),
        "unchecked": ({"a": dict(_env(), systems={"x": {"images": {"img:1": "img@sha256:00"}}})}, "image digest not found on its registry (local build or unchecked)"),
    }
    for d, (envs, reason) in cases.items():
        (tmp_path / d).mkdir()
        assert reason in _provenance(tmp_path / d, envs)["not_publishable_because"], d


def test_on_registry_asks_the_registry(monkeypatch):
    import subprocess
    from rbench.harness import systems
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0 if cmd[-1].endswith("pulled") else 1, "", "")
    monkeypatch.setattr(systems.subprocess, "run", run)
    assert systems.on_registry("repo@sha256:pulled")
    assert not systems.on_registry("repo@sha256:built")
    assert not systems.on_registry("local") and len(calls) == 2
    assert calls[0][:4] == ["docker", "buildx", "imagetools", "inspect"]


def test_surrealdb_hint_names_the_most_selective_field_index():
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.surrealdb import SurrealDBAdapter
    a = SurrealDBAdapter({})
    sent = []
    counts = {"active": 50_000, "category": 10_000, "price": 30_000}
    a.q = lambda sql, vars=None: sent.append(sql) or next(n for f, n in counts.items() if f"WHERE {f}" in sql or f"WHERE ({f}" in sql)
    spec = VectorCollectionSpec(name="bench_filter", dims=4, metric="cosine", index="hnsw", payload_fields=("active", "category", "price"))
    f = ("and", ("eq", "active", True), ("eq", "category", "music"), ("range", "price", None, 100.0))
    assert a._hint(spec, f) == "WITH INDEX bench_filter_category"
    assert a._hint(spec, f) == "WITH INDEX bench_filter_category" and len(sent) == 3  # cached
    assert any(label.startswith("WITH INDEX hint") for label, _, _ in (a.vector_series([16, 64]) and a.filter_routes()))


def test_client_floor_is_recorded_and_never_placed():
    from rbench.disciplines.common import FLOOR_SERIES, client_floor

    class Rec:
        rows = []
        def measure(self, series, metrics, support="built-in", **extra):
            self.rows.append((series, metrics, support, extra))

    class Fake:
        noop_route = "fake ping"
        calls = 0
        def noop(self):
            Fake.calls += 1

    class Ctx:
        adapter, rec = Fake(), Rec()

    client_floor(Ctx, warmup=2, n=10)
    series, metrics, support, extra = Rec.rows[0]
    assert series == FLOOR_SERIES and support == "client" and extra["route"] == "fake ping" and Fake.calls == 12
    assert "p50_ms" in metrics


def test_pgvector_family_sends_float32_arrays():
    from rbench.adapters.age import AGEAdapter
    from rbench.adapters.paradedb import ParadeDBAdapter
    from rbench.adapters.pgvector import PgvectorAdapter
    for cls in (PgvectorAdapter, ParadeDBAdapter):
        v = cls({})._vec([0.1, 0.2])
        assert isinstance(v, np.ndarray) and v.dtype == np.float32
    assert AGEAdapter({})._vec([0.5]) == "[0.5]"  # no pgvector: a text literal


def test_surrealdb_cbor_tags_read_like_json():
    import pytest
    cbor2 = pytest.importorskip("cbor2")
    from rbench.adapters.surrealdb import _cbor_tag
    doc = cbor2.dumps({"a": cbor2.CBORTag(8, ["bench", 7]), "b": cbor2.CBORTag(6, None), "c": [1.5]})
    assert cbor2.loads(doc, tag_hook=_cbor_tag) == {"a": "bench:7", "b": None, "c": [1.5]}


def test_neo4j_ann_query_vector_is_float32_vector():
    import pytest
    pytest.importorskip("neo4j")
    from rbench.adapters.neo4j import Neo4jAdapter
    a = Neo4jAdapter({})
    sent = {}
    a._run = lambda q, p=None: sent.update(p) or []
    a._vindex = lambda label: "v"
    a._ann("Doc", [0.25, 0.5], 10, 40, None)
    assert type(sent["q"]).__name__ == "Vector" and str(sent["q"].dtype).endswith("F32")


def test_embedded_provenance_is_pinned_by_package(tmp_path):
    def env(installed="0.22.3", on_pypi=True):
        e = _env()
        e["systems"] = {"x": {"images": {}, "deployment": "embedded", "label": "L (embedded: no network hop)",
                              "package": {"pinned": "lib==0.22.3", "installed": installed, "on_pypi": on_pypi}}}
        return e
    ok = _provenance(tmp_path, {"a": env()})
    assert ok["publishable"], ok["not_publishable_because"]
    assert ok["systems"]["a"]["deployment"] == "embedded" and ok["systems"]["a"]["label"].endswith("(embedded: no network hop)")
    reason = "embedded package not pinned, not installed at the pinned version, or not on PyPI"
    for d, e in {"drift": env(installed="0.22.4"), "pypi": env(on_pypi=False)}.items():
        (tmp_path / d).mkdir()
        assert reason in _provenance(tmp_path / d, {"a": e})["not_publishable_because"], d


def test_ladybug_is_embedded_and_labelled():
    from rbench.harness.systems import container_ids, load_system, up
    s = load_system("ladybug")
    assert s.embedded and s.package == "ladybug==0.23.1" and not s.images
    assert s.label == "LadybugDB (embedded: no network hop)"
    assert up(s) == 0.0 and container_ids(s) == []
    assert not load_system("neo4j").embedded


def test_ladybug_translations():
    import pyarrow as pa
    from rbench.adapters.ladybug import LadybugAdapter, arrow_ddl, literal_where
    f = ("and", ("eq", "category", 'mu"sic'), ("in", "tenant", [1, 2]), ("range", "price", None, 100.0), ("eq", "active", True))
    assert literal_where(f) == 'n.category = "mu\\"sic" AND n.tenant IN [1, 2] AND n.price < 100.0 AND n.active = true'
    t = pa.Table.from_pylist([{"id": 1, "orders": [{"order_id": 1, "items": [{"sku": "a", "price": 1.5}]}]}]).schema
    assert arrow_ddl(t.field("orders").type) == "STRUCT(order_id INT64, items STRUCT(sku STRING, price DOUBLE)[])[]"
    assert arrow_ddl(pa.list_(pa.float32(), 4)) == "FLOAT[4]"
    assert str(LadybugAdapter._infer([1, "2", None])) == "int64"  # a drifting field keeps its first type
    st = LadybugAdapter._schema_type
    assert [st("SERIAL"), st("DOUBLE"), st("STRING"), st("BOOL"), st("STRUCT(a INT64)[]"), st("STRUCT(a INT64)")] == ["number", "number", "string", "boolean", "array", "object"]


def test_embedded_scope_caps_memory_and_cpus(monkeypatch):
    from rbench import cli
    calls = []
    monkeypatch.setattr(cli.subprocess, "call", lambda cmd: calls.append(cmd) or 0)
    monkeypatch.setenv("DB_MEM", "2g")
    monkeypatch.setenv("RBENCH_EMBEDDED_HARNESS_MEM", "1g")
    monkeypatch.setenv("DB_CPUSET", "12-13")
    monkeypatch.setenv("LOADGEN_CPUSET", "14-15")
    monkeypatch.setenv("RBENCH_EMBEDDED_SCOPE", "0")  # restored after the test; _embedded_scope sets it
    assert cli._embedded_scope(["smoke", "ladybug"]) == 0
    cmd = calls[0]
    assert cmd[:4] == ["systemd-run", "--user", "--scope", "--quiet"]
    assert f"MemoryMax={3 << 30}" in cmd and "MemorySwapMax=0" in cmd and "AllowedCPUs=12-13,14-15" in cmd
    assert cmd[-2:] == ["smoke", "ladybug"]


def test_vendor_binary_is_pinned_by_sha256(tmp_path):
    def env(matches=True):
        e = _env()
        e["systems"]["x"]["binary"] = {"url": "https://example/relate", "pinned": "ab", "sha256": "ab" if matches else "cd", "matches": matches}
        return e
    assert _provenance(tmp_path, {"a": env()})["publishable"]
    (tmp_path / "bad").mkdir()
    assert "vendor binary missing or its sha256 differs from the pin" in _provenance(tmp_path / "bad", {"a": env(False)})["not_publishable_because"]


def test_fetch_binary_refuses_a_file_that_is_not_the_pin(tmp_path, monkeypatch):
    import hashlib
    import pytest
    from rbench.harness import systems
    s = systems.load_system("relate")
    assert s.binary["path"].startswith(".bin/") and not s.embedded
    monkeypatch.setattr(systems, "ROOT", str(tmp_path))
    good = b"vendor binary"
    served = {"body": good}
    monkeypatch.setattr(systems.urllib.request, "urlretrieve", lambda url, path: open(path, "wb").write(served["body"]))
    s.binary = dict(s.binary, sha256=hashlib.sha256(good).hexdigest())
    path = systems.fetch_binary(s)
    assert open(path, "rb").read() == good and systems.binary_pin(s)["matches"]
    open(path, "wb").write(b"tampered")
    served["body"] = b"other build"
    with pytest.raises(RuntimeError):
        systems.fetch_binary(s)
    assert not systems.binary_pin(s)["matches"]


def test_relate_routes():
    import pytest
    pytest.importorskip("neo4j")
    from rbench.adapters.relate import RelateAdapter
    a = RelateAdapter({})
    series = a.vector_series([16, 64])
    assert [s.exact for s in series] == [True, False] and all(s.quantization == "none" for s in series)
    assert "no ANN" in series[1].label and series[1].sweep == [{}]
    sent = []
    a._run = lambda q, p=None: sent.append((q, p)) or []
    a._ann("Doc", [0.25, 0.5], 10, 40, ("eq", "category", "music"))
    q, p = sent[-1]
    assert "SEARCH x IN (VECTOR INDEX Doc_embedding FOR $q WHERE x.category = $f0 LIMIT 10)" in q
    assert p["q"] == [0.25, 0.5] and p["f0"] == "music"  # plain list: Relate speaks Bolt 4.4/5.4, no packed Vector
    a._create_vector_index("Doc", 4, "cosine", {"m": 16}, ("category",))
    assert "WITH [n.category]" in sent[-1][0] and "hnsw" not in sent[-1][0]


def test_relate_reset_deletes_in_bounded_batches():
    import pytest
    pytest.importorskip("neo4j")
    from rbench.adapters.relate import RelateAdapter
    a = RelateAdapter({})
    left = [25_000]
    sent = []

    def run(q, p=None):
        sent.append(q)
        if "DETACH DELETE" in q:
            n = min(10_000, left[0])
            left[0] -= n
            return [{"c": n}]
        return []
    a._run = run
    a.reset()
    deletes = [q for q in sent if "DETACH DELETE" in q]
    assert left[0] == 0 and len(deletes) == 4 and all("LIMIT 10000" in q and "IN TRANSACTIONS" not in q for q in deletes)


def test_guarded_records_adapter_method_checks():
    from rbench.adapters.base import Adapter
    from rbench.disciplines.common import guarded

    class Rec:
        checks = []
        def check(self, series, ok, detail=""):
            self.checks.append((series, ok, detail))

    class Ctx:
        adapter, rec = Adapter({}), Rec()

    guarded(Ctx, "s1", lambda: Ctx.adapter.method_check(False, "plan has no TopK"))
    guarded(Ctx, "s2", lambda: None)
    assert Rec.checks == [("s1", False, "plan has no TopK")]


def test_paradedb_027_routes():
    import pytest
    pytest.importorskip("psycopg")
    from rbench.adapters.base import VectorCollectionSpec
    from rbench.adapters.paradedb import ParadeDBAdapter
    a = ParadeDBAdapter({})
    series = a.vector_series([16])
    assert series[0].exact and series[0].index == "none"  # the recall baseline has no ParadeDB index (#7611)
    assert [s.label for s in series if not s.exact][0] == "paradedb vector index (beta)"  # filtering builds with it
    assert all(isinstance(p["max_probe"], int) for p in series[1].sweep)  # 0.27.0: an integer probe budget
    sql, wp = a._vector_sql("t", "cosine", ("and", ("eq", "category", "music"), ("range", "price", None, 100.0)), exact=False)
    assert sql.startswith('SELECT doc_id FROM "t" WHERE doc_id @@@ pdb.all() AND (') and wp == ["music", 100.0]
    sql, _ = a._vector_sql("t", "cosine", None, exact=True)
    assert "@@@" not in sql and "WHERE" not in sql
    sent = []
    a.exec = lambda s, p=None: sent.append(s)
    a.rows = lambda s, p=None: [("ivf", True, 4, 2000)] if "vector_info" in s else [(2000,)]
    spec = VectorCollectionSpec("t", 4, index="paradedb", payload_fields={"category": "str", "tenant": "int"}, indexed_payload_fields=("category", "tenant"))
    a.finish_vector_load(spec)
    assert 'USING paradedb (doc_id, embedding vector_cosine_ops, ("category"::pdb.literal), "tenant")' in sent[0]
    assert [ok for ok, _ in a.take_method_checks()] == [True, True]  # vector_info after CREATE INDEX and after VACUUM
    a.finish_vector_load(VectorCollectionSpec("t", 4, index="paradedb", index_params={"flat": True}))
    assert [ok for ok, _ in a.take_method_checks()] == [False, False]  # flat series with ivf segments fails


def test_runner_recovers_from_a_dead_stack(tmp_path, monkeypatch):
    import json, sys, types
    from rbench.harness import runner

    calls = []
    dead = iter(["rbench-x-1 exited, exit code 137, OOM-killed", "", ""])  # checked before every repetition after the first
    monkeypatch.setattr(runner, "up", lambda s: calls.append("up") or 0.0)
    monkeypatch.setattr(runner, "down", lambda s: calls.append("down"))
    monkeypatch.setattr(runner, "stack_dead", lambda s: next(dead))
    monkeypatch.setattr(runner, "container_ids", lambda s: [])
    monkeypatch.setattr(runner, "client_floor", lambda ctx: None)
    monkeypatch.setattr(runner, "write_summary", lambda out: None)
    monkeypatch.setattr(runner.envmod, "write", lambda *a: None)
    monkeypatch.setattr(runner.envmod, "capture", lambda *a: {})
    mod = types.ModuleType("fake_discipline")
    mod.run = lambda ctx: None
    monkeypatch.setitem(sys.modules, "fake_discipline", mod)
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "vector", "fake_discipline")
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "filtering", "fake_discipline")
    monkeypatch.setenv("RBENCH_FRESH_STACK", "area")

    class A:
        def connect(self): pass
        def reset(self): pass
        def close(self): pass

    class S:
        name, title, areas, extra, embedded = "x", "X", ["vector", "filtering"], {}, False
        def make_adapter(self): return A()
        def areas_at(self, scale): return self.areas

    failures = runner.run_system(S(), runner.RunOptions(reps=2, areas=["vector", "filtering"], out_dir=str(tmp_path)))
    rows = [json.loads(l) for l in open(tmp_path / "x.jsonl")]
    done = [(r["area"], r["rep"]) for r in rows if r["kind"] == "area_done"]
    assert done == [("vector", 1), ("vector", 2), ("filtering", 1), ("filtering", 2)]
    assert [r["rep"] for r in rows if r["kind"] == "error"] == [2] and "OOM-killed" in failures[0]
    # up at start, new stack after the dead rep, new stack for the next area, down at the end
    assert calls == ["up", "down", "up", "down", "up", "down"]


def test_runner_records_an_area_with_no_route_as_not_supported(tmp_path, monkeypatch):
    import json, sys, types
    from rbench.adapters.base import NotSupported
    from rbench.harness import runner

    monkeypatch.setattr(runner, "up", lambda s: 0.0)
    monkeypatch.setattr(runner, "down", lambda s: None)
    monkeypatch.setattr(runner, "container_ids", lambda s: [])
    monkeypatch.setattr(runner, "client_floor", lambda ctx: None)
    monkeypatch.setattr(runner, "write_summary", lambda out: None)
    monkeypatch.setattr(runner.envmod, "write", lambda *a: None)
    monkeypatch.setattr(runner.envmod, "capture", lambda *a: {})
    mod = types.ModuleType("fake_hybrid")

    def run(ctx):
        raise NotSupported("ranked text search")

    mod.run = run
    monkeypatch.setitem(sys.modules, "fake_hybrid", mod)
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "hybrid", "fake_hybrid")

    class A:
        def connect(self): pass
        def reset(self): pass
        def close(self): pass

    class S:
        name, title, areas, extra, embedded = "x", "X", ["hybrid"], {}, True
        def make_adapter(self): return A()
        def areas_at(self, scale): return self.areas

    failures = runner.run_system(S(), runner.RunOptions(reps=1, areas=["hybrid"], out_dir=str(tmp_path)))
    rows = [json.loads(l) for l in open(tmp_path / "x.jsonl")]
    assert not failures
    assert [(r["kind"], r["reason"]) for r in rows if r["kind"] == "not_supported"] == [("not_supported", "ranked text search")]


def test_smoke_only_settings_never_reach_a_measured_run(monkeypatch, capsys):
    from rbench import cli

    monkeypatch.setenv("RUSHDB_DISK_SPACE_THRESHOLD_PERCENT", "1")
    args = cli.argparse.Namespace(scale="dev", i_know=False, allow_dirty=True)
    assert cli.cmd_run(args) == 2 and "smoke runs only" in capsys.readouterr().err


def test_env_records_free_disk_at_start(monkeypatch):
    from rbench.harness import env

    monkeypatch.setattr(env, "_sh", lambda *a: "/")
    d = env.disk_at_start()
    assert d["path"] == "/" and 0 < d["free_gb"] <= d["total_gb"] and 0 < d["free_percent"] < 100


def test_a_finished_one_shot_init_is_not_a_dead_stack(monkeypatch):
    """Milvus and MongoDB run an init service that exits 0 once the stack is set
    up (allow_exited); every repetition after the first was restarted for it."""
    import subprocess
    from rbench.harness import systems

    states = {"init": "/x-init-1 exited 0 false", "db": "/x-db-1 running 0 false", "bad": "/x-init-1 exited 1 false", "oom": "/x-db-1 exited 0 true"}
    monkeypatch.setattr(systems, "_compose", lambda s, *a, **k: subprocess.CompletedProcess(a, 0, " ".join(ids), ""))
    monkeypatch.setattr(systems.subprocess, "run", lambda cmd, **k: subprocess.CompletedProcess(cmd, 0, states[cmd[2]], ""))

    class S:
        embedded = False
        extra = {"allow_exited": True}

    ids = ["init", "db"]
    assert systems.stack_dead(S()) == ""
    ids = ["bad", "db"]
    assert "exit code 1" in systems.stack_dead(S())
    ids = ["oom"]
    assert "OOM-killed" in systems.stack_dead(S())
    S.extra = {}
    ids = ["init", "db"]
    assert "exited, exit code 0" in systems.stack_dead(S())


def test_full_scale_vector_queries_are_held_out_of_the_corpus(monkeypatch):
    """The last 1,000 rows of the 1M dbpedia set are the queries, so the full
    corpus is the first 999,000 rows; a cut that would overlap is refused."""
    from types import SimpleNamespace

    import pytest

    import rbench.datasets as ds
    from rbench.disciplines.common import SCALES

    with pytest.raises(ValueError, match="overlap"):
        ds._dbpedia(1_000_000, 1_000)
    seen = []
    monkeypatch.setattr(ds, "_dbpedia", lambda n, q: seen.append((n, q)))
    ds.load_vectors(SimpleNamespace(scale="full", datasets={}, params=SCALES["full"]))
    assert seen == [(999_000, 1_000)]


def test_an_area_can_be_out_of_scope_at_one_scale():
    from rbench.harness.systems import load_system

    s = load_system("relate")
    assert "vector" in s.areas_at("dev") and "vector" not in s.areas_at("full") and "text" in s.areas_at("full")
    assert "does not fit" in s.out_of_scope_reason("vector", "full")
    assert load_system("neo4j").areas_at("full") == load_system("neo4j").areas


def test_merge_combines_identical_hosts_and_refuses_any_mismatch(tmp_path):
    from rbench.harness.merge import merge

    def source(name, systems, **kw):
        d = tmp_path / name
        d.mkdir()
        for s in systems:
            e = _env(**kw)
            (d / f"env-{s}.json").write_text(json.dumps(dict(e, systems={s: e["systems"]["x"]})))
            (d / f"{s}.jsonl").write_text(json.dumps({"kind": "area_done", "system": s, "area": "vector", "rep": 1, "series": "*", "ts": 0, "seconds": 1.0, "run": name, "scale": "dev"}) + "\n")
            (d / f"{s}.log").write_text("log\n")
        (d / "host.log").write_text("sample\n")
        return str(d)

    a, b = source("vm-a", ["qdrant"]), source("vm-b", ["neo4j"])
    merge(str(tmp_path / "all"), [a, b])
    out = sorted(os.listdir(tmp_path / "all"))
    assert {"env-qdrant.json", "env-neo4j.json", "qdrant.jsonl", "neo4j.jsonl", "host-vm-a.log", "host-vm-b.log", "merged.json", "summary.json"} <= set(out)
    assert json.load(open(tmp_path / "all" / "summary.json"))["provenance"]["publishable"]

    c = source("vm-c", ["chroma"], commit="c" * 40)
    with pytest.raises(ValueError, match="harness_commit"):
        merge(str(tmp_path / "bad"), [a, c])
    d = source("vm-d", ["qdrant"])
    with pytest.raises(ValueError, match="qdrant is in both"):
        merge(str(tmp_path / "dup"), [a, d])
    e = source("vm-e", ["milvus"], profile="gcp-n2-standard-16")
    with pytest.raises(ValueError, match="profile"):
        merge(str(tmp_path / "prof"), [a, e])


def test_every_compose_file_runs_its_locked_digest():
    from rbench.harness.systems import all_systems, compose_unpinned

    assert [p for s in all_systems() for p in compose_unpinned(s)] == []


def test_lock_pins_compose_to_the_digest(tmp_path, monkeypatch):
    from rbench.harness import systems
    from rbench.harness.systems import System, compose_unpinned, pin_compose

    monkeypatch.setattr(systems, "SYSTEMS_DIR", str(tmp_path))
    (tmp_path / "x").mkdir()
    (tmp_path / "x" / "compose.yml").write_text("services:\n  a:\n    image: repo/db:1.2\n  b:\n    image: repo/db:1.20\n")
    s = System(name="x", title="X", adapter="m:C", images=["repo/db:1.2"], licence="", durability="", areas=[], endpoint={}, ready={})
    (tmp_path / "x" / "digests.lock").write_text("repo/db:1.2 repo/db@sha256:" + "a" * 64 + "\n")
    assert compose_unpinned(s)  # still by tag
    pin_compose(s, {"repo/db:1.2": "repo/db@sha256:" + "a" * 64})
    text = (tmp_path / "x" / "compose.yml").read_text()
    assert "image: repo/db:1.2@sha256:" + "a" * 64 in text and "image: repo/db:1.20\n" in text
    assert compose_unpinned(s) == []
    pin_compose(s, {"repo/db:1.2": "repo/db@sha256:" + "b" * 64})  # a re-lock replaces the old digest
    assert "a" * 64 not in (tmp_path / "x" / "compose.yml").read_text() and compose_unpinned(s)


def _fake_runner(monkeypatch, calls):
    import sys, types
    from rbench.harness import runner

    monkeypatch.setattr(runner, "up", lambda s: calls.append("up") or 0.0)
    monkeypatch.setattr(runner, "down", lambda s: calls.append("down"))
    monkeypatch.setattr(runner, "stack_dead", lambda s: "")
    monkeypatch.setattr(runner, "container_ids", lambda s: [])
    monkeypatch.setattr(runner, "client_floor", lambda ctx: None)
    monkeypatch.setattr(runner, "write_summary", lambda out: None)
    monkeypatch.setattr(runner.envmod, "write", lambda *a: None)
    monkeypatch.setattr(runner.envmod, "capture", lambda *a: {})
    mod = types.ModuleType("fake_discipline")
    mod.run = lambda ctx: None
    monkeypatch.setitem(sys.modules, "fake_discipline", mod)
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "vector", "fake_discipline")
    return runner, mod


def test_runner_restarts_a_stack_that_does_not_answer(tmp_path, monkeypatch):
    import threading

    calls = []
    runner, _ = _fake_runner(monkeypatch, calls)
    monkeypatch.setattr(runner, "HANG_S", 0.2)
    hang = threading.Event()
    made = []

    class A:
        def __init__(self):
            self.hung = not made
            made.append(self)
        def connect(self): pass
        def noop(self):
            if self.hung:
                hang.wait(5)
        def reset(self): pass
        def close(self): pass

    class S:
        name, title, areas, extra, embedded = "x", "X", ["vector"], {}, False
        def make_adapter(self): return A()
        def areas_at(self, scale): return self.areas

    runner.run_system(S(), runner.RunOptions(reps=1, areas=["vector"], out_dir=str(tmp_path)))
    hang.set()
    rows = [json.loads(l) for l in open(tmp_path / "x.jsonl")]
    assert any("not answering" in r.get("error", "") for r in rows)
    assert calls == ["up", "down", "up", "down"] and len(made) == 2


def test_area_watchdog_stops_a_hung_area(tmp_path, monkeypatch):
    import threading

    calls, exits = [], []
    runner, mod = _fake_runner(monkeypatch, calls)
    monkeypatch.setattr(runner, "AREA_MAX_S", 0.2)
    stopped = threading.Event()
    monkeypatch.setattr(runner.os, "_exit", lambda code: exits.append(code) or stopped.set())
    mod.run = lambda ctx: stopped.wait(5)

    class A:
        def connect(self): pass
        def noop(self): pass
        def reset(self): pass
        def close(self): pass

    class S:
        name, title, areas, extra, embedded = "x", "X", ["vector"], {}, True
        def make_adapter(self): return A()
        def areas_at(self, scale): return self.areas

    try:
        runner.run_system(S(), runner.RunOptions(reps=1, areas=["vector"], out_dir=str(tmp_path)))
    except ValueError:
        pass  # the recorder was closed by the watchdog; in a real run the process is gone
    rows = [json.loads(l) for l in open(tmp_path / "x.jsonl")]
    assert exits == [5] and any("area limit" in r.get("error", "") for r in rows)
    assert any(r.get("stopped_by_watchdog") for r in rows)
    assert any(r["kind"] == "timed_out" and r["support"] == "timed out" and r["limit_s"] == 0.2 for r in rows)


def test_area_limits_file_sets_the_limit_per_system_and_area(tmp_path, monkeypatch):
    from rbench.harness import runner

    f = tmp_path / "limits.tsv"
    f.write_text("relate\tschema\t1800\nrelate\twrite\t900\nqdrant\tschema\t600\n")
    monkeypatch.setenv("RBENCH_AREA_LIMITS", str(f))
    monkeypatch.setattr(runner, "AREA_MAX_S", 7200.0)
    assert runner.area_limit("relate", "schema") == 1800 and runner.area_limit("qdrant", "schema") == 600
    assert runner.area_limit("relate", "vector") == 7200  # not listed: RBENCH_AREA_MAX_S


def test_a_timed_out_area_is_never_a_result(tmp_path, monkeypatch):
    import threading

    calls, exits = [], []
    runner, mod = _fake_runner(monkeypatch, calls)
    f = tmp_path / "limits.tsv"
    f.write_text("x\tvector\t0.2\n")
    monkeypatch.setenv("RBENCH_AREA_LIMITS", str(f))
    stopped = threading.Event()
    monkeypatch.setattr(runner.os, "_exit", lambda code: exits.append(code) or stopped.set())

    def hang(ctx):
        ctx.rec.measure("fast series", {"p50_ms": 1.0})
        stopped.wait(5)

    mod.run = hang

    class A:
        def connect(self): pass
        def noop(self): pass
        def reset(self): pass
        def close(self): pass

    class S:
        name, title, areas, extra, embedded = "x", "X", ["vector", "text"], {}, True
        def make_adapter(self): return A()
        def areas_at(self, scale): return self.areas

    try:
        runner.run_system(S(), runner.RunOptions(reps=1, areas=["vector", "text"], out_dir=str(tmp_path)))
    except ValueError:
        pass
    from rbench.harness.results import load, summarize

    rows = load(str(tmp_path / "x.jsonl"))
    out = summarize(rows)["x"]
    assert exits == [5]
    assert out["vector"]["*"]["support"] == "timed out" and "last series recorded: fast series" in out["vector"]["*"]["reason"]
    assert out["text"]["*"]["support"] == "not run (timed out)"


def test_budget_stop_records_unfinished_areas_as_not_run(tmp_path):
    import subprocess
    import sys

    from rbench.harness.results import load, summarize

    rows = [{"run": "r", "system": "qdrant", "area": a, "rep": rep, "scale": "full", "series": s, "kind": k, "ts": 0, **extra}
            for a, rep, s, k, extra in [
                ("vector", 1, "*", "area_done", {"seconds": 1}), ("vector", 2, "*", "area_done", {"seconds": 1}),
                ("vector", 3, "*", "area_done", {"seconds": 1}), ("filtering", 1, "*", "area_done", {"seconds": 1}),
                ("filtering", 2, "f", "measure", {"metrics": {"qps": 1.0}})]]
    (tmp_path / "qdrant.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    out = subprocess.run([sys.executable, "scripts/budget-stop.py", str(tmp_path), "qdrant", "3", "full", "7200"], capture_output=True, text=True, check=True).stdout.split()
    assert "filtering" in out and "vector" not in out and "text" in out
    s = summarize(load(str(tmp_path / "qdrant.jsonl")))["qdrant"]
    assert s["filtering"]["*"]["support"] == "not run (budget)" and "2.0 h" in s["filtering"]["*"]["reason"]
    assert "f" not in s["filtering"]  # partial repetitions are set aside, never summarised
    assert (tmp_path / "qdrant.budget-stopped.jsonl").exists()


def test_prepare_reads_only_the_datasets_its_areas_use():
    from rbench.datasets import fetch_names, prepare

    assert fetch_names("full", ["schema", "write", "aggregations"]) == []
    assert fetch_names("full", ["text", "traversals"]) == ["beir-scidocs", "ldbc-snb-sf100"]
    assert fetch_names("dev", ["vector", "filtering", "hybrid"]) == ["dbpedia-openai-1m", "beir-scidocs"]
    assert prepare("dev", ["schema", "text"]) == []  # neither the vector cut nor the graph is built


def test_embed_refuses_files_other_than_the_pinned_embeddings(tmp_path):
    import subprocess
    import sys

    d = tmp_path / "beir-scidocs"
    d.mkdir()
    for f in ["bge-small-en-v1.5.corpus.npy", "bge-small-en-v1.5.queries.npy", "bge-small-en-v1.5.queries.json", "bge-small-en-v1.5.model.json"]:
        (d / f).write_text("not the pinned bytes")
    r = subprocess.run([sys.executable, "datasets/embed.py", "beir-scidocs"], capture_output=True, text=True, env={**os.environ, "RBENCH_DATA": str(tmp_path)})
    assert r.returncode != 0 and "not the pinned embeddings" in r.stderr


def _container_system(areas):
    class A:
        def connect(self): pass
        def noop(self): pass
        def reset(self): pass
        def close(self): pass

    class S:
        name, title, extra, embedded = "x", "X", {}, False
        def make_adapter(self): return A()
        def areas_at(self, scale): return self.areas

    S.areas = areas
    return S()


def test_a_first_timeout_restarts_the_system_and_the_next_area_runs(tmp_path, monkeypatch):
    import sys
    import threading
    import types

    calls, exits = [], []
    runner, mod = _fake_runner(monkeypatch, calls)
    cut = threading.Event()
    monkeypatch.setattr(runner, "down", lambda s: calls.append("down") or cut.set())
    monkeypatch.setattr(runner, "_evidence", lambda s: "stats")
    monkeypatch.setattr(runner.os, "_exit", lambda code: exits.append(code))
    (tmp_path / "limits.tsv").write_text("x\tvector\t0.2\n")
    monkeypatch.setenv("RBENCH_AREA_LIMITS", str(tmp_path / "limits.tsv"))

    def hung(ctx):
        ctx.rec.measure("before the hang", {"p50_ms": 1.0})
        cut.wait(5)  # the call fails once the stack goes down
        ctx.rec.measure("after the cut", {"p50_ms": 0.1})  # not a result
        raise ConnectionError("connection reset")

    mod.run = hung
    text = types.ModuleType("fake_text")
    text.run = lambda ctx: ctx.rec.measure("text series", {"p50_ms": 2.0})
    monkeypatch.setitem(sys.modules, "fake_text", text)
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "text", "fake_text")
    runner.run_system(_container_system(["vector", "text"]), runner.RunOptions(reps=2, areas=["vector", "text"], out_dir=str(tmp_path)))
    from rbench.harness.results import load, summarize

    out = summarize(load(str(tmp_path / "x.jsonl")))["x"]
    assert exits == []
    assert out["vector"]["*"]["support"] == "timed out" and "after the cut" not in out["vector"]
    assert out["vector"]["*"]["errors"] and not any("ConnectionError" in e for e in out["vector"]["*"]["errors"])
    assert out["text"]["text series"]["reps"] == 2  # the next area ran, every repetition
    assert calls[-3:] == ["down", "up", "down"]  # restarted after the timeout; taken down at the end


def test_a_second_timeout_stops_the_system(tmp_path, monkeypatch):
    import sys
    import threading
    import types

    calls, exits = [], []
    runner, mod = _fake_runner(monkeypatch, calls)
    cut = threading.Event()
    stopped = threading.Event()

    def down(s):
        calls.append("down")
        cut.set()

    monkeypatch.setattr(runner, "down", down)
    monkeypatch.setattr(runner, "up", lambda s: calls.append("up") or cut.clear() or 0.0)
    monkeypatch.setattr(runner, "_evidence", lambda s: "stats")
    monkeypatch.setattr(runner.os, "_exit", lambda code: exits.append(code) or stopped.set())
    (tmp_path / "limits.tsv").write_text("x\tvector\t0.2\nx\ttext\t0.2\n")
    monkeypatch.setenv("RBENCH_AREA_LIMITS", str(tmp_path / "limits.tsv"))

    def hung(ctx):
        cut.wait(5)
        raise ConnectionError("connection reset")

    mod.run = hung
    text = types.ModuleType("fake_text2")
    text.run = lambda ctx: stopped.wait(5)  # hangs; the second timeout ends the process
    monkeypatch.setitem(sys.modules, "fake_text2", text)
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "text", "fake_text2")
    monkeypatch.setitem(runner.DISCIPLINE_MODULES, "hybrid", "fake_text2")
    try:
        runner.run_system(_container_system(["vector", "text", "hybrid"]),
                          runner.RunOptions(reps=1, areas=["vector", "text", "hybrid"], out_dir=str(tmp_path)))
    except ValueError:
        pass
    from rbench.harness.results import load, summarize

    out = summarize(load(str(tmp_path / "x.jsonl")))["x"]
    assert exits[:1] == [5]
    assert out["vector"]["*"]["support"] == "timed out" and out["text"]["*"]["support"] == "timed out"
    assert out["hybrid"]["*"]["support"] == "not run (timed out)"
