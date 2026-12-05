"""The method's own rules (METHOD.md): places and ties, the request timeout,
method versions and `rbench verify`.
No Docker, no network."""

from __future__ import annotations

import importlib.util
import json
import os
import time

import pytest

from test_core import _env, _provenance


def _rank_places():
    path = os.path.join(os.path.dirname(__file__), "..", "scripts", "rank-places.py")
    spec = importlib.util.spec_from_file_location("rank_places", path)
    rp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rp)
    return rp


def _per(**tasks):
    """label -> {"vector": {"t": (median, min, max, LOW)}}"""
    return {label: {"vector": {"t": (sorted(v)[1], min(v), max(v), -1)}} for label, v in tasks.items()}


def test_overlapping_ranges_share_the_better_place():
    rp = _rank_places()
    per = _per(a=(1.0, 1.1, 1.2), b=(1.15, 1.25, 1.3), c=(2.0, 2.1, 2.2))
    got = rp.places(per, ["a", "b", "c"])
    # a and b overlap (1.15 <= 1.2): both first; c is clearly behind both.
    assert got["a"]["vector"] == (1, 1) and got["b"]["vector"] == (1, 1) and got["c"]["vector"] == (3, 1)


def test_a_one_percent_gap_is_not_a_place_once_the_noise_floor_is_set():
    rp = _rank_places()
    per = _per(a=(1.00, 1.00, 1.00), b=(1.01, 1.01, 1.01))
    assert rp.places(per, ["a", "b"])["b"]["vector"][0] == 2  # ranges alone: apart
    rp.NOISE_FLOOR["vector"] = 0.05
    try:
        assert rp.places(per, ["a", "b"])["b"]["vector"][0] == 1
    finally:
        rp.NOISE_FLOOR.clear()


def test_higher_is_better_tasks_use_the_same_rule():
    rp = _rank_places()
    per = {"a": {"text": {"t": (0.70, 0.69, 0.71, 1)}}, "b": {"text": {"t": (0.65, 0.64, 0.66, 1)}}}
    got = rp.places(per, ["a", "b"])
    assert got["a"]["text"][0] == 1 and got["b"]["text"][0] == 2


@pytest.mark.parametrize("bad", [{"errors": 1}, {"wrong": True}, {"support": "not supported"}, {"support": "out of scope"}])
def test_errors_wrong_and_unsupported_get_no_place(bad):
    rp = _rank_places()
    g = {"metrics": {"p50_ms": [1.0, 1.1, 1.2], "recall_at_10": [0.99] * 3}, "support": "built-in", "errors": 0, "wrong": False, "reps": {1, 2, 3}, "quantization": "none"}
    good = rp.metrics({"vector": {"exact": g}})
    assert good["vector"]["exact p50"][:3] == (1.1, 1.0, 1.2)
    assert "vector" not in rp.metrics({"vector": {"exact": {**g, **bad}}})


def test_a_request_over_the_timeout_is_an_error_never_slow(monkeypatch, tmp_path):
    from rbench.disciplines import common
    from rbench.harness.results import Recorder, load, summarize

    rec = Recorder(str(tmp_path / "x.jsonl"), "r", "x", "vector", 1, "dev")
    ctx = common.Ctx(adapter=object(), rec=rec, scale="dev", params={})
    monkeypatch.setattr(common, "REQUEST_TIMEOUT_S", 0.01)
    common.guarded(ctx, "slow request", lambda: common.timed(lambda: time.sleep(0.03)))
    monkeypatch.setattr(common, "REQUEST_TIMEOUT_S", 60.0)
    common.guarded(ctx, "fine", lambda: (common.timed(lambda: None), rec.measure("fine", {"p50_ms": 1.0})))
    rec.close()
    s = summarize(load(str(tmp_path / "x.jsonl")))["x"]["vector"]
    assert s["slow request"]["errors"] and "request timeout" in s["slow request"]["errors"][0]
    assert s["slow request"]["metrics"] == {}  # nothing measured, so nothing drawn as slow
    assert s["fine"]["support"] == "built-in" and not s["fine"]["errors"]


def test_method_version_is_read_from_method_md():
    from rbench.harness.env import method_version

    assert method_version() == "method-v1.1"


def test_report_refuses_mixed_or_missing_method_versions_and_timeouts(tmp_path):
    for d in "abc":
        (tmp_path / d).mkdir()
    assert "method version not recorded" in _provenance(tmp_path / "a", {"a": _env(method=None)})["not_publishable_because"]
    assert "systems ran under different method versions" in _provenance(tmp_path / "b", {"a": _env(), "b": _env(method="method-v1.1")})["not_publishable_because"]
    assert "systems ran with different request timeouts" in _provenance(tmp_path / "c", {"a": _env(), "b": _env(timeout=1.0)})["not_publishable_because"]


def test_verify_recomputes_the_summary_and_checks_pins(tmp_path):
    from rbench.harness.results import write_summary
    from rbench.harness.systems import ROOT
    from rbench.harness.verify import verify

    import subprocess

    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    locked = open(os.path.join(ROOT, "systems", "qdrant", "digests.lock")).read().split()
    e = _env(commit=head, digest=locked[1])
    e["systems"] = {"qdrant": {"images": {locked[0]: locked[1]}, "on_registry": {locked[0]: True}, "vendor_reviewed": False}}
    (tmp_path / "env-qdrant.json").write_text(json.dumps(e))
    (tmp_path / "qdrant.jsonl").write_text(json.dumps({"run": "r", "system": "qdrant", "area": "vector", "rep": 1, "scale": "dev", "series": "exact", "kind": "measure", "support": "built-in", "metrics": {"p50_ms": 1.0}}) + "\n")
    write_summary(str(tmp_path))
    assert verify(str(tmp_path)) == []
    # A row added after the summary was written: the stored summary no longer matches.
    with open(tmp_path / "qdrant.jsonl", "a") as fh:
        fh.write(json.dumps({"run": "r", "system": "qdrant", "area": "vector", "rep": 2, "scale": "dev", "series": "exact", "kind": "measure", "support": "built-in", "metrics": {"p50_ms": 9.0}}) + "\n")
    assert any("results differ" in p for p in verify(str(tmp_path)))
    # A digest that is not the one in digests.lock.
    e["systems"]["qdrant"]["images"][locked[0]] = "qdrant/qdrant@sha256:" + "0" * 64
    (tmp_path / "env-qdrant.json").write_text(json.dumps(e))
    assert any("digests.lock has" in p for p in verify(str(tmp_path)))


def test_settle_limit_is_per_scale_and_recorded():
    from rbench.disciplines.common import SCALES
    from rbench.harness.env import _timeouts

    assert SCALES["dev"]["settle_s"] == 600 and SCALES["full"]["settle_s"] > 600
    assert _timeouts("full")["settle_s"] == SCALES["full"]["settle_s"]
    assert _timeouts("dev")["request_timeout_s"] == 60.0


def test_provenance_refuses_mixed_settle_limits(tmp_path):
    a, b = _env(), _env()
    a["limits"] = dict(a["limits"], settle_s=600)
    b["limits"] = dict(b["limits"], settle_s=7200)
    assert "systems ran with different settle limits" in _provenance(tmp_path, {"a": a, "b": b})["not_publishable_because"]


def test_every_wait_uses_the_settle_limit():
    """No adapter or area keeps a fixed wait cap of its own (METHOD.md §1): the
    request timeout and the settle limit are the only limits."""
    import re

    from rbench.adapters import base
    from rbench.disciplines.common import Ctx, settle_limit

    root = os.path.join(os.path.dirname(__file__), "..", "rbench")
    fixed = re.compile(r"(timeout\w*\s*[:=][^\n]*?\b\d{3,}(\.\d+)?\b|Timeout\(\s*\d{3,}|awaitIndexes\(\d+|range\(\d{3,}\))")
    hits = []
    for d in ("adapters", "disciplines"):
        for name in sorted(os.listdir(os.path.join(root, d))):
            if name.endswith(".py"):
                for i, line in enumerate(open(os.path.join(root, d, name), encoding="utf-8"), 1):
                    if fixed.search(line.split("#")[0]) and "RBENCH_REQUEST_TIMEOUT_S" not in line:
                        hits.append(f"{d}/{name}:{i}: {line.strip()}")
    assert not hits, hits
    old = base.settle_s()
    try:
        base.set_settle_limit(7200)
        assert base.settle_s() == 7200.0
        ctx = Ctx(adapter=None, rec=None, scale="full", params={})
        assert settle_limit(ctx) == 7200.0
    finally:
        base.set_settle_limit(old)


def test_infrastructure_limits_are_recorded_and_harness_waits_use_the_settle_limit():
    import re

    from rbench.adapters.base import INFRA_LIMITS
    from rbench.harness.env import _timeouts

    assert _timeouts("dev")["infrastructure"] == INFRA_LIMITS
    root = os.path.join(os.path.dirname(__file__), "..", "rbench", "harness")
    for name in ("ops.py", "systems.py", "runner.py"):
        src = open(os.path.join(root, name), encoding="utf-8").read()
        assert not re.search(r"(timeout\s*[:=][^\n#]*?\b\d{3,}|monotonic\(\) \+ \d{3,})", src), name


def test_ops_results_have_the_same_provenance_and_verify(tmp_path):
    from rbench.harness.results import write_summary
    from rbench.harness.verify import check_summary

    rows = [{"system": "a", "startup_s": 1.2, "recovery_s": 0.8, "data_intact": True}]
    (tmp_path / "ops.json").write_text(json.dumps(rows))
    e = _env()
    (tmp_path / "env-a.json").write_text(json.dumps(dict(e, systems={"a": e["systems"]["x"]})))
    summary = json.loads(open(write_summary(str(tmp_path))).read())
    assert summary["ops"] == rows and "a" in summary["provenance"]["systems"]
    assert check_summary(str(tmp_path)) == []
    (tmp_path / "ops.json").write_text(json.dumps([dict(rows[0], recovery_s=0.1)]))  # edited after the report
    assert "summary.json ops differ from ops.json" in check_summary(str(tmp_path))
    (tmp_path / "env-a.json").unlink()
    assert any("has no env-a.json" in p for p in check_summary(str(tmp_path)))
