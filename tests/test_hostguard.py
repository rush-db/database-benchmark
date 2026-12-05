"""The busy-flag guard: make test, pytest and scripts/capped.sh refuse to start
while a flag exists. No servers."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from rbench.harness import hostguard

ROOT = os.path.join(os.path.dirname(__file__), "..")


@pytest.fixture
def flag(tmp_path, monkeypatch):
    f = tmp_path / ".busy"
    monkeypatch.setenv("RBENCH_BUSY_FLAGS", str(f))
    monkeypatch.setenv("RBENCH_BUSY_FLAGS_FILE", str(tmp_path / "none"))
    monkeypatch.delenv("RBENCH_FLAG_HOLDER", raising=False)
    return f


def test_busy_only_while_a_flag_exists(flag, tmp_path, monkeypatch):
    assert hostguard.busy() is None
    flag.touch()
    assert str(flag) in hostguard.busy()
    flag.unlink()
    # flags named in the config file count too
    cfg, other = tmp_path / "busy-flags", tmp_path / ".other"
    cfg.write_text(f"# comment\n{other}\n")
    monkeypatch.setenv("RBENCH_BUSY_FLAGS_FILE", str(cfg))
    assert hostguard.busy() is None
    other.touch()
    assert str(other) in hostguard.busy()


def test_conftest_hooks_stop_pytest(flag):
    import conftest

    conftest.pytest_configure(None)  # no flag: no stop
    flag.touch()
    with pytest.raises(pytest.exit.Exception, match="host busy"):
        conftest.pytest_configure(None)
    with pytest.raises(pytest.exit.Exception, match="host busy"):
        conftest.pytest_runtest_setup(None)


def test_entry_points_refuse_with_a_clear_message(flag):
    flag.touch()
    env = dict(os.environ)
    r = subprocess.run([sys.executable, "-m", "rbench.harness.hostguard"], cwd=ROOT, env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "host busy" in r.stderr
    r = subprocess.run(["bash", "scripts/capped.sh", "true"], cwd=ROOT, env=dict(env, PY=sys.executable), capture_output=True, text=True)
    assert r.returncode == 1 and "host busy" in r.stderr
    r = subprocess.run(["make", "-s", "test", f"PY={sys.executable}"], cwd=ROOT, env=env, capture_output=True, text=True)
    assert r.returncode != 0 and "host busy" in r.stderr


def test_the_holder_of_a_flag_is_not_stopped_by_it(flag, monkeypatch):
    flag.write_text("holder: benchmark\nfirst greenfield run\n")
    assert hostguard.busy()  # everyone else is stopped
    monkeypatch.setenv("RBENCH_FLAG_HOLDER", "engine")
    assert hostguard.busy()
    monkeypatch.setenv("RBENCH_FLAG_HOLDER", "benchmark")
    assert hostguard.busy() is None
    flag.write_text("an engine timed run\n")  # a flag with no holder stops everyone
    assert hostguard.busy()


class _Server:
    def __init__(self, v): self.v = v
    def connect(self): pass
    def close(self): pass
    def server_version(self): return self.v


def test_a_local_release_candidate_is_labelled_as_the_rc_never_by_its_binary(monkeypatch):
    """A local RC (such as the 3.0.16 RC, whose binary reported 3.0.15 until the
    bump at release): the label is the RC's, the binary's report is checked and
    kept apart, and any other report stops the run."""
    import dataclasses
    from rbench.harness import env, verify
    from rbench.harness.systems import load_system

    pre = {"version": "3.0.16 RC (unreleased, release/3.0.16 2d58d327)", "note": "local build", "binary_reports": "3.0.15"}
    s = dataclasses.replace(load_system("rushdb"), images=["rushdb/rushdb:3.0.16-local-4"], prerelease=pre, binary_reports="")
    assert s.label == "RushDB 3.0.16 RC (unreleased, release/3.0.16 2d58d327)" and "3.0.15" not in s.label
    monkeypatch.setattr(env, "image_digests", lambda s: {i: "rushdb/rushdb@sha256:60b4" for i in s.images})
    monkeypatch.setattr(env, "on_registry", lambda d: False)
    monkeypatch.setattr(env, "_binary_version", lambda s: "3.0.15")
    entry = env._system_entry(s)
    assert entry["label"] == s.label and entry["prerelease"]["binary_reported"] == "3.0.15"

    monkeypatch.undo()
    monkeypatch.setattr(type(s), "make_adapter", lambda self: _Server("3.0.16"))
    with pytest.raises(RuntimeError, match="not the pinned release candidate"):
        env._binary_version(s)

    # verify refuses an env.json whose label came from the binary
    monkeypatch.setattr(verify, "load_system", lambda n: s)
    monkeypatch.setattr(verify, "_locked", lambda n: {})
    import json, tempfile
    with tempfile.TemporaryDirectory() as d:
        for label in ("RushDB 3.0.15", s.label):
            json.dump({"systems": {"rushdb": {"label": label, "prerelease": {**s.prerelease, "binary_reported": "3.0.15"}}}}, open(f"{d}/env-rushdb.json", "w"))
            bad = [p for p in verify.check_pins(d) if "label" in p]
            assert bool(bad) is (label != s.label)


def test_the_published_rushdb_pin_checks_its_binary_reports_the_tag(monkeypatch, tmp_path):
    """RushDB runs the published 3.0.16: no RC label, and the running binary
    must report 3.0.16 (recorded as binary_reported); any other report stops
    the run, verify refuses an env.json with another, and a pin whose expected
    report differs from its image tag does not load."""
    import json
    from rbench.harness import env, systems, verify
    from rbench.harness.systems import load_system

    s = load_system("rushdb")
    assert s.images == ["rushdb/rushdb:3.0.16"] and s.binary_reports == "3.0.16"
    assert not s.prerelease and s.label == "RushDB"
    monkeypatch.setattr(type(s), "make_adapter", lambda self: _Server("3.0.16"))
    monkeypatch.setattr(env, "image_digests", lambda s: {i: "rushdb/rushdb@sha256:cbd2" for i in s.images})
    monkeypatch.setattr(env, "on_registry", lambda d: True)
    entry = env._system_entry(s)
    assert entry["binary_reported"] == "3.0.16" and "prerelease" not in entry
    monkeypatch.setattr(type(s), "make_adapter", lambda self: _Server("3.0.15"))
    with pytest.raises(RuntimeError, match="not the pinned release"):
        env._binary_version(s)

    monkeypatch.setattr(verify, "load_system", lambda n: s)
    monkeypatch.setattr(verify, "_locked", lambda n: {})
    for reported in ("3.0.15", "3.0.16"):
        json.dump({"systems": {"rushdb": {"label": s.label, "binary_reported": reported}}}, open(tmp_path / "env-rushdb.json", "w"))
        bad = [p for p in verify.check_pins(str(tmp_path)) if "binary reported" in p]
        assert bool(bad) is (reported != "3.0.16")

    d = tmp_path / "systems" / "rushdb"
    d.mkdir(parents=True)
    raw = open(os.path.join(s.dir, "system.toml")).read()
    (d / "system.toml").write_text(raw.replace('binary_reports = "3.0.16"', 'binary_reports = "3.0.15"'))
    monkeypatch.setattr(systems, "SYSTEMS_DIR", str(tmp_path / "systems"))
    with pytest.raises(ValueError, match="differs from the image tag"):
        load_system("rushdb")


def test_a_pin_under_two_weeks_old_is_not_publishable(tmp_path):
    """METHOD's version selection: 3.0.16 (published 2026-11-29) runs before
    2026-12-13 as an internal evaluation, recorded and refused by the summary."""
    import datetime, json
    from rbench.harness import env, results
    from rbench.harness.systems import load_system

    s = load_system("rushdb")
    assert s.published == "2026-11-29"
    assert env._release_age(s, datetime.date(2026, 11, 30)) == {"published": "2026-11-29", "not_publishable_until": "2026-12-13"}
    assert env._release_age(s, datetime.date(2026, 12, 13)) == {"published": "2026-11-29"}
    own = {"label": s.label, "images": {"rushdb/rushdb:3.0.16": "d"}, "on_registry": {"rushdb/rushdb:3.0.16": True}, "not_publishable_until": "2026-12-13"}
    json.dump({"scale": "dev", "harness_commit": "c", "systems": {"rushdb": own}}, open(tmp_path / "env-rushdb.json", "w"))
    out = results.provenance(str(tmp_path))
    assert not out["publishable"] and any("not publishable until 2026-12-13" in r for r in out["not_publishable_because"])
