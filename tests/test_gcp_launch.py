"""scripts/gcp-launch.sh DRY_RUN=1: prints the plan and every gcloud command, calls nothing.

gcloud is a stub that records any call; the test fails if the dry run made one.
"""

import os
import subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _repo_with_head(tmp_path):
    """REPO for the launcher: a repository sharing this checkout's objects whose
    one branch is HEAD, so the branch check passes where HEAD is on no branch
    (CI checks out a pull request's merge commit)."""
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
    repo = tmp_path / "repo.git"
    subprocess.run(["git", "init", "-q", "--bare", str(repo)], check=True)
    common = subprocess.run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=ROOT,
                            capture_output=True, text=True, check=True).stdout.strip()
    (repo / "objects" / "info" / "alternates").write_text(os.path.join(common, "objects") + "\n")
    subprocess.run(["git", "update-ref", "refs/heads/main", head], cwd=repo, check=True)
    return str(repo), head


def test_dry_run_calls_nothing_on_gcp(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "gcloud-calls"
    stub = bin_dir / "gcloud"
    stub.write_text(f'#!/bin/sh\necho "$@" >> {calls}\nexit 1\n')
    stub.chmod(0o755)
    dev = tmp_path / "dev"
    dev.mkdir()
    repo, head = _repo_with_head(tmp_path)
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", DRY_RUN="1", REPO=repo,
               COMMIT=head, BUCKET="gs://example-bucket", RUN="2099-01-01-full", DEV_RESULTS=str(dev),
               ONLY="qdrant", SPOT="all")
    env.pop("PROJECT", None)
    env.pop("IMAGE", None)
    r = subprocess.run(["bash", "scripts/gcp-launch.sh"], cwd=ROOT, env=env, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=120)
    if "missing or not the pinned embeddings" in r.stderr:
        import pytest

        pytest.skip("pinned embeddings not on this host")
    assert r.returncode == 0, r.stdout + r.stderr
    assert not calls.exists(), calls.read_text()
    out = r.stdout
    assert "dry run: nothing is created" in out
    assert "would run: gcloud compute instances create rbench-2099-01-01-full-qdrant" in out
    assert "--provisioning-model SPOT" in out
    assert "== rbench-2099-01-01-full-qdrant (spot;" in out and "fetch dbpedia" in out and "power-off: shutdown -h" in out
    assert "dry run done: 1 VMs" in out
    assert "first VM: rbench-2099-01-01-full-qdrant. Then: check that GCE accepted 'SPOT" in out
    assert "--max-run-duration" in out and "--instance-termination-action STOP" in out
    assert "rbench-area-limits=vector:" in out  # no dev timing: the default limit for every area
    assert "rbench-cap-total-s=" in out and "results: gs://example-bucket/2099-01-01-full/2099-01-01-full-qdrant/" in out
    assert "budget $900 (spot, pd-ssd-1tb)" in out
    assert "then, for the whole run: RUN=2099-01-01-full BUCKET=gs://example-bucket ZONE=us-central1-a VM_HOUR=0.4660" in out


def test_launch_refuses_a_run_over_its_budget(tmp_path):
    dev = tmp_path / "dev"
    dev.mkdir()
    repo, head = _repo_with_head(tmp_path)
    env = dict(os.environ, DRY_RUN="1", REPO=repo, COMMIT=head, BUCKET="gs://b", RUN="x", DEV_RESULTS=str(dev),
               ONLY="qdrant", BUDGET="1")
    r = subprocess.run(["bash", "scripts/gcp-launch.sh"], cwd=ROOT, env=env, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=120)
    assert r.returncode == 3 and "EXPECTED COST EXCEEDS THE BUDGET" in r.stdout and "would run" not in r.stdout


def test_dry_run_refuses_a_commit_the_vms_cannot_check_out(tmp_path):
    dev = tmp_path / "dev"
    dev.mkdir()
    env = dict(os.environ, DRY_RUN="1", REPO=ROOT, COMMIT="0" * 40, BUCKET="gs://b", RUN="x", DEV_RESULTS=str(dev))
    r = subprocess.run(["bash", "scripts/gcp-launch.sh"], cwd=ROOT, env=env, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=60)
    assert r.returncode == 2 and "is not in this repository" in r.stderr


def test_dry_run_refuses_a_commit_on_no_branch_of_repo(tmp_path):
    dev = tmp_path / "dev"
    dev.mkdir()
    repo, head = _repo_with_head(tmp_path)
    subprocess.run(["git", "update-ref", "-d", "refs/heads/main"], cwd=repo, check=True)
    env = dict(os.environ, DRY_RUN="1", REPO=repo, COMMIT=head, BUCKET="gs://b", RUN="x", DEV_RESULTS=str(dev))
    r = subprocess.run(["bash", "scripts/gcp-launch.sh"], cwd=ROOT, env=env, capture_output=True, text=True,
                       stdin=subprocess.DEVNULL, timeout=60)
    assert r.returncode == 2 and "is on no branch of" in r.stderr


GCLOUD = """#!/bin/bash
echo "$*" >> "$STUB_CALLS"
case "$*" in
  "config get-value project") echo proj ;;
  "compute images describe-from-family"*) echo ubuntu-2404-noble-amd64-v20261201 ;;
  "compute instances describe"*) printf '%s\\n' "$STUB_SCHEDULING" ;;
  "storage ls "*.running) exit 0 ;;
  "storage ls "*) exit 1 ;;
esac
exit 0
"""


def _launch(tmp_path, scheduling):
    # The real launch embeds when the pinned files are missing (CI has no dataset cache).
    if not os.path.exists(os.path.join(ROOT, "datasets", "cache", "beir-scidocs", "bge-small-en-v1.5.model.json")):
        import pytest

        pytest.skip("pinned embeddings not on this host")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "gcloud").write_text(GCLOUD)
    (bin_dir / "gcloud").chmod(0o755)
    dev = tmp_path / "dev"
    dev.mkdir()
    repo, head = _repo_with_head(tmp_path)
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", STUB_CALLS=str(tmp_path / "calls"),
               STUB_SCHEDULING=scheduling, REPO=repo, COMMIT=head, BUCKET="gs://b", RUN="r", DEV_RESULTS=str(dev),
               ONLY="neo4j qdrant", SPOT="all")
    for k in ("PROJECT", "IMAGE", "DRY_RUN", "FIRST"):
        env.pop(k, None)
    r = subprocess.run(["bash", "scripts/gcp-launch.sh"], cwd=ROOT, env=env, capture_output=True, text=True,
                       input="y\n", timeout=180)
    if "missing or not the pinned embeddings" in r.stderr:
        import pytest

        pytest.skip("pinned embeddings not on this host")
    creates = [l.split()[3] for l in (tmp_path / "calls").read_text().splitlines() if l.startswith("compute instances create")]
    return r, creates


def test_the_first_vm_is_checked_before_the_others_are_created(tmp_path):
    # no dev timings: the default 72 h cap, so GCE's stop is at 72 h + 1 h
    r, creates = _launch(tmp_path, "SPOT\t262800\tSTOP")
    assert r.returncode == 0, r.stdout + r.stderr
    assert creates == ["rbench-r-qdrant", "rbench-r-neo4j"]  # qdrant reads no SF100, so it goes first
    assert "GCE accepted SPOT 262800s STOP" in r.stdout and "benchmark running after 0 s" in r.stdout


def test_a_first_vm_gce_scheduled_otherwise_stops_the_launch(tmp_path):
    r, creates = _launch(tmp_path, "SPOT\t262800\tDELETE")
    assert r.returncode == 4 and creates == ["rbench-r-qdrant"]
    assert "not 'SPOT 262800s STOP'" in r.stderr


def test_area_limits_follow_the_dev_timings(tmp_path):
    import json
    import sys

    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    import importlib

    budget = importlib.import_module("gcp-budget")
    dev = tmp_path / "dev"
    dev.mkdir()
    rows = [{"kind": "area_done", "system": "qdrant", "area": "vector", "rep": r, "seconds": 100.0} for r in (1, 2, 3)]
    rows += [{"kind": "area_done", "system": "qdrant", "area": "text", "rep": 1, "seconds": 2.0}]
    (dev / "qdrant.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    out = tmp_path / "limits.tsv"
    r = subprocess.run([sys.executable, "scripts/gcp-budget.py", str(dev), "--only", "qdrant", "--area-limits", str(out)],
                       cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert "area limits (full scale" in r.stdout, r.stdout + r.stderr
    lim = {l.split("\t")[1]: int(l.split("\t")[2]) for l in out.read_text().splitlines()}
    assert lim["vector"] == 3 * 100 * budget.FACTORS["vector"] + 600  # 3x the projected repetition + 10 min
    assert lim["text"] == 3 * 2 + 600  # a short area still gets its 10 min
    assert lim["filtering"] == budget.DEFAULT_AREA_LIMIT_S  # untimed
