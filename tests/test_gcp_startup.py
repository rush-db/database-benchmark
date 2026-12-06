"""scripts/gcp-vm-startup.sh on stubs: no VM, Docker, network or bucket.

The metadata server, gcloud, the disk and power commands, git and make are
shell stubs; the bucket is a directory; the cloned repository is a copy of
this one whose queue and dataset scripts are stubs. Each test boots the
script the way GCE would (again, for a preempted spot VM) and reads what
it left in the bucket."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SHA = "ab" * 32

STUBS = {
    # Metadata attributes from files; anything else is the webhook.
    "curl": """#!/bin/bash
url=${@: -1}
case $url in
  *computeMetadata*) f="$STUB/md/${url##*/}"; [ -f "$f" ] && cat "$f" || exit 22 ;;
  *) echo "webhook $*" >> "$STUB/calls" ;;
esac
""",
    # gs://b/... is $STUB/bucket/...; enough of cp, cat, ls and rsync.
    "gcloud": """#!/bin/bash
echo "gcloud $*" >> "$STUB/calls"
[ "$1" = storage ] || exit 0
shift; op=$1; shift
create_only=0; args=()
for a in "$@"; do case $a in --if-generation-match=0) create_only=1 ;; -r) ;; *) args+=("$a") ;; esac; done
p() { echo "${1/gs:\\/\\/b/$STUB/bucket}"; }
case $op in
  cat) cat "$(p "${args[0]}")" ;;
  ls) [ -e "$(p "${args[0]}")" ] ;;
  rsync) mkdir -p "$(p "${args[1]}")" && cp -r "${args[0]}/." "$(p "${args[1]}")/" ;;
  cp) dst=$(p "${args[-1]}")
      if [ $create_only = 1 ] && [ -e "$dst" ]; then exit 1; fi
      if [ "${args[0]}" = - ]; then mkdir -p "$(dirname "$dst")"; cat > "$dst"
      else src=$(p "${args[0]}"); case $dst in */) mkdir -p "$dst" ;; *) mkdir -p "$(dirname "$dst")" ;; esac
           for f in $src; do [ -e "$f" ] || exit 1; cp "$f" "$dst"; done; fi ;;
esac
""",
    "blkid": "#!/bin/bash\n[ -f \"$STUB/formatted\" ]\n",
    "mkfs.ext4": "#!/bin/bash\ntouch \"$STUB/formatted\"\n",
    "mount": "#!/bin/bash\nexit 0\n",
    "shutdown": "#!/bin/bash\necho shutdown >> \"$STUB/calls\"\n",
    "apt-get": "#!/bin/bash\nexit 0\n",
    "systemctl": "#!/bin/bash\nexit 0\n",
    "docker": "#!/bin/bash\nexit 0\n",
    "uv": "#!/bin/bash\nexit 0\n",
    "git": "#!/bin/bash\n[ \"$1\" = clone ] && cp -r \"$3\" \"$4\"\nexit 0\n",
    # make setup: the venv's python is this one; rbench is a logging stub.
    "make": f"""#!/bin/bash
mkdir -p .venv/bin
printf '#!/bin/bash\\nexec {sys.executable} "$@"\\n' > .venv/bin/python
printf '#!/bin/bash\\necho "rbench $*" >> "$STUB/calls"\\n' > .venv/bin/rbench
chmod +x .venv/bin/python .venv/bin/rbench
""",
}

# The repository the VM clones: this one's harness, stubbed queue and data.
REPO_STUBS = {
    "datasets/fetch.sh": f"""#!/bin/bash
echo "fetch ${{LOCK:+LOCK }}$*" >> "$STUB/calls"
[ "${{LOCK:-0}}" = 1 ] && echo "ldbc-snb-sf100 x.tar.zst sha256=$(cat "$STUB/sf100-sha" 2>/dev/null || echo {SHA})"
exit 0
""",
    "datasets/embed.py": "import os\nopen(os.environ['STUB'] + '/calls', 'a').write('embed check\\n')\n",
    # Each boot plays the next line of $STUB/queue: ok, fail, or hang (power loss).
    "scripts/queue.sh": """#!/bin/bash
n=$(cat "$STUB/boots" 2>/dev/null || echo 0); echo $((n + 1)) > "$STUB/boots"
what=$(sed -n "$((n + 1))p" "$STUB/queue")
echo "queue $what SYSTEM_MAX_S=$SYSTEM_MAX_S" >> "$STUB/calls"
mkdir -p "$OUT"
row() { echo "{\\"run\\": \\"r\\", \\"system\\": \\"$ONLY\\", \\"area\\": \\"$1\\", \\"rep\\": $2, \\"scale\\": \\"full\\", \\"series\\": \\"*\\", \\"kind\\": \\"area_done\\", \\"ts\\": 0, \\"seconds\\": 1}" >> "$OUT/$ONLY.jsonl"; }
case $what in
  ok) for r in 1 2 3; do row vector $r; done ;;
  fail) exit 3 ;;
  hang) row vector 1; echo "{\\"run\\": \\"r\\", \\"system\\": \\"$ONLY\\", \\"area\\": \\"vector\\", \\"rep\\": 2, \\"scale\\": \\"full\\", \\"series\\": \\"s\\", \\"kind\\": \\"measure\\", \\"ts\\": 0}" >> "$OUT/$ONLY.jsonl"; sleep 600 ;;
esac
""",
}


def _vm(tmp_path: Path, **md: str) -> dict:
    stub = tmp_path / "stub"
    for d in ("bin", "md", "bucket", "data"):
        (stub / d).mkdir(parents=True, exist_ok=True)
    for name, body in STUBS.items():
        (stub / "bin" / name).write_text(body)
        (stub / "bin" / name).chmod(0o755)
    repo = tmp_path / "repo"
    for d in ("rbench", "systems", "profiles"):
        shutil.copytree(ROOT / d, repo / d, ignore=shutil.ignore_patterns("__pycache__", "*.lock.tmp"))
    (repo / "scripts").mkdir()
    (repo / "datasets").mkdir()
    shutil.copy(ROOT / "scripts" / "budget-stop.py", repo / "scripts")
    shutil.copy(ROOT / "datasets" / "manifest.toml", repo / "datasets")
    for name, body in REPO_STUBS.items():
        (repo / name).write_text(body)
        (repo / name).chmod(0o755)
    meta = {"rbench-system": "neo4j", "rbench-repo": str(repo), "rbench-commit": "c", "rbench-bucket": "gs://b",
            "rbench-run": "r", "rbench-cap-main-s": "100000", "rbench-cap-total-s": "200000", "rbench-spot": "1",
            "rbench-webhook": "https://hooks.example/x", **md}
    for k, v in meta.items():
        (stub / "md" / k).write_text(v)
    bucket_emb = stub / "bucket" / "r" / "datasets" / "beir-scidocs"
    bucket_emb.mkdir(parents=True)
    (bucket_emb / "bge-small-en-v1.5.corpus.npy").write_text("pinned")
    return {"stub": stub, "env": {**os.environ, "STUB": str(stub), "PATH": f"{stub / 'bin'}:{os.environ['PATH']}",
                                  "RBENCH_VM_DATA": str(stub / "data"), "RBENCH_VM_LOG": str(stub / "startup.log"),
                                  "RBENCH_VM_DISK": str(stub / "disk"), "RBENCH_VM_ALIVE_S": "1",
                                  "RBENCH_VM_DOCKER_ETC": str(stub / "etc-docker")}}


def _boot(vm: dict, wait_for: str = "", times: int = 1, timeout: float = 60) -> None:
    """One boot. With `wait_for`, power is lost once the call log shows it
    `times` times (counting earlier boots)."""
    p = subprocess.Popen(["bash", str(ROOT / "scripts" / "gcp-vm-startup.sh")], env=vm["env"], start_new_session=True)
    calls = vm["stub"] / "calls"
    try:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if p.poll() is not None and not wait_for:
                break
            if wait_for and calls.exists() and calls.read_text().count(wait_for) >= times:
                time.sleep(0.5)
                break
            time.sleep(0.1)
        else:
            pytest.fail("the startup script did not get there in time:\n" + (vm["stub"] / "startup.log").read_text())
    finally:
        try:
            os.killpg(p.pid, signal.SIGKILL)  # the alive counter, and the VM on power loss
        except ProcessLookupError:
            pass
        p.wait()


def _calls(vm: dict) -> str:
    return (vm["stub"] / "calls").read_text()


def test_first_boot_runs_fetches_only_what_the_system_reads_and_finishes(tmp_path):
    vm = _vm(tmp_path, **{"rbench-system": "qdrant"})
    (vm["stub"] / "queue").write_text("ok\n")
    _boot(vm)
    calls, bucket = _calls(vm), vm["stub"] / "bucket" / "r"
    assert "fetch dbpedia-openai-1m beir-scidocs" in calls and "ldbc-snb-sf100" not in calls  # no traversals for Qdrant
    assert (vm["stub"] / "data" / "bench" / "datasets" / "cache" / "beir-scidocs" / "bge-small-en-v1.5.corpus.npy").read_text() == "pinned"
    assert "embed check" in calls
    assert (bucket / "r-qdrant" / "qdrant.jsonl").exists() and " done" in (bucket / "qdrant.finished").read_text()
    assert "webhook" in calls and calls.rstrip().endswith("shutdown")
    _boot(vm)  # a finished VM started again powers off at once
    assert _calls(vm).count("queue ") == 1


def test_sf100_digest_is_recorded_by_the_first_vm_and_checked_by_the_next(tmp_path):
    a = _vm(tmp_path / "a")
    (a["stub"] / "queue").write_text("ok\n")
    _boot(a)
    assert (a["stub"] / "bucket" / "r" / "ldbc-snb-sf100.sha256").read_text().startswith(SHA)
    b = _vm(tmp_path / "b")
    shutil.copy(a["stub"] / "bucket" / "r" / "ldbc-snb-sf100.sha256", b["stub"] / "bucket" / "r")
    (b["stub"] / "sf100-sha").write_text("cd" * 32)
    (b["stub"] / "queue").write_text("ok\n")
    _boot(b)
    assert "queue" not in _calls(b)  # a different archive: nothing runs
    assert "failed: datasets" in (b["stub"] / "bucket" / "r" / "neo4j.finished").read_text()


def test_two_preemptions_in_one_area_ask_for_on_demand(tmp_path):
    vm = _vm(tmp_path)
    (vm["stub"] / "queue").write_text("hang\nhang\nok\n")
    _boot(vm, wait_for="queue hang")
    _boot(vm, wait_for="queue hang", times=2)  # resumed: one preemption in vector
    assert (vm["stub"] / "bucket" / "r" / "neo4j.preemptions").read_text().split()[1::2] == ["vector"]
    _boot(vm)  # the second one in vector
    assert (vm["stub"] / "bucket" / "r" / "neo4j.move-on-demand").read_text().strip() == "vector"
    assert not (vm["stub"] / "bucket" / "r" / "neo4j.finished").exists()
    (vm["stub"] / "md" / "rbench-spot").write_text("0")  # gcp-watch.sh moved it to on-demand
    _boot(vm)
    assert " done" in (vm["stub"] / "bucket" / "r" / "neo4j.finished").read_text()


def test_a_vm_out_of_running_time_records_its_areas_as_not_run(tmp_path):
    vm = _vm(tmp_path, **{"rbench-cap-total-s": "650", "rbench-cap-main-s": "600"})
    (vm["stub"] / "queue").write_text("hang\n")
    _boot(vm, wait_for="queue hang")
    (vm["stub"] / "data" / "rbench-alive").write_text("0\n" * 700)  # 700 s already ran
    _boot(vm)
    out = vm["stub"] / "bucket" / "r" / "r-neo4j"
    rows = [json.loads(l) for l in open(out / "neo4j.jsonl")]
    assert {r["area"] for r in rows if r["kind"] == "not_run"} >= {"vector", "traversals"}
    assert "capped" in (vm["stub"] / "bucket" / "r" / "neo4j.finished").read_text()


def test_a_failed_queue_is_not_reported_as_done(tmp_path):
    vm = _vm(tmp_path)
    (vm["stub"] / "queue").write_text("fail\n")
    _boot(vm)
    assert "failed: queue exit 3" in (vm["stub"] / "bucket" / "r" / "neo4j.finished").read_text()


def test_the_run_budget_stops_a_running_vm_and_a_booting_one(tmp_path):
    vm = _vm(tmp_path)
    (vm["stub"] / "queue").write_text("hang\n")
    p = subprocess.Popen(["bash", str(ROOT / "scripts" / "gcp-vm-startup.sh")], env=vm["env"], start_new_session=True)
    try:
        end = time.monotonic() + 60
        while not ((vm["stub"] / "calls").exists() and "queue hang" in _calls(vm)) and time.monotonic() < end:
            time.sleep(0.1)
        (vm["stub"] / "md" / "rbench-budget-stop").write_text("1")  # gcp-watch.sh: the run's budget is spent
        p.wait(timeout=60)
    finally:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    bucket = vm["stub"] / "bucket" / "r"
    assert "stopped: run budget" in (bucket / "neo4j.finished").read_text()
    rows = [json.loads(l) for l in open(bucket / "r-neo4j" / "neo4j.jsonl")]
    assert {r["area"] for r in rows if r["kind"] == "not_run"} >= {"vector", "traversals"}
    assert _calls(vm).rstrip().endswith("shutdown")

    # A preempted VM started past the budget records and powers off without running anything.
    late = _vm(tmp_path / "late")
    (late["stub"] / "queue").write_text("hang\nok\n")
    _boot(late, wait_for="queue hang")
    (late["stub"] / "md" / "rbench-budget-stop").write_text("1")
    _boot(late)
    assert _calls(late).count("queue ") == 1 and not (late["stub"] / "bucket" / "r" / "neo4j.preemptions").exists()
    assert "stopped: run budget" in (late["stub"] / "bucket" / "r" / "neo4j.finished").read_text()
