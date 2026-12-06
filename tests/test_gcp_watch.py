"""scripts/gcp-watch.sh on a stubbed gcloud: restarts, clean-up and the run budget."""

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

GCLOUD = """#!/bin/bash
echo "$*" >> "$STUB/calls"
case "$1 $2 $3" in
  "compute instances list") [[ "$*" == *value\\(name\\)* ]] && cut -f1 "$STUB/vms" || cat "$STUB/vms" ;;
  "storage ls "*) [ -e "$STUB/bucket/${3#gs://b/r/}" ]; exit $? ;;
  "storage cat "*) cat "$STUB/bucket/${3#gs://b/r/}" ;;
esac
exit 0
"""


def _watch(tmp_path: Path, vms: str, budget: str, finished=()) -> str:
    stub = tmp_path / "stub"
    (stub / "bin").mkdir(parents=True)
    (stub / "bucket").mkdir()
    (stub / "bin" / "gcloud").write_text(GCLOUD)
    (stub / "bin" / "gcloud").chmod(0o755)
    (stub / "vms").write_text(vms)
    for s in finished:
        (stub / "bucket" / f"{s}.finished").write_text("done")
    env = dict(os.environ, STUB=str(stub), PATH=f"{stub / 'bin'}:{os.environ['PATH']}", RUN="r", BUCKET="gs://b",
               VM_HOUR="3600", DISK_HOUR="0", BUDGET=budget, INTERVAL="1", SPEND_FILE=str(stub / "spend"))
    subprocess.run(["timeout", "4", "bash", str(ROOT / "scripts" / "gcp-watch.sh")], env=env, capture_output=True, text=True)
    return (stub / "calls").read_text()


def test_under_budget_restarts_the_preempted_and_deletes_the_finished(tmp_path):
    calls = _watch(tmp_path, "vm-a\tTERMINATED\ta\nvm-b\tTERMINATED\tb\nvm-c\tRUNNING\tc\n", "1000000", finished=["b"])
    assert "compute instances start vm-a" in calls and "compute instances delete vm-b" in calls
    assert "rbench-budget-stop" not in calls


def test_at_the_budget_every_vm_is_told_to_stop_and_stopped_ones_are_started_to_record(tmp_path):
    # one running VM at 3600 USD an hour, polled every second: 1 USD per loop
    calls = _watch(tmp_path, "vm-a\tTERMINATED\ta\nvm-c\tRUNNING\tc\n", "1")
    assert "compute instances add-metadata vm-a --zone us-central1-a --metadata rbench-budget-stop=1" in calls
    assert "compute instances add-metadata vm-c --zone us-central1-a --metadata rbench-budget-stop=1" in calls
    assert "storage cp - gs://b/r/budget-stop" in calls
    assert "compute instances start vm-a" in calls  # stopped, not finished: started to record and copy
    assert float((tmp_path / "stub" / "spend").read_text()) >= 1
