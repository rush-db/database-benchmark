#!/usr/bin/env bash
# Startup script of one full-scale VM (METHOD §8a), passed by gcp-launch.sh as
# instance metadata `startup-script`. Runs one system, copies the results to
# the bucket, then powers the VM off, whether the system finished, hit its
# cap or failed. Reads its settings from instance metadata:
#   rbench-system, rbench-repo, rbench-commit, rbench-bucket, rbench-run,
#   rbench-cap-main-s, rbench-cap-total-s, rbench-webhook (optional),
#   rbench-dataset-mirror (optional: a base URL for datasets/fetch.sh),
#   rbench-budget-stop (set to 1 by gcp-watch.sh when the run's budget is
#   spent: the VM stops as at its cap, at boot or within a minute)
#
# Spot VMs (gcp-launch.sh SPOT=1) are stopped, not deleted, on preemption and
# started again by scripts/gcp-watch.sh: the script then resumes the same run
# from the data disk, keeping every completed repetition (RESUME_REPS=1), and
# appends the area it lost to <bucket>/<run>/<system>.preemptions. Only time
# the VM ran counts against the caps.
#
# The VM paths can be moved for the stubbed test (tests/test_gcp_startup.py):
# RBENCH_VM_DATA, RBENCH_VM_LOG, RBENCH_VM_DISK, RBENCH_VM_ALIVE_S, RBENCH_VM_DOCKER_ETC.
set -uo pipefail
DATA=${RBENCH_VM_DATA:-/data}; LOG=${RBENCH_VM_LOG:-/var/log/rbench-startup.log}
DEV=${RBENCH_VM_DISK:-/dev/disk/by-id/google-data}; ALIVE_S=${RBENCH_VM_ALIVE_S:-60}
DOCKER_ETC=${RBENCH_VM_DOCKER_ETC:-/etc/docker}
md() { curl -fsS -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1" 2>/dev/null; }
SYSTEM=$(md rbench-system); REPO=$(md rbench-repo); COMMIT=$(md rbench-commit)
BUCKET=$(md rbench-bucket); RUN=$(md rbench-run)
CAP_MAIN=$(md rbench-cap-main-s); CAP_TOTAL=$(md rbench-cap-total-s)
AREA_LIMITS=$(md rbench-area-limits)  # area:seconds;... (gcp-budget.py --area-limits)
export NOTIFY_WEBHOOK=$(md rbench-webhook) RBENCH_DATASET_MIRROR=$(md rbench-dataset-mirror)
OUT=results/$RUN-$SYSTEM
REC="${BUCKET%/}/$RUN"
exec >> "$LOG" 2>&1

# Data disk (pd-ssd, device name "data") for Docker, the datasets and results;
# formatted on the first boot only, so a restarted spot VM keeps its run.
blkid "$DEV" >/dev/null 2>&1 || mkfs.ext4 -q -F "$DEV"
mkdir -p "$DATA" && mount "$DEV" "$DATA"
[ -f "$DATA/rbench-finished" ] && { shutdown -h now; exit 0; }  # never run a finished VM again
resumed=0; [ -d "$DATA/bench" ] && resumed=1

# How the VM ended, in <system>.finished and the webhook: done, capped, or
# failed with the step (a failed setup must not look like a finished run).
status="failed: setup"
finish() {  # results off the VM first, then power off
  cd "$DATA/bench" 2>/dev/null && for d in results/$RUN-$SYSTEM*; do
    [ -d "$d" ] && gcloud storage rsync -r "$d" "$REC/$(basename "$d")"
  done
  gcloud storage cp "$LOG" "$REC/$SYSTEM-startup.log" || true
  echo "$(date -u +%FT%T) $status" | gcloud storage cp - "$REC/$SYSTEM.finished" || true  # gcp-watch.sh deletes the VM
  [ -n "$NOTIFY_WEBHOOK" ] && curl -fsS -m 10 -H 'Content-Type: application/json' \
    -d "{\"text\": \"rbench $RUN $SYSTEM: $status\"}" "$NOTIFY_WEBHOOK" >/dev/null 2>&1
  touch "$DATA/rbench-finished"
  shutdown -h now
}

# Areas without three repetitions when a cap ends the run: recorded as not
# run (budget), never ranked (METHOD §8a), then the report is rewritten.
record_cap() {
  .venv/bin/rbench down "$SYSTEM" >/dev/null 2>&1
  for d in $OUT $OUT-cold $OUT-defaults; do
    [ -d "$d" ] && .venv/bin/python scripts/budget-stop.py "$d" "$SYSTEM" 3 full "$CAP_TOTAL" >/dev/null && .venv/bin/rbench report "$d" --html >/dev/null
  done
  status="capped at $CAP_TOTAL s"
}

budget_stop() { [ "$(md rbench-budget-stop)" = 1 ]; }
stop_for_budget() { echo "run budget reached"; record_cap; status="stopped: run budget"; exit 0; }

setup_docker() {
  command -v docker >/dev/null || apt-get install -yq docker.io docker-compose-v2 docker-buildx git zstd curl python3
  mkdir -p "$DOCKER_ETC" && echo "{\"data-root\": \"$DATA/docker\"}" > "$DOCKER_ETC/daemon.json" && systemctl restart docker
  command -v uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh
}

if [ $resumed = 0 ]; then
  apt-get update -q
  setup_docker
  trap finish EXIT
  git clone -q "$REPO" "$DATA/bench" && cd "$DATA/bench" && git checkout -q "$COMMIT" || exit 1
  make setup || exit 1
else
  setup_docker
  trap finish EXIT
  cd "$DATA/bench" || exit 1
  budget_stop && stop_for_budget  # before anything else, also before a move to on-demand
  # The area this VM was in when it was preempted: the first one without three
  # repetitions, by phase (main, then cold:<area>, defaults:<area>).
  # gcp-watch.sh moves the VM to on-demand after two in one area.
  lost=$(.venv/bin/python - "$OUT" "$SYSTEM" <<'PY'
import json, os, sys
out, system = sys.argv[1:]
for phase, d in (("", out), ("cold:", out + "-cold"), ("defaults:", out + "-defaults")):
    p = os.path.join(d, f"{system}.jsonl")
    done, seen = {}, []
    for l in (open(p) if os.path.exists(p) else []):
        r = json.loads(l)
        if r["area"] not in seen:
            seen.append(r["area"])
        if r["kind"] == "area_done" and r.get("rep", 0) >= 1:
            done.setdefault(r["area"], set()).add(r["rep"])
    lost = next((a for a in seen if a != "*" and len(done.get(a, ())) < 3), None)
    if lost:
        print(phase + lost)
        break
else:
    print("setup")
PY
)
  { gcloud storage cat "$REC/$SYSTEM.preemptions" 2>/dev/null; echo "$(date -u +%FT%T) $lost"; } > "$DATA/preemptions"
  gcloud storage cp "$DATA/preemptions" "$REC/$SYSTEM.preemptions"
  # Preempted twice in one area: stop without finishing and ask gcp-watch.sh
  # to move this VM to on-demand (the same machine; only the provisioning
  # model changes) before it starts it again.
  if [ "$(md rbench-spot)" = 1 ] && [ "$(awk -v a="$lost" '$2 == a' "$DATA/preemptions" | wc -l)" -ge 2 ]; then
    echo "$lost" | gcloud storage cp - "$REC/$SYSTEM.move-on-demand"
    trap - EXIT; shutdown -h now; exit 0
  fi
fi

# Running time only: one line per minute on the data disk; the caps are what
# is left of them after earlier boots.
ran=$(( $(cat "$DATA/rbench-alive" 2>/dev/null | wc -l) * ALIVE_S ))
( while :; do date +%s >> "$DATA/rbench-alive"; sleep "$ALIVE_S"; done ) &
left_total=$(( CAP_TOTAL - ran )); left_main=$(( CAP_MAIN - ran ))
[ $left_total -gt 600 ] || { echo "cap reached ($ran s run)"; record_cap; exit 0; }
[ $left_main -gt 600 ] || left_main=600
budget_stop && stop_for_budget

# Only the datasets this system's areas read (SF100 alone is 26 GB). Checked by
# a marker, not by `resumed`: a VM preempted while downloading fetches again.
need=$(.venv/bin/python -c 'import sys; from rbench.datasets import system_fetch_names; from rbench.harness.systems import load_system; print(" ".join(system_fetch_names(load_system(sys.argv[1]), "full")))' "$SYSTEM") || exit 1
status="failed: datasets"
if [ ! -f "$DATA/rbench-datasets-ok" ]; then
  others=$(echo "$need" | tr ' ' '\n' | grep -vx ldbc-snb-sf100 | tr '\n' ' ')
  [ -z "${others// /}" ] || datasets/fetch.sh $others || exit 1
  # The hybrid area's embeddings are the run's pinned copy (gcp-launch.sh
  # uploads them; embed.py checks them against manifest.toml), never
  # embedded on the VM: every system must get the same vectors.
  if [[ " $need " == *" beir-scidocs "* ]]; then
    gcloud storage cp "$REC/datasets/beir-scidocs/bge-small-en-v1.5.*" datasets/cache/beir-scidocs/ || exit 1
    .venv/bin/python datasets/embed.py beir-scidocs || exit 1
  fi
fi
if [ ! -f "$DATA/rbench-datasets-ok" ] && [[ " $need " == *" ldbc-snb-sf100 "* ]]; then
  # LDBC SF100 has no sha256 in manifest.toml yet (never fetched on the dev
  # host). Every VM that runs traversals downloads it and hashes it; the first
  # to write the digest to the bucket records it (create-only,
  # --if-generation-match=0), and every other VM must match that record or
  # stops before running anything.
  if grep -A6 '^\[ldbc-snb-sf100\]' datasets/manifest.toml | grep -q '^sha256 = "[0-9a-f]\{64\}"'; then
    datasets/fetch.sh ldbc-snb-sf100 || exit 1  # pinned since: fetch.sh checks it
  else
    sf=$(LOCK=1 datasets/fetch.sh ldbc-snb-sf100 | sed -n 's/.*sha256=\([0-9a-f]\{64\}\).*/\1/p' | head -1)
    [ -n "$sf" ] || exit 1
    echo "$sf  social_network-sf100-CsvBasic-LongDateFormatter.tar.zst" > "$DATA/sf100.sha256"
    if gcloud storage cp --if-generation-match=0 "$DATA/sf100.sha256" "$REC/ldbc-snb-sf100.sha256"; then
      echo "recorded SF100 sha256 $sf"
    else
      want=$(gcloud storage cat "$REC/ldbc-snb-sf100.sha256" | cut -d' ' -f1)
      [ "$want" = "$sf" ] || { echo "SF100 sha256 $sf differs from the run's record $want; stopping"; exit 1; }
      echo "SF100 sha256 matches the run's record"
    fi
  fi
fi
touch "$DATA/rbench-datasets-ok"

# The benchmark is starting: gcp-launch.sh waits for this on the first VM
# before it creates the others.
echo "$(date -u +%FT%T) running" | gcloud storage cp - "$REC/$SYSTEM.running" || true

# Per-area limits: past one, the area is recorded as timed out and the system stops.
tr ';' '\n' <<< "$AREA_LIMITS" | awk -F: -v s="$SYSTEM" 'NF == 2 {print s "\t" $1 "\t" $2}' > "$DATA/area-limits.tsv"
export RBENCH_AREA_LIMITS=$DATA/area-limits.tsv
# One system; the main phase capped (areas not run are recorded, dev-run.sh),
# every phase together capped by `timeout` (a hard stop).
SCALE=full PROFILE=profiles/gcp-n2-standard-16.env ONLY=$SYSTEM OUT=$OUT RESUME_REPS=1 \
  RESULTS_BUCKET="$REC" SYSTEM_MAX_S=$left_main \
  timeout --signal=TERM --kill-after=300 "$left_total" scripts/queue.sh &
qpid=$!
# The run's budget, checked every minute while the queue runs.
( while sleep "$ALIVE_S"; do budget_stop && { touch "$DATA/rbench-budget-stop"; kill -TERM $qpid; break; }; done ) &
poll=$!
wait $qpid
rc=$?
kill $poll 2>/dev/null
[ -f "$DATA/sf100.sha256" ] && mkdir -p "$OUT" && cp "$DATA/sf100.sha256" "$OUT/ldbc-snb-sf100.sha256"
case $rc in
  0) status=done ;;
  124|137|143) record_cap; [ -f "$DATA/rbench-budget-stop" ] && status="stopped: run budget" ;;
  *) status="failed: queue exit $rc (see $SYSTEM-startup.log and queue.log)" ;;
esac
