#!/usr/bin/env bash
# Run scripts/queue.sh as a systemd user service, so the queue outlives the
# shell and starts again after a crash or a VM restart (the queue resumes
# where its results stop). Deliberate stops (exit codes 1-4: a decision is
# needed, a changed harness, a full disk) are not restarted.
#   SCALE=full PROFILE=profiles/gcp-n2-standard-16.env OUT=results/<run> \
#   RESULTS_BUCKET=gs://<bucket>/<prefix> NOTIFY_WEBHOOK=<url> scripts/queue-service.sh
# Follow it with: journalctl --user -fu rbench-queue   (or tail $OUT/queue.log)
# Stop it with:   systemctl --user stop rbench-queue; OUT=<run> scripts/dev-stop.sh
# After a reboot the user manager must be running without a login:
# `loginctl enable-linger $USER` once on the VM.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${OUT:?set OUT to the run directory, so a restart resumes the same run}
env_args=()
for v in OUT SCALE PROFILE PHASES ONLY REPS AREAS DEFAULTS_AREAS MAX_LOAD CONTENTION_LOAD MAX_RERUNS MIN_FREE_GB WAIT_MAX_S DISK_STOP_GB RESUME_REPS AREA_MAX_S AREA_LIMITS SYSTEM_MAX_S RESULTS_BUCKET NOTIFY NOTIFY_WEBHOOK RBENCH_DATA RBENCH_FLAG_HOLDER; do
  [ -n "${!v:-}" ] && env_args+=(--setenv="$v=${!v}")
done
exec systemd-run --user --unit=rbench-queue --working-directory="$PWD" \
  -p Restart=on-failure -p RestartSec=120 -p RestartPreventExitStatus="1 2 3 4" \
  -p StartLimitIntervalSec=0 \
  "${env_args[@]}" "$PWD/scripts/queue.sh"
