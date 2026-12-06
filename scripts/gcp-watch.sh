#!/usr/bin/env bash
# DRAFT, not run: keeps a full-scale run's VMs going (METHOD §8a). Every
# INTERVAL seconds, for each VM of the run that is stopped (TERMINATED):
#   - it finished (<bucket>/<run>/<system>.finished): delete the VM and its disks;
#   - it asked to move to on-demand after two preemptions in one area
#     (<system>.move-on-demand): switch it to the STANDARD provisioning model
#     (same machine type, disk and data), mark it as no longer spot, start it;
#   - otherwise it was preempted: start it again; its startup script resumes
#     the run from the data disk and records the lost area.
# Run budget: it adds up what the run has cost so far (each running VM at
# VM_HOUR, every VM's disks at DISK_HOUR, per INTERVAL; kept in SPEND_FILE so
# a restarted watch goes on from it). At BUDGET it sets rbench-budget-stop=1
# on every VM and starts the stopped ones: each records its unfinished areas
# as not run (budget), copies its results to the bucket and powers off.
# gcp-launch.sh prints this command with the rates of the run.
#   RUN=<run> BUCKET=gs://<bucket> VM_HOUR=<usd> DISK_HOUR=<usd> BUDGET=<usd> \
#   [ZONE=us-central1-a] [INTERVAL=300] [SPEND_FILE=~/.cache/rbench-<run>.spend] scripts/gcp-watch.sh
set -uo pipefail
: "${RUN:?}" "${BUCKET:?}" "${VM_HOUR:?}" "${DISK_HOUR:?}" "${BUDGET:?}"
ZONE=${ZONE:-us-central1-a}
INTERVAL=${INTERVAL:-300}
REC="${BUCKET%/}/$RUN"
label=${RUN//[^a-z0-9-]/-}
SPEND_FILE=${SPEND_FILE:-$HOME/.cache/rbench-$label.spend}
mkdir -p "$(dirname "$SPEND_FILE")"
spend=$(cat "$SPEND_FILE" 2>/dev/null || echo 0)
over=0
while :; do
  left=0; running=0
  while read -r name status system; do
    [ -n "$name" ] || continue
    left=$((left + 1))
    [ "$status" = RUNNING ] && running=$((running + 1))
    if [ $over = 1 ] && [ "$status" != TERMINATED ]; then continue; fi
    [ "$status" = TERMINATED ] || continue
    if [ $over = 1 ] && ! gcloud storage ls "$REC/$system.finished" >/dev/null 2>&1; then
      echo "$(date -u +%T) $system stopped past the run budget: starting $name to record and copy its results"
      gcloud compute instances start "$name" --zone "$ZONE"
    elif gcloud storage ls "$REC/$system.finished" >/dev/null 2>&1; then
      echo "$(date -u +%T) $system finished ($(gcloud storage cat "$REC/$system.finished" 2>/dev/null)): deleting $name"
      gcloud compute instances delete "$name" --zone "$ZONE" --quiet --delete-disks=all
    elif gcloud storage ls "$REC/$system.move-on-demand" >/dev/null 2>&1; then
      echo "$(date -u +%T) $system preempted twice in $(gcloud storage cat "$REC/$system.move-on-demand"): moving $name to on-demand"
      gcloud compute instances set-scheduling "$name" --zone "$ZONE" --provisioning-model STANDARD --clear-instance-termination-action &&
        gcloud compute instances add-metadata "$name" --zone "$ZONE" --metadata rbench-spot=0 &&
        gcloud storage rm "$REC/$system.move-on-demand" &&
        gcloud compute instances start "$name" --zone "$ZONE"
    else
      echo "$(date -u +%T) $system stopped (preempted): starting $name again"
      gcloud compute instances start "$name" --zone "$ZONE"
    fi
  done < <(gcloud compute instances list --filter "labels.rbench-run=$label" --format 'value(name,status,labels.rbench-system)')
  [ "$left" = 0 ] && { echo "no VMs left for $RUN (spent about \$$spend)"; exit 0; }
  spend=$(awk -v s="$spend" -v r="$running" -v n="$left" -v v="$VM_HOUR" -v d="$DISK_HOUR" -v i="$INTERVAL" \
    'BEGIN { printf "%.2f", s + (r * v + n * d) * i / 3600 }')
  echo "$spend" > "$SPEND_FILE"
  if [ $over = 0 ] && awk -v s="$spend" -v b="$BUDGET" 'BEGIN { exit !(s >= b) }'; then
    over=1
    echo "$(date -u +%T) run budget \$$BUDGET reached (about \$$spend): stopping every VM"
    gcloud storage cp - "$REC/budget-stop" <<< "$(date -u +%FT%T) spent about \$$spend of \$$BUDGET" || true
    gcloud compute instances list --filter "labels.rbench-run=$label" --format 'value(name)' |
      while read -r name; do gcloud compute instances add-metadata "$name" --zone "$ZONE" --metadata rbench-budget-stop=1; done
  fi
  sleep "$INTERVAL"
done
