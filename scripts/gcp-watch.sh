#!/usr/bin/env bash
# DRAFT, not run: keeps a full-scale run's VMs going (METHOD §8a). Every
# INTERVAL seconds, for each VM of the run that is stopped (TERMINATED):
#   - it finished (<bucket>/<run>/<system>.finished): delete the VM and its disks;
#   - it asked to move to on-demand after two preemptions in one area
#     (<system>.move-on-demand): switch it to the STANDARD provisioning model
#     (same machine type, disk and data), mark it as no longer spot, start it;
#   - otherwise it was preempted: start it again; its startup script resumes
#     the run from the data disk and records the lost area.
#   RUN=<run> BUCKET=gs://<bucket> [ZONE=us-central1-a] [INTERVAL=300] scripts/gcp-watch.sh
set -uo pipefail
: "${RUN:?}" "${BUCKET:?}"
ZONE=${ZONE:-us-central1-a}
INTERVAL=${INTERVAL:-300}
REC="${BUCKET%/}/$RUN"
label=${RUN//[^a-z0-9-]/-}
while :; do
  left=0
  while read -r name status system; do
    [ -n "$name" ] || continue
    left=$((left + 1))
    [ "$status" = TERMINATED ] || continue
    if gcloud storage ls "$REC/$system.finished" >/dev/null 2>&1; then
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
  [ "$left" = 0 ] && { echo "no VMs left for $RUN"; exit 0; }
  sleep "$INTERVAL"
done
