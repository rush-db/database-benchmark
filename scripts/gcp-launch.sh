#!/usr/bin/env bash
# DRAFT, not run: create one n2-standard-16 VM per system in us-central1 for a
# full-scale run (METHOD §8, §8a). Prints the cost estimate first and asks
# before creating anything. Each VM runs scripts/gcp-vm-startup.sh: one
# system, results to the bucket, then it powers itself off; GCE's own
# --max-run-duration deletes it at its cap plus an hour if anything hangs.
#
#   REPO=https://github.com/rush-db/database-benchmark COMMIT=<harness commit> \
#   BUCKET=gs://<bucket> RUN=<date>-full DEV_RESULTS="results/<dev run> ..." \
#   [ONLY="qdrant neo4j"] [NOTIFY_WEBHOOK=<url>] [DATASET_MIRROR=<url>] \
#   [SPOT=all|none|under:<hours>] [DISK_TYPE=pd-ssd|pd-balanced DISK_GB=1000] scripts/gcp-launch.sh
#
# One disk type and size for every VM: pd-ssd and pd-balanced performance
# scales with size, so different sizes would not be identical hosts
# (gcp-budget.py prints each option's cost). Local NVMe SSD is priced there
# but not wired here: it needs the startup script to put Docker on the NVMe
# devices and keep datasets and results on the boot disk.
#
# SPOT (default none): spot VMs are the same machines at a lower price; a
# preemption stops the VM, scripts/gcp-watch.sh starts it again and the run
# resumes with every completed repetition kept, so a preemption costs the lost
# repetition only. A system preempted twice in one area is moved to on-demand.
# under:24 puts systems projected under 24 h on spot and the rest on-demand.
# Run scripts/gcp-watch.sh (RUN, BUCKET) for the whole run; it also deletes
# finished VMs.
#
# Needs: gcloud authenticated on the project, the bucket created, the repo at
# COMMIT public (the VMs clone it). Every VM gets the same image, machine type,
# CPU platform, disk class and zone, so rbench merge accepts their results.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${REPO:?}" "${COMMIT:?}" "${BUCKET:?}" "${RUN:?}" "${DEV_RESULTS:?dev-scale results directories for the estimate}"
PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
ZONE=${ZONE:-us-central1-a}
IMAGE_FAMILY=${IMAGE_FAMILY:-ubuntu-2404-lts-amd64}
# Pin the image, not the family, so every VM boots the same one.
IMAGE=${IMAGE:-$(gcloud compute images describe-from-family "$IMAGE_FAMILY" --project ubuntu-os-cloud --format='value(name)')}
CAPS=$(mktemp)

# shellcheck disable=SC2086
.venv/bin/python scripts/gcp-budget.py $DEV_RESULTS ${ONLY:+--only "$ONLY"} --caps "$CAPS"
SPOT=${SPOT:-none}
read -r -p "Create these VMs in $PROJECT/$ZONE (image $IMAGE, commit $COMMIT)? [y/N] " ok
[ "$ok" = y ] || { echo "nothing created"; exit 1; }

# The hybrid area's pinned embeddings, built once here: checked against
# manifest.toml, then copied to the run's folder, where every VM takes them.
.venv/bin/python datasets/embed.py beir-scidocs
gcloud storage cp datasets/cache/beir-scidocs/bge-small-en-v1.5.* "${BUCKET%/}/$RUN/datasets/beir-scidocs/"

while IFS=$'\t' read -r system cap_main cap_total proj_h; do
  name="rbench-${RUN//[^a-z0-9-]/-}-$system"
  spot=0
  case $SPOT in
    all) spot=1 ;;
    under:*) awk -v p="$proj_h" -v u="${SPOT#under:}" 'BEGIN{exit !(p != "" && p < u)}' && spot=1 ;;
  esac
  if [ $spot = 1 ]; then
    sched=(--provisioning-model SPOT --instance-termination-action STOP)
  else
    # GCE's own hard stop an hour after the cap (the VM stops itself first).
    sched=(--provisioning-model STANDARD --max-run-duration "$((cap_total + 3600))s" --instance-termination-action DELETE)
  fi
  gcloud compute instances create "$name" \
    --project "$PROJECT" --zone "$ZONE" \
    --machine-type n2-standard-16 --min-cpu-platform "Intel Ice Lake" \
    --image "$IMAGE" --image-project ubuntu-os-cloud \
    --boot-disk-size 50GB --boot-disk-type pd-balanced \
    --create-disk "name=$name-data,device-name=data,size=${DISK_GB:-1000}GB,type=${DISK_TYPE:-pd-ssd},auto-delete=yes" \
    "${sched[@]}" \
    --scopes storage-rw \
    --labels "rbench-run=${RUN//[^a-z0-9-]/-},rbench-system=$system" \
    --metadata "rbench-system=$system,rbench-repo=$REPO,rbench-commit=$COMMIT,rbench-bucket=$BUCKET,rbench-run=$RUN,rbench-cap-main-s=$cap_main,rbench-cap-total-s=$cap_total,rbench-spot=$spot,rbench-webhook=${NOTIFY_WEBHOOK:-},rbench-dataset-mirror=${DATASET_MIRROR:-}" \
    --metadata-from-file startup-script=scripts/gcp-vm-startup.sh
done < "$CAPS"
echo "created; keep scripts/gcp-watch.sh running (RUN=$RUN BUCKET=$BUCKET) for restarts and clean-up; follow with: gcloud storage ls $BUCKET/$RUN/  and  gcloud compute instances list --filter=labels.rbench-run=${RUN//[^a-z0-9-]/-}"
echo "afterwards: gcloud storage rsync -r $BUCKET/$RUN results/$RUN-vms && .venv/bin/rbench merge results/$RUN results/$RUN-vms/*-<system> ..."
