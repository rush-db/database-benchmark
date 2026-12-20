#!/usr/bin/env bash
# DRAFT, not run: create one n2-standard-16 VM per system in us-central1 for a
# full-scale run (METHOD §8, §8a). Prints the cost estimate first and asks
# before creating anything; refuses when the expected cost exceeds BUDGET
# (default 900 USD). Each VM runs scripts/gcp-vm-startup.sh: one system,
# results to the bucket, then it powers itself off; GCE's own
# --max-run-duration (the cap plus an hour, per boot) deletes an on-demand VM
# or stops a spot one if anything hangs, and scripts/gcp-watch.sh, which
# stops the whole run at BUDGET, restarts or deletes it.
#
#   REPO=https://github.com/rush-db/database-benchmark COMMIT=<harness commit> \
#   BUCKET=gs://<bucket> RUN=<date>-full DEV_RESULTS="results/<dev run> ..." \
#   [ONLY="qdrant neo4j"] [NOTIFY_WEBHOOK=<url>] [DATASET_MIRROR=<url>] \
#   [SPOT=all|none|under:<hours>] [DISK_TYPE=pd-ssd|pd-balanced DISK_GB=1000] \
#   [TIMING_FROM=<system>=<other>] [BUDGET=900] [DRY_RUN=1] scripts/gcp-launch.sh
#
# One VM first (FIRST, default the first system that reads no LDBC SF100, so
# its datasets come quickly): the launcher checks that GCE accepted its
# scheduling (provisioning model, max run duration, termination action) and
# waits until the VM writes <system>.running, the benchmark started, at most
# FIRST_WAIT_S (default 2 h); only then does it create the others. On a
# failure it creates nothing more and says why; the first VM keeps running.
#
# DRY_RUN=1 calls nothing on GCP and asks nothing. It checks that COMMIT is
# in REPO (git ls-remote), the startup script, the pinned embeddings and
# every system's datasets; prints the estimate, the budget check and the
# caps; then, per VM, the gcloud command it would run, the metadata the VM
# reads, what the VM does with it, where its results land and how it powers
# off; and last the gcp-watch.sh command with the run's rates. PROJECT and
# IMAGE are placeholders unless given.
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
DRY_RUN=${DRY_RUN:-0}
ZONE=${ZONE:-us-central1-a}
IMAGE_FAMILY=${IMAGE_FAMILY:-ubuntu-2404-lts-amd64}
SPOT=${SPOT:-none}
DISK_TYPE=${DISK_TYPE:-pd-ssd}
DISK_GB=${DISK_GB:-1000}
BUDGET=${BUDGET:-900}
REC="${BUCKET%/}/$RUN"
label=${RUN//[^a-z0-9-]/-}
if [ "$DRY_RUN" = 1 ]; then
  PROJECT=${PROJECT:-<project>}; IMAGE=${IMAGE:-<latest $IMAGE_FAMILY>}
  gc() { printf 'would run: gcloud'; printf ' %q' "$@"; echo; }
else
  PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
  # Pin the image, not the family, so every VM boots the same one.
  IMAGE=${IMAGE:-$(gcloud compute images describe-from-family "$IMAGE_FAMILY" --project ubuntu-os-cloud --format='value(name)')}
  gc() { gcloud "$@"; }
fi
CAPS=$(mktemp)
LIMITS=$(mktemp)  # system<TAB>area<TAB>limit s of one area repetition (the runner's RBENCH_AREA_LIMITS)
BUDGET_OUT=$(mktemp)

# Checks that need no GCP. The VMs clone REPO and check out COMMIT, so COMMIT
# must be reachable from one of REPO's branches (a commit of a private branch
# is not), and the metadata values must not hold the list separator.
tips=$(git ls-remote --heads "$REPO" | cut -f1) || { echo "cannot read $REPO" >&2; exit 2; }
git cat-file -e "$COMMIT^{commit}" 2>/dev/null || { echo "commit $COMMIT is not in this repository" >&2; exit 2; }
reachable=0
for t in $tips; do git merge-base --is-ancestor "$COMMIT" "$t" 2>/dev/null && { reachable=1; break; }; done
[ $reachable = 1 ] || { echo "commit $COMMIT is on no branch of $REPO: the VMs could not check it out" >&2; exit 2; }
for v in "$REPO" "$BUCKET" "$RUN" "${NOTIFY_WEBHOOK:-}" "${DATASET_MIRROR:-}"; do
  case $v in *,*) echo "a metadata value holds a comma: $v" >&2; exit 2 ;; esac
done
bash -n scripts/gcp-vm-startup.sh
case $DISK_TYPE/$DISK_GB in
  pd-ssd/1000) disk=pd-ssd-1tb ;;
  pd-ssd/500) disk=pd-ssd-500gb ;;
  pd-balanced/500) disk=pd-balanced ;;
  *) echo "DISK_TYPE/DISK_GB $DISK_TYPE/$DISK_GB has no price in gcp-budget.py" >&2; exit 2 ;;
esac
# The budget check: spot only when every VM is spot (under:<h> is checked at on-demand prices).
prov=on-demand; [ "$SPOT" = all ] && prov=spot

rc=0
# shellcheck disable=SC2086
.venv/bin/python scripts/gcp-budget.py $DEV_RESULTS ${ONLY:+--only "$ONLY"} ${TIMING_FROM:+--timing-from "$TIMING_FROM"} \
  --budget "$BUDGET" --provisioning "$prov" --disk "$disk" --caps "$CAPS" --area-limits "$LIMITS" > "$BUDGET_OUT" || rc=$?
cat "$BUDGET_OUT"
[ $rc = 0 ] || { echo "over the budget (\$$BUDGET): nothing created" >&2; exit 3; }
[ -s "$CAPS" ] || { echo "no systems to run" >&2; exit 2; }
rates=$(sed -n 's/^rates for scripts\/gcp-watch.sh: //p' "$BUDGET_OUT")
if [ "$DRY_RUN" = 1 ]; then
  echo "dry run: nothing is created"
else
  read -r -p "Create these VMs in $PROJECT/$ZONE (image $IMAGE, commit $COMMIT, SPOT=$SPOT, $DISK_GB GB $DISK_TYPE)? [y/N] " ok
  [ "$ok" = y ] || { echo "nothing created"; exit 1; }
fi

# The hybrid area's pinned embeddings, built once here: checked against
# manifest.toml, then copied to the run's folder, where every VM takes them.
if [ "$DRY_RUN" = 1 ]; then  # check only: embedding is minutes of CPU on a host that may be timing
  .venv/bin/python -c 'import sys; sys.path.insert(0, "datasets"); import embed; embed.check("beir-scidocs", "datasets/cache/beir-scidocs")' && echo "beir-scidocs: pinned embeddings present"
else
  .venv/bin/python datasets/embed.py beir-scidocs
fi
gc storage cp datasets/cache/beir-scidocs/bge-small-en-v1.5.* "$REC/datasets/beir-scidocs/"

needs() {  # the datasets a system's VM fetches (an unknown system stops here, not on the VM)
  .venv/bin/python -c 'import sys; from rbench.datasets import system_fetch_names; from rbench.harness.systems import load_system; print(" ".join(system_fetch_names(load_system(sys.argv[1]), "full")))' "$1"
}
if [ -z "${FIRST:-}" ]; then
  while IFS=$'\t' read -r system _; do
    [[ " $(needs "$system") " == *" ldbc-snb-sf100 "* ]] || { FIRST=$system; break; }
  done < "$CAPS"
  FIRST=${FIRST:-$(head -1 "$CAPS" | cut -f1)}
fi
grep -q "^$FIRST"$'\t' "$CAPS" || { echo "FIRST=$FIRST is not in this run" >&2; exit 2; }
{ grep "^$FIRST"$'\t' "$CAPS"; grep -v "^$FIRST"$'\t' "$CAPS" || true; } > "$CAPS.ordered"

# The first VM: GCE's scheduling as asked for, then the benchmark running.
check_first() {
  local name="rbench-$label-$FIRST" spot=$1 cap_total=$2 want got waited=0
  if [ $spot = 1 ]; then want="SPOT $((cap_total + 3600))s STOP"; else want="STANDARD $((cap_total + 3600))s DELETE"; fi
  if [ "$DRY_RUN" = 1 ]; then
    echo; echo "first VM: $name. Then: check that GCE accepted '$want' (gcloud compute instances describe $name --zone $ZONE --format 'value(scheduling.provisioningModel,scheduling.maxRunDuration.seconds,scheduling.instanceTerminationAction)'),"
    echo "  wait up to ${FIRST_WAIT_S:-7200} s for $REC/$FIRST.running, then create the other $(($(wc -l < "$CAPS") - 1)) VMs"
    return 0
  fi
  got=$(gcloud compute instances describe "$name" --project "$PROJECT" --zone "$ZONE" \
    --format 'value(scheduling.provisioningModel,scheduling.maxRunDuration.seconds,scheduling.instanceTerminationAction)' | awk '{print $1, $2 "s", $3}')
  [ "$got" = "$want" ] || { echo "GCE scheduling of $name is '$got', not '$want': nothing more created; delete it with gcloud compute instances delete $name --zone $ZONE" >&2; exit 4; }
  echo "$name: GCE accepted $got; waiting for the benchmark to start"
  until gcloud storage ls "$REC/$FIRST.running" >/dev/null 2>&1; do
    if gcloud storage ls "$REC/$FIRST.finished" >/dev/null 2>&1; then
      echo "$FIRST ended before its benchmark started: $(gcloud storage cat "$REC/$FIRST.finished"); see $REC/$FIRST-startup.log. Nothing more created" >&2; exit 4
    fi
    [ $waited -ge "${FIRST_WAIT_S:-7200}" ] && { echo "$FIRST not running after $waited s: nothing more created; the VM keeps going" >&2; exit 4; }
    sleep 60; waited=$((waited + 60))
  done
  echo "$FIRST: benchmark running after $waited s; creating the others"
}

# The list on fd 3: gcloud inside the loop must not read it.
while IFS=$'\t' read -r system cap_main cap_total proj_h <&3; do
  need=$(needs "$system")
  name="rbench-$label-$system"
  spot=0
  case $SPOT in
    all) spot=1 ;;
    under:*) awk -v p="$proj_h" -v u="${SPOT#under:}" 'BEGIN{exit !(p != "" && p < u)}' && spot=1 ;;
  esac
  # GCE's own hard stop an hour after the cap, per boot (the VM stops itself
  # first): an on-demand VM is deleted, a spot one stopped for gcp-watch.sh,
  # which starts it again so its cap check records and copies its results.
  if [ $spot = 1 ]; then
    sched=(--provisioning-model SPOT --max-run-duration "$((cap_total + 3600))s" --instance-termination-action STOP)
  else
    sched=(--provisioning-model STANDARD --max-run-duration "$((cap_total + 3600))s" --instance-termination-action DELETE)
  fi
  limits=$(awk -v s="$system" '$1 == s {printf "%s%s:%s", sep, $2, $3; sep=";"}' "$LIMITS")
  meta="rbench-system=$system,rbench-area-limits=$limits,rbench-repo=$REPO,rbench-commit=$COMMIT,rbench-bucket=$BUCKET,rbench-run=$RUN,rbench-cap-main-s=$cap_main,rbench-cap-total-s=$cap_total,rbench-spot=$spot,rbench-webhook=${NOTIFY_WEBHOOK:-},rbench-dataset-mirror=${DATASET_MIRROR:-}"
  if [ "$DRY_RUN" = 1 ]; then
    echo
    echo "== $name ($( [ $spot = 1 ] && echo spot || echo on-demand ); projected ${proj_h:-?} h, caps main $((cap_main / 3600)) h / total $((cap_total / 3600)) h)"
    echo "metadata:"; tr ',' '\n' <<< "$meta" | sed 's/^/  /'
    echo "  startup-script: scripts/gcp-vm-startup.sh (sha256 $(sha256sum scripts/gcp-vm-startup.sh | cut -c1-16)...)"
    echo "on the VM: format the $DISK_GB GB $DISK_TYPE data disk on first boot, Docker on it; clone $REPO at $COMMIT; make setup;"
    echo "  fetch $need; pinned embeddings from $REC/datasets/beir-scidocs/;"
    echo "  SCALE=full ONLY=$system scripts/queue.sh, main phase capped at $cap_main s, every phase at $cap_total s of running time"
    echo "results: $REC/$RUN-$system/ (and -cold, -defaults), $REC/$system.running (benchmark started), $REC/$system-startup.log, $REC/$system.finished (done | capped | failed: <step> | stopped: run budget)"
    echo "  preemptions: $REC/$system.preemptions; two in one area: $REC/$system.move-on-demand"
    echo "power-off: shutdown -h after the results are copied; GCE stops it at $((cap_total + 3600)) s of one boot; gcp-watch.sh deletes the VM and its disks once $system.finished exists"
  fi
  gc compute instances create "$name" \
    --project "$PROJECT" --zone "$ZONE" \
    --machine-type n2-standard-16 --min-cpu-platform "Intel Ice Lake" \
    --image "$IMAGE" --image-project ubuntu-os-cloud \
    --boot-disk-size 50GB --boot-disk-type pd-balanced \
    --create-disk "name=$name-data,device-name=data,size=${DISK_GB}GB,type=$DISK_TYPE,auto-delete=yes" \
    "${sched[@]}" \
    --scopes storage-rw \
    --labels "rbench-run=$label,rbench-system=$system" \
    --metadata "$meta" \
    --metadata-from-file startup-script=scripts/gcp-vm-startup.sh
  [ "$system" = "$FIRST" ] && check_first $spot "$cap_total"
done 3< "$CAPS.ordered"
watch="RUN=$RUN BUCKET=$BUCKET ZONE=$ZONE $rates scripts/gcp-watch.sh"
if [ "$DRY_RUN" = 1 ]; then
  echo; echo "then, for the whole run: $watch"
  echo "dry run done: $(wc -l < "$CAPS") VMs"; exit 0
fi
echo "created; keep this running for restarts, the run budget and clean-up: $watch"
echo "follow with: gcloud storage ls $REC/  and  gcloud compute instances list --filter=labels.rbench-run=$label"
echo "afterwards: gcloud storage rsync -r $REC results/$RUN-vms && .venv/bin/rbench merge results/$RUN results/$RUN-vms/*-<system> ..."
