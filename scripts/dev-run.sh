#!/usr/bin/env bash
# Run every system at one scale, one system at a time (dev on a shared
# workstation, full on a dedicated host or VM).
# Usage: scripts/dev-run.sh [system ...]      (default: every system in `rbench list`)
#   SCALE=dev|full  PROFILE=profiles/workstation-12g.env  REPS=3  OUT=results/<date>-<host>-<scale>
#   AREAS="vector write"   only these areas (default: every area the system takes part in at that scale)
#   RESUME_REPS=1          keep completed repetitions of every system on resume (see below)
#   SYSTEM_MAX_S=<seconds> wall-clock cap of each system's run (default none; the budget
#                          guard of METHOD §8a, from scripts/gcp-budget.py): past it the run is
#                          stopped and every area without REPS repetitions is recorded as not
#                          run (scripts/budget-stop.py); exit code 5 says the cap was hit.
#   AREA_MAX_S=<seconds>   wall-clock limit of one area repetition (default none): past it the
#                          area is recorded as timed out; a container system goes on with its
#                          next area on a new stack, and a second timeout (or any timeout of an
#                          embedded system) stops it, its later areas recorded as not run.
#   AREA_LIMITS=<file>     per-system, per-area limits (scripts/gcp-budget.py --area-limits);
#                          AREA_MAX_S applies to an area the file does not list.
#                          A stack that does not answer a no-op within 60 s (RBENCH_HANG_S) is
#                          restarted on a new, empty stack before the repetition, always.
#
# Resumable: re-run with the same OUT and it skips every area that already has
# REPS complete repetitions. An area with fewer is cleared and re-run in full,
# so its repetitions always come from one uninterrupted stack. Systems with
# fresh_stack_per_rep keep their completed repetitions; RESUME_REPS=1 keeps
# them for every system (the resumed repetitions then start on a new stack,
# which the run's log shows). To stop: scripts/dev-stop.sh (or kill this
# script, then `rbench down <system>`).
#
# Before each system it waits until the host has MIN_FREE_GB of available
# memory, so a run never pushes other work on the machine into swap; after
# WAIT_MAX_S (default 3 h) it says so (scripts/notify.sh) and stops with exit code 4.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/notify.sh
SCALE=${SCALE:-dev}
PROFILE=${PROFILE:-profiles/workstation-12g.env}
REPS=${REPS:-3}
OUT=${OUT:-results/$(date -u +%Y-%m-%d)-$(hostname)-$SCALE}
MIN_FREE_GB=${MIN_FREE_GB:-14}
WAIT_MAX_S=${WAIT_MAX_S:-10800}
set -a; . "$PROFILE"; set +a
export RBENCH_HOST_PROFILE=$(basename "$PROFILE" .env)
[ "${RESUME_REPS:-0}" = 1 ] && export RBENCH_RESUME_REPS=all
[ -n "${AREA_MAX_S:-}" ] && export RBENCH_AREA_MAX_S=$AREA_MAX_S
[ -n "${AREA_LIMITS:-}" ] && export RBENCH_AREA_LIMITS=$(realpath "$AREA_LIMITS")
case $SCALE in
  dev) scale_args=(--scale dev) ;;
  full) scale_args=(--scale full --i-know) ;;
  *) echo "SCALE must be dev or full" >&2; exit 2 ;;
esac
mkdir -p "$OUT"
echo $$ > "$OUT/dev-run.pid"

systems=("$@")
[ ${#systems[@]} -gt 0 ] || mapfile -t systems < <(.venv/bin/rbench list | awk '{print $1}')

# Dataset cuts are built once, on the harness cores, before any database
# starts: only those the areas of these systems read (the last line says
# whether the hybrid area's embeddings are needed).
mapfile -t prep < <(taskset -c "$LOADGEN_CPUSET" .venv/bin/python - "$SCALE" "${AREAS:-}" "${systems[@]}" <<'PY'
import sys
from rbench.datasets import data_areas, prepare
from rbench.harness.systems import load_system
scale, only = sys.argv[1], sys.argv[2].split()
areas = sorted({a for n in sys.argv[3:] for a in data_areas(load_system(n), scale) if not only or a in only})
print("\n".join(prepare(scale, areas)))
print("embed" if "hybrid" in areas else "no-embed")
PY
)
[ ${#prep[@]} -gt 0 ] || { echo "dataset preparation failed" >&2; exit 1; }
printf '%s\n' "${prep[@]:0:${#prep[@]}-1}"
if [ "${prep[-1]}" = embed ]; then
  EMBED_THREADS=4 taskset -c "$LOADGEN_CPUSET" .venv/bin/python datasets/embed.py beir-scidocs
fi

# Areas of one system still to run; drops the lines of any incomplete area.
# Systems with fresh_stack_per_rep keep the lines of completed repetitions
# (each repetition runs on its own new stack) and drop only the partial one;
# the second output line lists the kept ones as area:rep for --skip-rep.
pending() {
  .venv/bin/python - "$1" "$OUT" "$REPS" "${AREAS:-}" "$SCALE" "${RESUME_REPS:-0}" <<'PY'
import json, os, sys
from rbench.harness.systems import load_system
name, out, reps = sys.argv[1], sys.argv[2], int(sys.argv[3])
only = sys.argv[4].split() if sys.argv[4] else None
system = load_system(name)
keep_reps = bool(system.extra.get("fresh_stack_per_rep")) or sys.argv[6] == "1"
areas = system.areas_at(sys.argv[5])
path = os.path.join(out, f"{name}.jsonl")
lines = [json.loads(l) for l in open(path)] if os.path.exists(path) else []
done = {}
stopped = {l["area"] for l in lines if l["kind"] == "not_run"}  # budget cap: never re-run
for l in lines:
    if l["kind"] == "area_done" and l["rep"] >= 1:
        done.setdefault(l["area"], set()).add(l["rep"])
todo = [a for a in areas if a not in stopped and len(done.get(a, ())) < reps and (only is None or a in only)]
def keep(l):
    if l["area"] not in todo:
        return True
    return keep_reps and l["rep"] in done.get(l["area"], ())
if lines and todo:
    with open(path + ".tmp", "w") as fh:
        for l in lines:
            if keep(l):
                fh.write(json.dumps(l) + "\n")
    os.replace(path + ".tmp", path)
print(" ".join(todo))
print(" ".join(f"{a}:{r}" for a in todo for r in sorted(done.get(a, ())) if keep_reps))
PY
}

for s in "${systems[@]}"; do
  { read -r todo; read -r skips; } < <(pending "$s")
  if [ -z "$todo" ]; then echo "$(date -u +%T) -- $s already complete"; continue; fi
  waited=0
  while [ "$(awk '/MemAvailable/ {print int($2/1048576)}' /proc/meminfo)" -lt "$MIN_FREE_GB" ]; do
    if [ "$waited" -ge "$WAIT_MAX_S" ]; then
      say "$s not started: under ${MIN_FREE_GB} GB of memory free for ${WAIT_MAX_S} s; stopped"
      rm -f "$OUT/dev-run.pid"; exit 4
    fi
    [ "$waited" = 0 ] && say "waiting for ${MIN_FREE_GB} GB free before $s"
    sleep 60; waited=$((waited + 60))
  done
  echo "$(date -u +%T) == $s ($todo)${skips:+, keeping $skips}"
  args=(); for a in $todo; do args+=(--area "$a"); done
  for k in $skips; do args+=(--skip-rep "$k"); done
  cap=()
  [ -n "${SYSTEM_MAX_S:-}" ] && cap=(timeout --signal=TERM --kill-after=120 "$SYSTEM_MAX_S")
  # `|| rc=$?`: under set -e a failing or capped run would otherwise end this
  # script before the cap is recorded (budget-stop.py) or the next system runs.
  rc=0
  "${cap[@]}" .venv/bin/rbench run "$s" "${args[@]}" "${scale_args[@]}" --reps "$REPS" --out "$OUT" >> "$OUT/$s.log" 2>&1 || rc=$?
  if [ -n "${SYSTEM_MAX_S:-}" ] && { [ $rc = 124 ] || [ $rc = 137 ]; }; then
    .venv/bin/rbench down "$s" >/dev/null 2>&1 || true
    stopped=$(.venv/bin/python scripts/budget-stop.py "$OUT" "$s" "$REPS" "$SCALE" "$SYSTEM_MAX_S")
    say "$s stopped at its ${SYSTEM_MAX_S} s cap; not run: ${stopped:-none}"
    budget_hit=1
  elif [ $rc = 0 ]; then
    echo "$(date -u +%T) -> $s ok"
  else
    echo "$(date -u +%T) -> $s finished with failures (see $OUT/$s.log)"
    failed=1
  fi
done
.venv/bin/rbench report "$OUT" >/dev/null
rm -f "$OUT/dev-run.pid"
echo "$(date -u +%T) done: $OUT/summary.json"
[ "${budget_hit:-0}" = 1 ] && exit 5
[ "${failed:-0}" = 1 ] && exit 1
exit 0
