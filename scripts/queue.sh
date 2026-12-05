#!/usr/bin/env bash
# One consistent pass of every system: same committed harness, same profile,
# 3 reps, one system at a time, in the order below. Start it only on a host
# with nothing else running.
#
#   scripts/queue.sh                           all phases
#   PHASES="main cold" scripts/queue-...sh     a subset; resumable (re-run continues)
#
# Phases, in order:
#   main        every system, every area                     -> $OUT
#   milvus-v10  Milvus with its opt-in index versions 10 / 4  -> $OUT-milvus-v10
#   cold        RBENCH_COLD=only: first ANN series, warm sweep then cold start -> $OUT-cold
#   defaults    RBENCH_PROFILE=defaults (shipped defaults, CHARTER §3), vector,
#               filtering and text only, systems
#               with a compose.defaults.yml; DEFAULTS_AREAS="vector text" narrows it -> $OUT-defaults
#
# SCALE=dev (default) or full; PROFILE names the host profile (dev-run.sh).
# On a VM: RESULTS_BUCKET=gs://<bucket>/<prefix> copies each phase's results
# directory there after every system (gcloud storage rsync), and
# NOTIFY_WEBHOOK=<url> gets every status line (scripts/notify.sh). Every
# status line is also appended to $OUT/queue.log. To survive a VM restart run
# it as a service: scripts/queue-service.sh.
#
# Host time on profiles/workstation-12g.env is dominated by filtered ANN
# sweeps and the slowest systems; plan several days for main, and run the
# defaults phase in its own window.
# Before starting (each check aborts the queue if it fails):
#   - the harness is committed (`rbench run --scale dev` refuses a dirty tree);
#   - `make lock` has pulled the re-pinned images and recorded their digests
#     (no "pending-make-lock" left in systems/*/digests.lock);
#   - the client libraries are installed (`make setup`: pgvector-python, cbor2, ladybug, pyarrow,
#     elasticsearch, clickhouse-connect, redis, lancedb, and .venv-duckdb);
#   - unit tests pass (`make test`).
#
# Contention = a build process (rustc, cargo, cc1plus, rust-lld), a container
# that is not the run's own (rbench-*), load1 above CONTENTION_LOAD (default:
# the host's CPU count, more runnable threads than CPUs) or a sampler that
# missed its 30 s interval by more than a minute (the host starved it). Before
# each system: wait until there is none and load1 < MAX_LOAD, at most
# WAIT_MAX_S (default 3 h), then stop. A sampler logs host state every 30 s to
# $OUT/host.log and marks contended samples; when free disk falls under
# DISK_STOP_GB (default 10) it stops the running system (dev-stop.sh) and says
# so; scripts/mem-guard.sh pauses the
# run's containers when the host runs short of memory and logs it. After each
# system, every area whose time span holds a CONTENTION sample or a memory-guard
# PAUSE is moved to <system>.contended-<time>.jsonl and re-run, at most
# MAX_RERUNS times; then the queue stops and asks.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/notify.sh
export SCALE=${SCALE:-dev}
[ -n "${PROFILE:-}" ] && export PROFILE
OUT=${OUT:-results/$(date -u +%F)-$SCALE}
PHASES=${PHASES:-main milvus-v10 cold defaults}
MAX_LOAD=${MAX_LOAD:-6}
CONTENTION_LOAD=${CONTENTION_LOAD:-$(nproc)}
MAX_RERUNS=${MAX_RERUNS:-2}
WAIT_MAX_S=${WAIT_MAX_S:-10800}
DISK_STOP_GB=${DISK_STOP_GB:-10}
mkdir -p "$OUT"
export QUEUE_LOG=$PWD/$OUT/queue.log

# Order: the slowest systems last (Relate, Memgraph, SurrealDB), so a long
# system never holds the others back.
# ladybug, duckdb and lancedb run embedded (in-process, their own class; CHARTER §2): no container,
# so scripts/mem-guard.sh cannot pause them; their systemd scope caps their memory.
SYSTEMS=(neo4j falkordb helixdb qdrant rushdb mongodb milvus paradedb age pgvector weaviate chroma serenedb elasticsearch clickhouse redis valkey ladybug duckdb lancedb relate memgraph surrealdb)

# ONLY="rushdb ladybug" runs just those systems (in that order) in every phase.
[ -n "${ONLY:-}" ] && read -ra SYSTEMS <<< "$ONLY"
free_gb() { df -BG --output=avail "$OUT" | tail -1 | tr -dc 0-9; }  # the disk the results (and on a VM, Docker) live on
MIN_FREE_GB=${MIN_FREE_GB:-40}


# --- preconditions -------------------------------------------------------------
if [ -n "$(.venv/bin/python -c 'from rbench.harness.env import dirty_paths; print(" ".join(dirty_paths()))')" ]; then
  echo "harness has uncommitted changes; commit first (CHARTER §1)" >&2; exit 2
fi
if ! .venv/bin/python -c 'import pgvector, cbor2, ladybug, pyarrow, elasticsearch, clickhouse_connect, redis, lancedb, fastembed, h5py' 2>/dev/null && [ -x .venv-duckdb/bin/python ]; then
  echo "client libraries missing (pgvector-python, cbor2, ladybug, pyarrow, elasticsearch, clickhouse-connect, redis, lancedb, .venv-duckdb): run \`make setup\` first (CHARTER §12)" >&2; exit 2
fi
if grep -l "pending-make-lock" systems/*/digests.lock >/dev/null 2>&1; then
  echo "run \`make lock\` first: $(grep -l pending-make-lock systems/*/digests.lock | tr '\n' ' ')" >&2; exit 2
fi
# Every image runs by its locked digest (compose.yml names tag@sha256), so a
# vendor rebuilding a tag cannot change what a fresh host pulls.
unpinned=$(.venv/bin/python -c 'from rbench.harness.systems import all_systems, compose_unpinned; print("\n".join(p for s in all_systems() for p in compose_unpinned(s)))')
if [ -n "$unpinned" ]; then
  echo "images not pinned by digest in compose.yml (run \`make lock\`):" >&2; echo "$unpinned" >&2; exit 2
fi

# One harness commit per run (METHOD.md §1): recorded now, checked before every system.
START_COMMIT=$(git rev-parse HEAD)
harness_unchanged() {
  [ "$(git rev-parse HEAD)" = "$START_COMMIT" ] &&
    [ -z "$(.venv/bin/python -c 'from rbench.harness.env import dirty_paths; print(" ".join(dirty_paths()))')" ]
}

# --- host monitoring -----------------------------------------------------------
builds() { pgrep -x rustc; pgrep -x rust-lld; pgrep -x cc1plus; pgrep -x cargo; }
foreign() { docker ps --format '{{.Names}}' | grep -vE '^rbench-'; }
load1() { awk '{print $1}' /proc/loadavg; }
overloaded() { awk -v l="$(load1)" -v m="$CONTENTION_LOAD" 'BEGIN{exit !(l>m)}'; }
contended() { [ -n "$(builds)" ] || [ -n "$(foreign)" ] || overloaded; }

run_phase() {  # run_phase <out-dir> <system...>; extra env comes from the caller
  local out=$1; shift
  local hostlog=$out/host.log guardlog=$out/mem-guard.log
  mkdir -p "$out"
  snapshot() {  # snapshot <what> [extra contention reason]
    local mark=""
    if contended || [ -n "${2:-}" ]; then
      mark=" CONTENTION builds=$(builds | wc -l) foreign=$(foreign | tr '\n' ',') load1=$(load1)${2:+ $2}"
    fi
    { echo "$(date -u '+%F %T') $1:$mark $(uptime) disk_free_gb: $(free_gb)"; docker ps --format '  {{.Names}} {{.Image}} {{.Status}}'; } >> "$hostlog"
  }
  busy() { contended || awk -v l="$(load1)" -v m="$MAX_LOAD" 'BEGIN{exit !(l>m)}'; }
  precheck() {
    snapshot "before $1"
    local told=0 waited=0
    while busy; do
      snapshot "waiting before $1 (load1 $(load1))"
      [ $told = 0 ] && say "paused before $1, host busy (load1 $(load1), builds $(builds | wc -l), other containers: $(foreign | tr '\n' ' '))" && told=1
      if [ $waited -ge "$WAIT_MAX_S" ]; then
        say "$1 not started: host busy for ${WAIT_MAX_S} s; queue stopped"; exit 1
      fi
      sleep 60; waited=$((waited + 60))
    done
    [ $told = 1 ] && say "host clear again, starting $1"
  }
  # Moves aside every area whose span overlaps a CONTENTION sample or a
  # memory-guard PAUSE; prints the areas moved.
  set_aside() {
    .venv/bin/python - "$out" "$1" <<'PY'
import datetime as dt, json, os, sys
out, name = sys.argv[1], sys.argv[2]
path = os.path.join(out, f"{name}.jsonl")
utc = lambda s, f: dt.datetime.strptime(s, f).replace(tzinfo=dt.timezone.utc).timestamp()
marks = []
for l in open(os.path.join(out, "host.log")):
    if " CONTENTION " in l:
        marks.append(utc(l[:19], "%Y-%m-%d %H:%M:%S"))
guard = os.path.join(out, "mem-guard.log")
if os.path.exists(guard):
    pause = None
    for l in open(guard):
        if " PAUSE " in l:
            pause = utc(l[:19], "%Y-%m-%dT%H:%M:%S")
        elif " RESUME " in l and pause is not None:
            t, end = pause, utc(l[:19], "%Y-%m-%dT%H:%M:%S")
            while t <= end:
                marks.append(t)
                t += 15
            pause = None
lines = [json.loads(l) for l in open(path)] if os.path.exists(path) else []
span = {}
for d in lines:
    a = span.setdefault(d["area"], [d["ts"], d["ts"]])
    a[0], a[1] = min(a[0], d["ts"]), max(a[1], d["ts"])
bad = {a for a, (s, e) in span.items() if any(s - 30 <= m <= e + 30 for m in marks)}
if bad:
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H%M")
    with open(os.path.join(out, f"{name}.contended-{stamp}.jsonl"), "a") as fh:
        fh.writelines(json.dumps(d) + "\n" for d in lines if d["area"] in bad)
    with open(path + ".tmp", "w") as fh:
        fh.writelines(json.dumps(d) + "\n" for d in lines if d["area"] not in bad)
    os.replace(path + ".tmp", path)
print(" ".join(sorted(bad)))
PY
  }
  ( last=0 prev=$(date +%s) disk_told=0
    while :; do
      now=$(date +%s)
      # A sample more than a minute late: the host starved the sampler.
      if [ $((now - prev)) -gt 90 ]; then
        snapshot sample "missed-samples gap=$((now - prev))s"
      else
        snapshot sample
      fi
      prev=$now
      if [ "$(free_gb)" -lt "$DISK_STOP_GB" ] && [ $disk_told = 0 ]; then
        say "free disk $(free_gb) GB < $DISK_STOP_GB GB during a run; stopping the running system (dev-stop.sh)"
        OUT=$out scripts/dev-stop.sh >> "$hostlog" 2>&1
        disk_told=1
      fi
      if contended; then
        now=$(date +%s)
        if [ $((now - last)) -gt 600 ]; then
          say "contention during a timed run (builds $(builds | wc -l), other containers: $(foreign | tr '\n' ' ')); affected areas will be re-run; see $PWD/$hostlog"
          last=$now
        fi
      fi
      sleep 30
    done ) &
  local sampler=$!
  scripts/mem-guard.sh >> "$guardlog" 2>&1 &
  local guard=$!
  trap 'kill $sampler $guard 2>/dev/null' EXIT

  local s attempt moved start rc
  for s in "$@"; do
    start=$(date -u +%T)
    for attempt in $(seq 0 "$MAX_RERUNS"); do
      if [ "$(free_gb)" -lt "$MIN_FREE_GB" ]; then
        say "$s not started: $(free_gb) GB free < $MIN_FREE_GB; queue stopped"; exit 1
      fi
      precheck "$s"
      if ! harness_unchanged; then
        say "STOP before $s: the harness changed since the run started (started at $START_COMMIT, now $(git rev-parse HEAD), dirty: $(.venv/bin/python -c 'from rbench.harness.env import dirty_paths; print(" ".join(dirty_paths()))'))"
        exit 3
      fi
      OUT=$out scripts/dev-run.sh "$s"
      rc=$?
      snapshot "after $s"
      moved=$(set_aside "$s")
      [ -z "$moved" ] && break
      echo "$(date -u '+%F %T') $s: contended areas set aside for re-run: $moved" >> "$hostlog"
      if [ "$attempt" = "$MAX_RERUNS" ]; then
        say "$s still contended after $MAX_RERUNS re-runs ($moved); queue stopped, needs a decision"
        exit 1
      fi
      say "$s areas overlapped contention, re-running: $moved"
    done
    say "$s finished (exit $rc, $start-$(date -u +%T) UTC), results in $PWD/$out"
    cp -f "$QUEUE_LOG" "$out/" 2>/dev/null
    sync_results "$out"
  done
  kill $sampler $guard 2>/dev/null
  trap - EXIT
}

# report.html (self-contained, `rbench report --html`) at the end of each
# phase, also of a stopped one, so a phase's results can be read offline.
html_report() {
  if .venv/bin/rbench report "$1" --html >/dev/null; then say "report: $PWD/$1/report.html"
  else say "report.html for $1 not written (see the message above)"; fi
}

for phase in $PHASES; do
  case $phase in
    # Each phase in a subshell, so its settings reach dev-run.sh, rbench and
    # docker compose (env.json records them) and end with the phase.
    main) dir=$OUT; ( run_phase "$dir" "${SYSTEMS[@]}" ) ;;
    milvus-v10) [[ " ${SYSTEMS[*]} " == *" milvus "* ]] || continue  # only where Milvus runs (ONLY= per VM)
                dir=$OUT-milvus-v10; ( export MILVUS_TARGET_VEC_INDEX_VERSION=10 MILVUS_TARGET_SCALAR_INDEX_VERSION=4; run_phase "$dir" milvus ) ;;
    cold) dir=$OUT-cold; ( export RBENCH_COLD=only AREAS=vector; run_phase "$dir" "${SYSTEMS[@]}" ) ;;
    # Only systems with a shipped-defaults override; for the rest the tuned run
    # already is the defaults run (nothing performance-related changed).
    defaults) dir=$OUT-defaults; ( export RBENCH_PROFILE=defaults AREAS="${DEFAULTS_AREAS:-vector filtering text}"
                with=(); for s in "${SYSTEMS[@]}"; do [ -f "systems/$s/compose.defaults.yml" ] && with+=("$s"); done
                run_phase "$dir" "${with[@]}" ) ;;
    *) echo "unknown phase $phase" >&2; exit 2 ;;
  esac
  rc=$?
  [ -f "$dir/summary.json" ] && html_report "$dir" && sync_results "$dir"
  [ $rc = 0 ] || { say "phase $phase stopped"; exit 1; }
  say "phase $phase done"
done
say "queue done: report.html in each phase directory; scripts/rank-places.py $OUT"
