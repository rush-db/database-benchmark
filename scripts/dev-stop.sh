#!/usr/bin/env bash
# Stop a dev run cleanly: end the driver and the harness, take the running
# system's containers down. Resume with the same OUT: scripts/dev-run.sh
# Usage: OUT=results/<run> scripts/dev-stop.sh
set -uo pipefail
cd "$(dirname "$0")/.."
OUT=${OUT:?set OUT to the run directory}
[ -f "$OUT/dev-run.pid" ] && kill "$(cat "$OUT/dev-run.pid")" 2>/dev/null
pkill -f "rbench run .* --out $OUT" 2>/dev/null
sleep 2
for p in $(docker ps --format '{{.Label "com.docker.compose.project"}}' | grep '^rbench-' | sort -u); do
  .venv/bin/rbench down "${p#rbench-}" && echo "stopped $p"
done
rm -f "$OUT/dev-run.pid"
echo "stopped; areas with all repetitions are kept in $OUT"
