#!/usr/bin/env bash
# Run a light command (unit tests, a compile check, a build step) in a capped
# user scope: 2 cores, 4 GB, low priority. Refuses to start while a busy flag
# exists (rbench/harness/hostguard.py).
#   scripts/capped.sh .venv/bin/python -m pytest -q tests/test_core.py
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
"$PY" -m rbench.harness.hostguard
exec systemd-run --user --scope --quiet -p CPUQuota=200% -p MemoryMax=4G -p MemorySwapMax=0 nice -n 19 "$@"
