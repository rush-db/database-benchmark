#!/usr/bin/env bash
# Start mongod with the WiredTiger cache sized from this container's memory
# limit. MongoDB's default is 50% of (RAM - 1 GB), but WiredTiger may not see
# a container's limit, so the manual says to set it explicitly in containers
# (https://www.mongodb.com/docs/manual/core/wiredtiger/#memory-use).
# RBENCH_WT_CACHE=default leaves the server's own default (the defaults series).
set -euo pipefail
args=(mongod --config /etc/rbench/mongod.conf)
if [[ "${RBENCH_WT_CACHE:-auto}" == "auto" ]]; then
  limit=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max)
  if [[ "$limit" != "max" ]]; then
    gb=$(awk -v b="$limit" 'BEGIN { v = (b / 1073741824 - 1) * 0.5; if (v < 0.25) v = 0.25; printf "%.2f", v }')
    args+=(--wiredTigerCacheSizeGB "$gb")
  fi
fi
exec docker-entrypoint.sh "${args[@]}"
