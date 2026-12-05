#!/bin/bash
# Memgraph sizes --memory-limit from the host's physical memory, not the
# container's cgroup limit. Apply the vendor's own rule (90% of memory when
# there is no swap) to the container limit instead, so the same compose file
# is right for the 32 GB budget and for small smoke runs.
# MEMGRAPH_MEMORY_LIMIT_MIB overrides it.
set -euo pipefail
limit=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max)
if [ "$limit" = "max" ]; then
  limit=$((32 * 1024 * 1024 * 1024))
fi
mib=${MEMGRAPH_MEMORY_LIMIT_MIB:-$((limit / 1048576 * 9 / 10))}
echo "rbench: container limit $((limit / 1048576)) MiB -> --memory-limit=${mib}"
exec /usr/lib/memgraph/memgraph --memory-limit="$mib" "$@"
