#!/bin/bash
# Size heap and page cache with Neo4j's own sizing tool
# (`neo4j-admin server memory-recommendation`) for the container's memory
# limit, so the same compose file is right for the 32 GB budget and for
# small smoke runs. NEO4J_HEAP / NEO4J_PAGECACHE override the recommendation.
set -euo pipefail
limit=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max)
if [ "$limit" = "max" ]; then
  limit=$((32 * 1024 * 1024 * 1024))
fi
rec=$(neo4j-admin server memory-recommendation --memory="$((limit / 1048576))m" 2>/dev/null)
pick() { echo "$rec" | sed -n "s/^$1=//p" | tail -1; }
heap=${NEO4J_HEAP:-$(pick server.memory.heap.max_size)}
export NEO4J_server_memory_heap_initial__size="$heap"
export NEO4J_server_memory_heap_max__size="$heap"
export NEO4J_server_memory_pagecache_size="${NEO4J_PAGECACHE:-$(pick server.memory.pagecache.size)}"
export NEO4J_server_jvm_additional="-XX:+ExitOnOutOfMemoryError"
echo "rbench: container limit $((limit / 1048576)) MiB -> heap $heap, page cache $NEO4J_server_memory_pagecache_size"
exec /startup/docker-entrypoint.sh neo4j
