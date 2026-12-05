#!/usr/bin/env bash
# Pause the benchmark's containers when the host runs short of memory, so a
# run never pushes other work on the machine into the OOM killer. Resumes at
# RESUME_GB. Every pause is logged: repetitions that overlap one are re-run.
PAUSE_GB=${PAUSE_GB:-2.5}; RESUME_GB=${RESUME_GB:-6}
paused=""
while true; do
  avail=$(awk '/MemAvailable/ {printf "%.1f", $2/1048576}' /proc/meminfo)
  if [ -z "$paused" ] && awk -v a="$avail" -v p="$PAUSE_GB" 'BEGIN{exit !(a<p)}'; then
    paused=$(docker ps --filter "label=com.docker.compose.project" --format '{{.Names}}' | grep '^rbench-' | tr '\n' ' ')
    [ -n "$paused" ] && docker pause $paused >/dev/null && echo "$(date -u +%FT%T) PAUSE avail=${avail}G $paused"
  elif [ -n "$paused" ] && awk -v a="$avail" -v r="$RESUME_GB" 'BEGIN{exit !(a>=r)}'; then
    docker unpause $paused >/dev/null 2>&1; echo "$(date -u +%FT%T) RESUME avail=${avail}G"; paused=""
  fi
  sleep 1
done
