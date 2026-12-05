# Sourced by dev-run.sh and queue.sh: status lines to the log and, when set,
# to whoever runs it. NOTIFY_WEBHOOK:
# a URL that gets {"text": "<line>"} as JSON by POST (a chat webhook; any VM).
say() {
  local line
  line="$(date -u '+%F %T') $*"
  echo "$line"
  [ -n "${QUEUE_LOG:-}" ] && echo "$line" >> "$QUEUE_LOG"
  if [ -n "${NOTIFY_WEBHOOK:-}" ]; then
    curl -fsS -m 10 -H 'Content-Type: application/json' \
      -d "$(python3 -c 'import json, sys; print(json.dumps({"text": "rbench " + sys.argv[1] + ": " + sys.argv[2]}))' "$(hostname)" "$*")" \
      "$NOTIFY_WEBHOOK" >/dev/null 2>&1 || echo "$(date -u '+%F %T') webhook failed" >&2
  fi
  return 0
}

# Copy a results directory to RESULTS_BUCKET (gs://bucket/prefix), if set, so a
# lost VM never loses a finished system. Never fatal: a failed copy is said.
sync_results() {
  [ -n "${RESULTS_BUCKET:-}" ] || return 0
  local dir=$1
  if ! gcloud storage rsync -r "$dir" "${RESULTS_BUCKET%/}/$(basename "$dir")" >/dev/null 2>&1; then
    say "results sync of $dir to $RESULTS_BUCKET failed; the run goes on, copy by hand"
  fi
}
