#!/bin/sh
# Start (or restart) the Flask demo app against an already-running cluster.
set -eu
ROOT="${ROOT:-/tmp/cluster-demo}"
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PYTHON="${PYTHON:-python3}"
if [ -f "$ROOT/web.pid" ]; then
  kill "$(cat "$ROOT/web.pid")" >/dev/null 2>&1 || true
fi
# Also stop any orphaned `flask run` left by an earlier harness run.
for pid in $(pgrep -f 'flask --app app.web:app' 2>/dev/null || true); do
  [ "$pid" = "$$" ] || kill "$pid" >/dev/null 2>&1 || true
done
sleep 0.5
cd "$APP_DIR"
# Keep the default out of ${VAR:-...}: the key names contain braces, and the
# first `}` would terminate the parameter expansion and corrupt the value.
if [ -z "${SAMPLE_KEYS:-}" ]; then
  SAMPLE_KEYS="{account}:1000,{account}:1001"
fi
REDIS_NODES="${REDIS_NODES:-node1=127.0.0.1:7001,node2=127.0.0.1:7002,node3=127.0.0.1:7003}" \
SOURCE_NODE="${SOURCE_NODE:-node1}" TARGET_NODE="${TARGET_NODE:-node2}" \
SAMPLE_KEYS="$SAMPLE_KEYS" \
READ_TIMEOUT_MS="${READ_TIMEOUT_MS:-1500}" CONNECT_TIMEOUT_MS="${CONNECT_TIMEOUT_MS:-1500}" \
DRILL_REDIS_HOST="${DRILL_REDIS_HOST:-127.0.0.1}" \
DRILL_REDIS_PORT="${DRILL_REDIS_PORT:-6390}" \
DRILL_STEP_DELAY_MS="${DRILL_STEP_DELAY_MS:-60}" \
PYTHONPATH="$APP_DIR" \
nohup "$PYTHON" -m flask --app app.web:app run --host 127.0.0.1 --port 8080 \
  >>"$ROOT/web.log" 2>&1 &
echo $! > "$ROOT/web.pid"
for _ in $(seq 1 40); do
  if "$PYTHON" -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=1)" >/dev/null 2>&1; then
    echo "web app restarted (pid $(cat "$ROOT/web.pid"))"
    exit 0
  fi
  sleep 0.5
done
echo "web app did not start; see $ROOT/web.log" >&2
exit 1
