#!/bin/sh
# Local (no-Docker) harness for the demo: 3 cluster nodes on 7001-7003, an
# isolated standalone drill Redis on 6390 for the eviction-policy panel, and
# the Flask app on 8080. Mirrors docker-compose.yml so the same assertions
# can be exercised on a machine without Docker.
set -eu

REDIS_SERVER="${REDIS_SERVER:?set REDIS_SERVER to a redis-server binary}"
REDIS_CLI="${REDIS_CLI:?set REDIS_CLI to a redis-cli binary}"
PYTHON="${PYTHON:-python3}"
ROOT="${ROOT:-/tmp/cluster-demo}"
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PORTS="7001 7002 7003"
DRILL_PORT="${DRILL_PORT:-6390}"
DRILL_STEP_DELAY_MS="${DRILL_STEP_DELAY_MS:-60}"

mkdir -p "$ROOT"
# Stop anything left over from a previous run, by port and by data dir.
for port in $PORTS "$DRILL_PORT"; do
  "$REDIS_CLI" -p "$port" shutdown nosave >/dev/null 2>&1 || true
done
if [ -f "$ROOT/web.pid" ]; then
  kill "$(cat "$ROOT/web.pid")" >/dev/null 2>&1 || true
fi
pkill -f "node-700[123]" >/dev/null 2>&1 || true
pkill -f "drill-node-$DRILL_PORT" >/dev/null 2>&1 || true
sleep 0.8
for port in $PORTS "$DRILL_PORT"; do
  if "$REDIS_CLI" -p "$port" ping >/dev/null 2>&1; then
    echo "port $port still occupied" >&2
    exit 1
  fi
done

for port in $PORTS; do
  node_dir="$ROOT/node-$port"
  rm -rf "$node_dir"
  mkdir -p "$node_dir"
  "$REDIS_SERVER" \
    --port "$port" \
    --cluster-enabled yes \
    --cluster-config-file nodes.conf \
    --cluster-node-timeout 5000 \
    --cluster-bus-port-protected-mode no \
    --protected-mode no \
    --appendonly no \
    --save '' \
    --bind 127.0.0.1 \
    --pidfile "$node_dir/redis.pid" \
    --dir "$node_dir" \
    --daemonize yes \
    --logfile "$node_dir/redis.log"
done

for _ in $(seq 1 50); do
  ok=1
  for port in $PORTS; do
    "$REDIS_CLI" -p "$port" ping >/dev/null 2>&1 || ok=0
  done
  [ "$ok" -eq 1 ] && break
  sleep 0.2
done

"$REDIS_CLI" --cluster create \
  127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003 \
  --cluster-replicas 0 --cluster-yes >"$ROOT/create.log" 2>&1

for _ in $(seq 1 60); do
  assigned=$("$REDIS_CLI" -p 7001 cluster info | sed -n 's/^cluster_slots_assigned:\([0-9]*\).*/\1/p')
  state=$("$REDIS_CLI" -p 7001 cluster info | sed -n 's/^cluster_state:\([a-z]*\).*/\1/p')
  [ "${assigned:-0}" -eq 16384 ] && [ "${state:-fail}" = ok ] && break
  sleep 0.5
done
if [ "${assigned:-0}" -ne 16384 ] || [ "${state:-fail}" != ok ]; then
  echo "cluster did not converge" >&2
  exit 1
fi

# The cluster can accept CLUSTER SLOTS a moment before it accepts data
# commands on every node, so seed with retries and verify reads.
for key in "{account}:1000" "{account}:1001"; do
  value="seed:${key}:on:node1"
  for _ in $(seq 1 30); do
    "$REDIS_CLI" -p 7001 set "$key" "$value" >/dev/null 2>&1 || true
    got=$("$REDIS_CLI" -p 7001 get "$key" 2>/dev/null || true)
    [ "$got" = "$value" ] && break
    sleep 0.3
  done
  if [ "$got" != "$value" ]; then
    echo "failed to seed $key on node1 (got '$got')" >&2
    exit 1
  fi
done

# Standalone drill Redis for the eviction-policy panel. It is deliberately
# separate from the 7001-7003 migration cluster and carries no persistence.
drill_dir="$ROOT/drill-node-$DRILL_PORT"
rm -rf "$drill_dir"
mkdir -p "$drill_dir"
"$REDIS_SERVER" \
  --port "$DRILL_PORT" \
  --bind 127.0.0.1 \
  --protected-mode no \
  --save '' \
  --appendonly no \
  --dir "$drill_dir" \
  --pidfile "$drill_dir/redis.pid" \
  --daemonize yes \
  --logfile "$drill_dir/redis.log"
for _ in $(seq 1 50); do
  "$REDIS_CLI" -p "$DRILL_PORT" ping >/dev/null 2>&1 && break
  sleep 0.2
done
"$REDIS_CLI" -p "$DRILL_PORT" ping >/dev/null
echo "drill redis up on 127.0.0.1:$DRILL_PORT"

cd "$APP_DIR"
REDIS_NODES="node1=127.0.0.1:7001,node2=127.0.0.1:7002,node3=127.0.0.1:7003" \
SOURCE_NODE=node1 TARGET_NODE=node2 \
SAMPLE_KEYS="{account}:1000,{account}:1001" \
READ_TIMEOUT_MS=1500 CONNECT_TIMEOUT_MS=1500 \
DRILL_REDIS_HOST=127.0.0.1 DRILL_REDIS_PORT="$DRILL_PORT" \
DRILL_STEP_DELAY_MS="$DRILL_STEP_DELAY_MS" \
PYTHONPATH="$APP_DIR" \
nohup "$PYTHON" -m flask --app app.web:app run --host 127.0.0.1 --port 8080 \
  >"$ROOT/web.log" 2>&1 &
echo $! > "$ROOT/web.pid"

for _ in $(seq 1 40); do
  if "$PYTHON" -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=1)" >/dev/null 2>&1; then
    echo "demo up: http://127.0.0.1:8080  (logs in $ROOT)"
    exit 0
  fi
  sleep 0.5
done
echo "web app did not start; see $ROOT/web.log" >&2
exit 1
