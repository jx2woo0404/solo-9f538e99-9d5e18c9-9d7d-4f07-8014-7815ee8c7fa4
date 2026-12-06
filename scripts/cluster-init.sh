#!/bin/sh
# Create a 3-master Redis Cluster inside the compose network, then wait until
# every node agrees on the full slot map before the web container starts.
set -eu

HOSTS="redis-1:6379 redis-2:6379 redis-3:6379"

echo "waiting for all nodes to answer PING"
for host in $HOSTS; do
  until redis-cli -h "${host%:*}" -p "${host#*:}" ping >/dev/null 2>&1; do
    sleep 1
  done
done

if redis-cli -h redis-1 -p 6379 cluster info | grep -q "cluster_state:ok"; then
  echo "cluster already formed, skipping create"
else
  echo "creating 3-master cluster"
  redis-cli --cluster create redis-1:6379 redis-2:6379 redis-3:6379 \
    --cluster-replicas 0 --cluster-yes
fi

echo "waiting for cluster_state:ok on every node"
for host in $HOSTS; do
  for _ in $(seq 1 60); do
    if redis-cli -h "${host%:*}" -p "${host#*:}" cluster info | grep -q "cluster_state:ok"; then
      break
    fi
    sleep 1
  done
done

echo "waiting for every node to see all 16384 slots as assigned"
for host in $HOSTS; do
  for _ in $(seq 1 60); do
    assigned=$(redis-cli -h "${host%:*}" -p "${host#*:}" cluster info \
      | sed -n 's/^cluster_slots_assigned:\([0-9]*\).*/\1/p')
    if [ "${assigned:-0}" -eq 16384 ]; then
      break
    fi
    sleep 1
  done
  if [ "${assigned:-0}" -ne 16384 ]; then
    echo "node $host did not converge (assigned=${assigned:-0})" >&2
    exit 1
  fi
done

echo "seeding sample keys on node1"
redis-cli -h redis-1 -p 6379 set "{account}:1000" "seed:{account}:1000:on:node1" >/dev/null
redis-cli -h redis-1 -p 6379 set "{account}:1001" "seed:{account}:1001:on:node1" >/dev/null

echo "cluster ready"
redis-cli -h redis-1 -p 6379 cluster info | grep -E "cluster_state|cluster_slots_assigned|cluster_known_nodes"
