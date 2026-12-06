#!/bin/sh
# Undo tests/relocate_local.sh: move the node back from 7004 to its original
# 7001 address. The node id on disk is unchanged.
set -eu

ROOT="${ROOT:-/tmp/cluster-demo}"
REDIS_SERVER="${REDIS_SERVER:?set REDIS_SERVER to a redis-server binary}"
REDIS_CLI="${REDIS_CLI:?set REDIS_CLI to a redis-cli binary}"
node_dir="$ROOT/node-7001"

"$REDIS_CLI" -p 7004 save >/dev/null 2>&1 || true
"$REDIS_CLI" -p 7004 shutdown nosave >/dev/null 2>&1 || true
sleep 0.5

"$REDIS_SERVER" \
  --port 7001 \
  --cluster-enabled yes \
  --cluster-config-file nodes.conf \
  --cluster-node-timeout 5000 \
  --protected-mode no \
  --appendonly no \
  --save '' \
  --bind 127.0.0.1 \
  --pidfile "$node_dir/redis.pid" \
  --dir "$node_dir" \
  --daemonize yes \
  --logfile "$node_dir/redis.log"

for _ in $(seq 1 30); do
  "$REDIS_CLI" -p 7001 ping >/dev/null 2>&1 && break
  sleep 0.3
done
node_id=$("$REDIS_CLI" -p 7001 cluster myid)
for _ in $(seq 1 30); do
  if "$REDIS_CLI" -p 7002 cluster nodes | grep "^$node_id " | grep -q "127.0.0.1:7001"; then
    echo "restored: node $node_id back at 127.0.0.1:7001"
    exit 0
  fi
  sleep 0.3
done
echo "node did not re-converge on 7001; see $node_dir/redis.log" >&2
exit 1
