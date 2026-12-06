#!/bin/sh
# Local (no-Docker) equivalent of scripts/relocate-node1.sh.
#
# Stops the 7001 cluster node and restarts its data directory on port 7004.
# The node id stored in nodes.conf is unchanged, so this is exactly the
# "same node id, new address; slot ownership unchanged" failure the reader must
# survive. Requires the env from tests/local_up.sh.
set -eu

ROOT="${ROOT:-/tmp/cluster-demo}"
REDIS_SERVER="${REDIS_SERVER:?set REDIS_SERVER to a redis-server binary}"
REDIS_CLI="${REDIS_CLI:?set REDIS_CLI to a redis-cli binary}"
export LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}"

node_dir="$ROOT/node-7001"
[ -d "$node_dir" ] || { echo "no node data at $node_dir; run tests/local_up.sh first" >&2; exit 1; }

# Persist keys (the local cluster also runs with save disabled).
"$REDIS_CLI" -p 7001 SAVE >/dev/null 2>&1 || true
"$REDIS_CLI" -p 7001 shutdown nosave >/dev/null 2>&1 || true
sleep 0.5
if "$REDIS_CLI" -p 7001 ping >/dev/null 2>&1; then
  echo "old address 127.0.0.1:7001 is still answering" >&2
  exit 1
fi

"$REDIS_SERVER" \
  --port 7004 \
  --cluster-enabled yes \
  --cluster-config-file nodes.conf \
  --cluster-node-timeout 5000 \
  --protected-mode no \
  --appendonly no \
  --save '' \
  --bind 127.0.0.1 \
  --pidfile "$node_dir/redis-7004.pid" \
  --dir "$node_dir" \
  --daemonize yes \
  --logfile "$node_dir/redis-7004.log"

for _ in $(seq 1 30); do
  "$REDIS_CLI" -p 7004 ping >/dev/null 2>&1 && break
  sleep 0.3
done
node_id=$("$REDIS_CLI" -p 7004 cluster myid)
for _ in $(seq 1 30); do
  if "$REDIS_CLI" -p 7002 cluster nodes | grep "^$node_id " | grep -q "127.0.0.1:7004"; then
    echo "relocated: node $node_id now at 127.0.0.1:7004 (was 127.0.0.1:7001)"
    echo "reseed sample keys if needed: $REDIS_CLI -p 7004 SET '{account}:1000' ..."
    exit 0
  fi
  sleep 0.3
done
echo "relocated node did not converge; see $node_dir/redis-7004.log" >&2
exit 1
