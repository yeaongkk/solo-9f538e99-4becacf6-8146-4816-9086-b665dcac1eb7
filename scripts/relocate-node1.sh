#!/bin/sh
# Repeatable "slot master changed address" scenario for docker compose.
#
# redis-1 keeps its cluster node id (nodes.conf lives on the shared redis1
# volume) but the container is replaced by redis-1b, so its address changes
# from redis-1:6379 to redis-1b:6379 while slot ownership and node id stay the
# same. The web app's cached address keeps pointing at the dead redis-1 until a
# read triggers re-discovery via the still reachable redis-2 / redis-3.
#
# Run:  scripts/relocate-node1.sh        (after `docker compose up -d`)
# Undo: scripts/restore-node1.sh
set -eu

cd "$(dirname "$0")/.."

# 1. Persist in-memory keys before stopping (the cluster runs with save "").
docker compose exec -T redis-1 redis-cli SAVE >/dev/null

# 2. Stop the old address. redis-1:6379 now refuses connections.
docker compose stop redis-1

# 3. Start the relocation twin with the same volume (same node id, new address).
docker compose --profile relocate up -d redis-1b

# 4. Wait until the relocated node answers and a healthy peer reports its new
#    address with the same node id in CLUSTER NODES.
for _ in $(seq 1 30); do
  if docker compose exec -T redis-1b redis-cli ping 2>/dev/null | grep -q PONG; then
    break
  fi
  sleep 1
done

node_id=$(docker compose exec -T redis-1b redis-cli CLUSTER MYID | tr -d '\r')
for _ in $(seq 1 30); do
  if docker compose exec -T redis-2 redis-cli CLUSTER NODES \
      | grep "^$node_id " | grep -q "redis-1b:6379"; then
    echo "relocated: node $node_id now reachable at redis-1b:6379 (was redis-1:6379)"
    echo "slot ownership and node id are unchanged; redis-1:6379 still refuses connections"
    exit 0
  fi
  sleep 1
done

echo "relocated node did not converge; inspect 'docker compose logs redis-1b'" >&2
exit 1
