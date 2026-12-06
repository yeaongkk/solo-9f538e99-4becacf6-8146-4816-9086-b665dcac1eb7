#!/bin/sh
# Undo scripts/relocate-node1.sh: move node1's cluster data back onto the
# original redis-1 service address. The node id in nodes.conf is unchanged, so
# the cluster simply sees the same node return to its old address.
set -eu

cd "$(dirname "$0")/.."

docker compose stop redis-1b
docker compose start redis-1

node_id=$(docker compose exec -T redis-1 redis-cli CLUSTER MYID | tr -d '\r')
for _ in $(seq 1 30); do
  if docker compose exec -T redis-2 redis-cli CLUSTER NODES \
      | grep "^$node_id " | grep -q "redis-1:6379"; then
    echo "restored: node $node_id is back at redis-1:6379"
    exit 0
  fi
  sleep 1
done

echo "node did not re-converge on redis-1; inspect 'docker compose logs redis-1'" >&2
exit 1
