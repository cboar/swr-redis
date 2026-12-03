#!/usr/bin/env bash
# Starts a three-primary Redis Cluster in one container on ports PORT to PORT+2.
# Usage: start-redis-cluster.sh <container-name> <port>
set -euo pipefail

NAME="$1"
PORT="$2"
PORTS="${PORT} $((PORT + 1)) $((PORT + 2))"

# Nodes announce 127.0.0.1, so host and container ports must match. Redis 8.12+ refuses a
# non-TLS cluster bus unless protected mode is off, which is safe as bus ports stay unpublished.
docker run -d --rm --init --name "${NAME}" -p "${PORT}-$((PORT + 2)):${PORT}-$((PORT + 2))" redis:alpine sh -c "
  for p in ${PORTS}; do
    redis-server --port \$p --cluster-enabled yes --cluster-config-file /tmp/nodes-\$p.conf \
      --cluster-bus-port-protected-mode no --save '' --appendonly no --daemonize yes
  done
  for p in ${PORTS}; do
    until redis-cli -p \$p ping > /dev/null 2>&1; do sleep 0.1; done
  done
  redis-cli --cluster create $(printf '127.0.0.1:%s ' ${PORTS}) --cluster-yes > /dev/null
  tail -f /dev/null
" > /dev/null

for _ in {1..50}; do
  if docker exec "${NAME}" redis-cli -p "${PORT}" cluster info 2> /dev/null | grep -q cluster_state:ok; then
    exit 0
  fi
  sleep 0.2
done
echo "Redis Cluster did not become ready" >&2
docker logs "${NAME}" >&2
exit 1
