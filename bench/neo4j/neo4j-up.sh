#!/usr/bin/env bash
# Start the Neo4j container under the SAME memory budget the Grax runs get (default 12 GiB), so the
# read comparison reflects engine design rather than one side being handed more RAM.
#
# `--memory` is a cgroup v2 limit on the whole container, which bounds Neo4j's page cache AND the
# kernel page cache attributable to it -- the equivalent constraint the Grax runs get from their own
# cgroup wrapper (bench/run-in-cgroup.sh). Neo4j's own two knobs are set inside that envelope:
# 8 GiB page cache + 3 GiB heap, leaving ~1 GiB for the JVM's non-heap footprint.
set -euo pipefail
# Repo root, computed from this script's own location (see ../run-all.sh for why).
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

NAME=${NAME:-graxbench-neo4j}
MEM=${MEM:-12g}
CPUS=${CPUS:-16}
PAGECACHE=${PAGECACHE:-8g}
HEAP=${HEAP:-3g}
DATA=${DATA:-$ROOT/data/neo4j}

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" \
  --memory="$MEM" --memory-swap="$MEM" --cpus="$CPUS" \
  -p 7474:7474 -p 7687:7687 \
  -v "$DATA/data":/data \
  -v "$DATA/logs":/logs \
  -v "$DATA/import":/import \
  -e NEO4J_AUTH=neo4j/graxbench123 \
  -e NEO4J_server_memory_pagecache_size="$PAGECACHE" \
  -e NEO4J_server_memory_heap_initial__size="$HEAP" \
  -e NEO4J_server_memory_heap_max__size="$HEAP" \
  -e NEO4J_db_transaction_timeout=0 \
  -e NEO4J_dbms_security_auth__minimum__password__length=8 \
  neo4j:5.26-community >/dev/null

echo "waiting for bolt..."
for i in $(seq 1 180); do
  if docker exec "$NAME" cypher-shell -u neo4j -p graxbench123 "RETURN 1" >/dev/null 2>&1; then
    echo "neo4j up after ${i}s"; exit 0
  fi
  sleep 1
done
echo "neo4j failed to come up"; docker logs --tail 50 "$NAME"; exit 1
