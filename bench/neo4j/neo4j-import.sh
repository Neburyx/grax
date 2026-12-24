#!/usr/bin/env bash
# The output names no storage engine and is not for comparisons or published figures.
# Offline bulk load: `neo4j-admin database import full` over the shared CSVs, then start the server
# and build the :Person(key) index. Both phases are timed separately and reported as JSON, mirroring
# the Grax loader's own node/edge/index split.
#
# The importer requires the server to be STOPPED, so this runs it in a throwaway container that
# shares the same data volume, then brings the serving container up afterwards.
set -euo pipefail
# Repo root, computed from this script's own location (see ../run-all.sh for why).
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

NAME=${NAME:-graxbench-neo4j}
MEM=${MEM:-12g}
DATA=${DATA:-$ROOT/data/neo4j}
OUT=${OUT:-$ROOT/bench/results/neo4j_load.json}

docker rm -f "$NAME" >/dev/null 2>&1 || true

echo "== import ==" >&2
IMPORT_START=$(date +%s.%N)
docker run --rm --name graxbench-neo4j-import \
  --memory="$MEM" --memory-swap="$MEM" --cpus="${CPUS:-16}" \
  -v "$DATA/data":/data \
  -v "$DATA/logs":/logs \
  -v "$DATA/import":/import \
  -e NEO4J_AUTH=neo4j/graxbench123 \
  neo4j:5.26-community \
  neo4j-admin database import full \
    --overwrite-destination \
    --id-type=integer \
    --nodes=/import/nodes.csv \
    --relationships=/import/edges.csv \
    --verbose \
    neo4j >&2
IMPORT_END=$(date +%s.%N)

echo "== start server ==" >&2
START_START=$(date +%s.%N)
NAME="$NAME" MEM="$MEM" DATA="$DATA" bash "$(dirname "$0")/neo4j-up.sh" >&2
START_END=$(date +%s.%N)

echo "== index build ==" >&2
INDEX_START=$(date +%s.%N)
docker exec "$NAME" cypher-shell -u neo4j -p graxbench123 \
  "CREATE INDEX person_key IF NOT EXISTS FOR (p:Person) ON (p.key)" >&2
# Wait for the index to actually be ONLINE -- CREATE INDEX returns immediately, exactly like Grax's
# asynchronous DDL job, so timing only the DDL statement would flatter Neo4j.
docker exec "$NAME" cypher-shell -u neo4j -p graxbench123 \
  "CALL db.awaitIndexes(3600)" >&2
INDEX_END=$(date +%s.%N)

STORE_BYTES=$(du -sb "$DATA/data/databases/neo4j" 2>/dev/null | cut -f1)
TX_BYTES=$(du -sb "$DATA/data/transactions/neo4j" 2>/dev/null | cut -f1)

python3 - "$IMPORT_START" "$IMPORT_END" "$START_START" "$START_END" "$INDEX_START" "$INDEX_END" \
  "$STORE_BYTES" "$TX_BYTES" "$OUT" <<'PY'
import json, sys
i0,i1,s0,s1,x0,x1,store,tx,out = sys.argv[1:10]
f=lambda a,b: round(float(b)-float(a), 3)
rep = {
  "engine": "neo4j",
  "phase": "load",
  "mode": "bulk-admin-import",
  "import_secs": f(i0,i1),
  "server_start_secs": f(s0,s1),
  "index_secs": f(x0,x1),
  "total_secs": round(f(i0,i1)+f(s0,s1)+f(x0,x1), 3),
  "store_bytes": int(store),
  "tx_log_bytes": int(tx),
}
print(json.dumps(rep, indent=2))
open(out,'w').write(json.dumps(rep, indent=2))
PY
