#!/usr/bin/env bash
# The write sweep. Each engine is measured with the other stopped, same as the read sweep.
set -euo pipefail
# Repo root, computed from this script's own location (see run-all.sh for why).
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS=${RESULTS:-$ROOT/bench/results}
NODES=${NODES:-10000000}
OPS=${OPS:-2000}
BATCH=${BATCH:-1000}
DB=${DB:-$ROOT/data/grax.db}

case "${1:-}" in
grax-embedded)
  MEM=${MEM:-12G} CPUS=${CPUS:-16} $ROOT/bench/run-in-cgroup.sh \
    $ROOT/target/release/grax-write \
    --db "$DB" --nodes "$NODES" --ops "$OPS" --batch "$BATCH" \
    --ceiling-mib "${CEIL:-11264}" --cache-mib "${CACHE:-4096}" \
    --legs autocommit,batch_txn,update --out "$RESULTS/grax_write.json" > /dev/null
  ;;
grax-http)
  python3 $ROOT/bench/py/run_writes.py --engine http --ops "$OPS" \
    --batch "$BATCH" --nodes "$NODES" --legs autocommit,batch_txn,unwind,update \
    --out "$RESULTS/grax_write_http.json" > /dev/null
  ;;
neo4j-bolt)
  python3 $ROOT/bench/py/run_writes.py --engine bolt --ops "$OPS" \
    --batch "$BATCH" --nodes "$NODES" --legs autocommit,batch_txn,unwind,update \
    --out "$RESULTS/neo4j_write.json" > /dev/null
  ;;
*) echo "usage: $0 {grax-embedded|grax-http|neo4j-bolt}" >&2; exit 2 ;;
esac
