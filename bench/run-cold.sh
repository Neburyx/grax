#!/usr/bin/env bash
# Cold-cache read legs: drop the OS page cache (and restart the engine) so nothing is resident, then
# measure a small number of operations. Warm numbers show engine efficiency; cold numbers show what
# each engine's on-disk layout costs in real I/O, which is where a graph store's design shows up.
#
# Deliberately few operations: after a few hundred probes the working set is partly resident again,
# so a long cold run silently becomes a warm run.
set -euo pipefail
# Repo root, computed from this script's own location (see run-all.sh for why).
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS=${RESULTS:-$ROOT/bench/results}
NODES=${NODES:-10000000}
OPS=${OPS:-200}
DB=${DB:-$ROOT/data/grax.db}
TAG=${TAG:-full}
WL=${WL:-point_lookup,one_hop,two_hop}

drop_caches() { sync; echo 3 > /proc/sys/vm/drop_caches; }

case "${1:-}" in
grax-embedded)
  drop_caches
  MEM=${MEM:-12G} CPUS=${CPUS:-16} $ROOT/bench/run-in-cgroup.sh \
    $ROOT/target/release/grax-read \
    --db "$DB" --nodes "$NODES" --ops "$OPS" --threads 1 \
    --ceiling-mib "${CEIL:-11264}" --cache-mib "${CACHE:-4096}" \
    --dialect literal --workloads "$WL" \
    --out "$RESULTS/${TAG}_cold_grax_embedded.json" > /dev/null
  ;;
neo4j-bolt)
  docker restart graxbench-neo4j > /dev/null
  drop_caches
  for i in $(seq 1 180); do
    docker exec graxbench-neo4j cypher-shell -u neo4j -p graxbench123 "RETURN 1" >/dev/null 2>&1 \
      && break
    sleep 1
  done
  python3 $ROOT/bench/py/run_bolt.py --ops "$OPS" --threads 1 \
    --nodes "$NODES" --dialect neo4j_param --workloads "$WL" \
    --out "$RESULTS/${TAG}_cold_neo4j_bolt.json" > /dev/null
  ;;
*) echo "usage: $0 {grax-embedded|neo4j-bolt}" >&2; exit 2 ;;
esac
