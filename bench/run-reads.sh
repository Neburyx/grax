#!/usr/bin/env bash
# The read-benchmark sweep for one engine/transport, across concurrency levels.
#
# Engines are measured ONE AT A TIME with the other stopped: running both simultaneously would have
# them contend for 24 GiB of a 30 GiB host plus all 16 cores, and neither number would mean anything.
set -euo pipefail
# Repo root, computed from this script's own location (see run-all.sh for why).
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS=${RESULTS:-$ROOT/bench/results}
NODES=${NODES:-10000000}
OPS=${OPS:-2000}
MEM=${MEM:-12G}
CPUS=${CPUS:-16}
CEIL=${CEIL:-11264}
CACHE=${CACHE:-4096}
DB=${DB:-$ROOT/data/grax.db}
THREADS=${THREADS:-"1 4 16"}
TAG=${TAG:-full}
WL=${WL:-point_lookup,one_hop,two_hop,var_len_1_3,degree,country_count,range_scan}

case "${1:-}" in
grax-embedded)
  for t in $THREADS; do
    MEM=$MEM CPUS=$CPUS $ROOT/bench/run-in-cgroup.sh \
      $ROOT/target/release/grax-read \
      --db "$DB" --nodes "$NODES" --ops "$OPS" --threads "$t" \
      --ceiling-mib "$CEIL" --cache-mib "$CACHE" --dialect literal --workloads "$WL" \
      --out "$RESULTS/${TAG}_grax_embedded_t${t}.json" > /dev/null
  done
  # Parameterized-seek behavior is identified by `cap.a3.index_seek.parameterized`; this companion
  # run uses the frozen lower operation count.
  MEM=$MEM CPUS=$CPUS $ROOT/bench/run-in-cgroup.sh \
    $ROOT/target/release/grax-read \
    --db "$DB" --nodes "$NODES" --ops 20 --threads 1 \
    --ceiling-mib "$CEIL" --cache-mib "$CACHE" --dialect param --workloads point_lookup,one_hop \
    --out "$RESULTS/${TAG}_grax_embedded_param.json" > /dev/null
  ;;
grax-http)
  for t in $THREADS; do
    python3 $ROOT/bench/py/run_http.py --ops "$OPS" --threads "$t" \
      --nodes "$NODES" --dialect grax_literal --workloads "$WL" \
      --out "$RESULTS/${TAG}_grax_http_t${t}.json" > /dev/null
  done
  ;;
neo4j-bolt)
  for t in $THREADS; do
    python3 $ROOT/bench/py/run_bolt.py --ops "$OPS" --threads "$t" \
      --nodes "$NODES" --dialect neo4j_param --workloads "$WL" \
      --out "$RESULTS/${TAG}_neo4j_bolt_t${t}.json" > /dev/null
  done
  # Literal-form comparison for `cap.a3.index_seek.inline_literal_equality`.
  python3 $ROOT/bench/py/run_bolt.py --ops "$OPS" --threads 1 \
    --nodes "$NODES" --dialect neo4j_literal --workloads "$WL" \
    --out "$RESULTS/${TAG}_neo4j_bolt_literal.json" > /dev/null
  ;;
*)
  echo "usage: $0 {grax-embedded|grax-http|neo4j-bolt}" >&2; exit 2 ;;
esac
