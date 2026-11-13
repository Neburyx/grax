#!/usr/bin/env bash
# Run a command under the SAME outer resource envelope the Neo4j container gets.
#
# Equal fairness needs more than matching each engine's own cache knob: Grax deliberately keeps a
# modest store cache and leans on the OS page cache, so without a cgroup it would effectively enjoy
# ALL of the host's free RAM as cache while Neo4j sits capped inside its container. A cgroup
# memory.max bounds Grax's RSS *and* the page cache attributable to it, which is the same thing
# Docker's --memory does to Neo4j. Swap is pinned off on both sides.
set -euo pipefail
MEM=${MEM:-12G}
CPUS=${CPUS:-16}

if [[ ! "$CPUS" =~ ^[0-9]+$ ]] || (( CPUS < 1 || CPUS > 1024 )); then
  echo "invalid Grax CPU envelope: CPUS must be an integer from 1 through 1024" >&2
  exit 2
fi
if [[ -z "$MEM" ]] || (( $# == 0 )); then
  echo "usage: MEM=<size> CPUS=<count> $0 <command> [args...]" >&2
  exit 2
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNIT="graxbench-$$-${RANDOM}-${RANDOM}"
VERIFY=(python3 "$ROOT/py/resource_envelope.py" --unit "$UNIT.scope" \
  --expected-memory "$MEM" --expected-cpus "$CPUS")
if [[ -n "${GRAXBENCH_RESOURCE_FACTS_OUT:-}" ]]; then
  VERIFY+=(--out "$GRAXBENCH_RESOURCE_FACTS_OUT")
fi
VERIFY+=(-- "$@")

exec systemd-run --scope --quiet --unit="$UNIT" \
  -p MemoryMax="$MEM" -p MemorySwapMax=0 -p MemoryAccounting=yes \
  -p CPUQuota="$((CPUS * 100))%" -p CPUAccounting=yes \
  -- "${VERIFY[@]}"
