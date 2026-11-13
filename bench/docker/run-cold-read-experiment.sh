#!/usr/bin/env bash
# A5-#3 (plan/write-read-perf-findings.md) sort-by-dst locality experiment: cold-read comparison
# between an as-written-order dataset and a sorted-by-dst-order dataset, same node/edge shape, same
# 8-core server envelope. Interleaved across repeats (the same run-order-drift lesson from the
# read-concurrency sweep applies here too), with the OS page cache genuinely dropped
# (--privileged, sync + /proc/sys/vm/drop_caches) before every single measurement so "cold" means
# cold, not just "a freshly restarted server process with a warm page cache underneath it".
#
# Probes BOTH directions per burst: outgoing (`-[:KNOWS]->`, OUT_ADJ, src-keyed) as the expected-null
# control, and incoming (`<-[:KNOWS]-`, IN_ADJ, dst-keyed) as the actual hypothesis under test --
# none of bench/py/graxbench_spec.py's existing workloads traverse incoming edges.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

SERVER_CPUSET=${SERVER_CPUSET:-0-7}
CLIENT_CPUSET=${CLIENT_CPUSET:-8-11}
SERVER_MEM=${SERVER_MEM:-5g}
CLIENT_MEM=${CLIENT_MEM:-1g}
IMAGE=${IMAGE:-graxbench-read-concurrency}
SERVER_NAME=${SERVER_NAME:-graxbench-cold-read-server}
NODES=${NODES:-1000000}
N_KEYS=${N_KEYS:-40}
REPEATS=${REPEATS:-8}
RESULTS_DIR=${RESULTS_DIR:-$ROOT/bench/results}
# name:volume pairs, space-separated.
DATASETS=${DATASETS:-"asw:graxbench-read-concurrency-data sbd:graxbench-sorted-dst-data"}

mkdir -p "$RESULTS_DIR"
docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true
trap 'docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true' EXIT

drop_caches() {
  docker run --rm --privileged --entrypoint sh "$IMAGE" -c "sync; echo 3 > /proc/sys/vm/drop_caches"
}

start_server() {
  local volume=$1
  docker run -d --name "$SERVER_NAME" \
    --cpuset-cpus="$SERVER_CPUSET" \
    --memory="$SERVER_MEM" --memory-swap="$SERVER_MEM" \
    -e READ_CONCURRENCY=8 -e MAX_INFLIGHT_READS=256 \
    -v "$volume:/data" \
    "$IMAGE" server > /dev/null

  local ready=0
  for _ in $(seq 1 60); do
    if ! docker exec "$SERVER_NAME" true > /dev/null 2>&1; then
      echo "server exited during startup" >&2
      docker logs "$SERVER_NAME" >&2 || true
      exit 1
    fi
    if docker exec "$SERVER_NAME" curl -sf -m 2 http://127.0.0.1:7999/health > /dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [[ "$ready" -ne 1 ]]; then
    echo "server failed to become healthy" >&2
    docker logs "$SERVER_NAME" >&2 || true
    exit 1
  fi
}

for r in $(seq 1 "$REPEATS"); do
  for pair in $DATASETS; do
    name="${pair%%:*}"; volume="${pair#*:}"
    echo "=== rep $r/$REPEATS dataset=$name (volume=$volume) ==="
    drop_caches
    start_server "$volume"
    docker run --rm \
      --network "container:$SERVER_NAME" \
      --cpuset-cpus="$CLIENT_CPUSET" \
      --memory="$CLIENT_MEM" --memory-swap="$CLIENT_MEM" \
      -v "$ROOT/bench/docker/cold_read_probe.py:/bench/cold_read_probe.py:ro" \
      -v "$RESULTS_DIR:/results" \
      --entrypoint python3 \
      "$IMAGE" /bench/cold_read_probe.py \
      --nodes "$NODES" --keys "$N_KEYS" --seed "$r" \
      --out "/results/coldread_${name}_r${r}.json"
    docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true
  done
done

echo "results in $RESULTS_DIR (coldread_{asw,sbd}_r*.json)"
