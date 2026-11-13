#!/usr/bin/env bash
# Interleaved multi-config HTTP read-concurrency sweep. Running one config's whole sweep, then the
# next config's whole sweep (as run-docker-bench.sh does for a single config) turned out to be
# confounded: a deliberately crippled max_read_concurrency=1 "control" run, executed LAST, came
# back as high as or higher than max_read_concurrency=8/14 runs executed earlier at every
# concurrency level -- proof of a monotonic run-order drift (most likely CPU frequency/turbo
# ramp-up on the dev laptop over wall-clock time) large enough to swamp the actual config signal.
#
# This script instead interleaves at the finest granularity: for each (concurrency level, repeat),
# it cycles through every config in CONFIGS before moving on, so any monotonic drift is spread
# roughly evenly across all configs rather than systematically favoring whichever ran last.
#
#   CONFIGS='baseline:8:256 tuned14:14:256 control1:1:256' bash bench/docker/run-interleaved-sweep.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

SERVER_CPUSET=${SERVER_CPUSET:-0-7}
CLIENT_CPUSET=${CLIENT_CPUSET:-8-11}
SERVER_MEM=${SERVER_MEM:-5g}
CLIENT_MEM=${CLIENT_MEM:-1g}
IMAGE=${IMAGE:-graxbench-read-concurrency}
VOLUME=${VOLUME:-graxbench-read-concurrency-data}
SERVER_NAME=${SERVER_NAME:-graxbench-read-concurrency-server}
CONCURRENCY_LEVELS=${CONCURRENCY_LEVELS:-"1 4 8 14 32"}
OPS=${OPS:-400}
REPEATS=${REPEATS:-5}
WORKLOADS=${WORKLOADS:-one_hop}
NODES=${GRAXBENCH_NODES:-1000000}
EPN=${GRAXBENCH_EPN:-4}
RESULTS_DIR=${RESULTS_DIR:-$ROOT/bench/results}
# name:read_concurrency:max_inflight_reads triples, space-separated.
CONFIGS=${CONFIGS:-"baseline:8:256 tuned14:14:256 control1:1:256"}

mkdir -p "$RESULTS_DIR"
docker volume create "$VOLUME" > /dev/null

DOCKER_BUILDKIT=1 docker build \
  -f "$ROOT/bench/docker/Dockerfile" -t "$IMAGE" "$ROOT"

docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true
trap 'docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true' EXIT

start_server() {
  local rc=$1 mir=$2
  docker run -d --name "$SERVER_NAME" \
    --cpuset-cpus="$SERVER_CPUSET" \
    --memory="$SERVER_MEM" --memory-swap="$SERVER_MEM" \
    -e READ_CONCURRENCY="$rc" \
    -e MAX_INFLIGHT_READS="$mir" \
    -e GRAXBENCH_NODES="$NODES" \
    -e GRAXBENCH_EPN="$EPN" \
    -v "$VOLUME:/data" \
    "$IMAGE" server > /dev/null

  local ready=0
  for _ in $(seq 1 120); do
    if ! docker exec "$SERVER_NAME" true > /dev/null 2>&1; then
      echo "server container exited during startup" >&2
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
    echo "grax-serve failed to become healthy" >&2
    docker logs "$SERVER_NAME" >&2 || true
    exit 1
  fi
}

for cfg in $CONFIGS; do
  name="${cfg%%:*}"; rest="${cfg#*:}"; rc="${rest%%:*}"; mir="${rest#*:}"
  {
    echo "tag=$name read_concurrency=$rc max_inflight_reads=$mir"
    echo "nodes=$NODES epn=$EPN ops=$OPS repeats=$REPEATS workloads=$WORKLOADS"
    echo "server_cpuset=$SERVER_CPUSET client_cpuset=$CLIENT_CPUSET interleaved=true"
  } > "$RESULTS_DIR/${name}_config.log"
done

for t in $CONCURRENCY_LEVELS; do
  for r in $(seq 1 "$REPEATS"); do
    for cfg in $CONFIGS; do
      name="${cfg%%:*}"; rest="${cfg#*:}"; rc="${rest%%:*}"; mir="${rest#*:}"
      echo "=== t=$t rep=$r/$REPEATS config=$name (read_concurrency=$rc max_inflight_reads=$mir) ==="
      start_server "$rc" "$mir"
      docker run --rm \
        --network "container:$SERVER_NAME" \
        --cpuset-cpus="$CLIENT_CPUSET" \
        --memory="$CLIENT_MEM" --memory-swap="$CLIENT_MEM" \
        -e THREADS="$t" \
        -e OPS="$OPS" \
        -e WORKLOADS="$WORKLOADS" \
        -e GRAXBENCH_NODES="$NODES" \
        -e OUT="/results/${name}_t${t}_r${r}.json" \
        -v "$RESULTS_DIR:/results" \
        "$IMAGE" client
      docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true
    done
  done
done

echo "results in $RESULTS_DIR"
