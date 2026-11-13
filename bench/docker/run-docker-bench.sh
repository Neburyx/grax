#!/usr/bin/env bash
# Host-side driver for the HTTP-path read-concurrency sweep (max_read_concurrency /
# max_inflight_reads verification). Builds the isolation image once, then runs TWO separate
# containers -- one for grax-serve, one for the Python HTTP client -- each with its OWN
# --cpuset-cpus, so the client's own CPU usage never contends with the server's (a shared-core
# confound was measured and confirmed to swamp the max_read_concurrency signal entirely: a
# deliberately crippled max_read_concurrency=1 control showed no meaningful throughput drop versus
# the shipped default when server+client shared one cpuset). The client container shares the
# server's network namespace (--network container:<server>) so grax-serve's fixed 127.0.0.1-only
# bind (bench/graxbench/src/bin/grax-serve.rs) needs no code change. The dataset lives on a named
# Docker volume so the baseline run and the post-implementation run measure the byte-identical
# database -- run this script repeatedly (once per config) without removing the volume in between.
#
# CPUSET must be a genuinely EXCLUSIVE core range, not merely a reservation: --cpuset-cpus stops
# THIS container's own tasks from running on other cores, but does nothing to stop OTHER
# already-running containers/cgroups from being scheduled onto the SAME cores unless they are
# separately confined away. Before running this on a machine with other Docker workloads, confine
# every other running container off both SERVER_CPUSET and CLIENT_CPUSET (e.g. `docker update
# --cpuset-cpus=<remaining cores> <name>` for each), then restore them afterward.
#
#   TAG=baseline READ_CONCURRENCY=8 MAX_INFLIGHT_READS=256 bash bench/docker/run-docker-bench.sh
#   TAG=tuned    READ_CONCURRENCY=14 MAX_INFLIGHT_READS=512 bash bench/docker/run-docker-bench.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

SERVER_CPUSET=${SERVER_CPUSET:-0-7}
CLIENT_CPUSET=${CLIENT_CPUSET:-8-11}
SERVER_MEM=${SERVER_MEM:-5g}
CLIENT_MEM=${CLIENT_MEM:-1g}
IMAGE=${IMAGE:-graxbench-read-concurrency}
VOLUME=${VOLUME:-graxbench-read-concurrency-data}
SERVER_NAME=${SERVER_NAME:-graxbench-read-concurrency-server}
TAG=${TAG:-run}
READ_CONCURRENCY=${READ_CONCURRENCY:-8}
MAX_INFLIGHT_READS=${MAX_INFLIGHT_READS:-256}
CONCURRENCY_LEVELS=${CONCURRENCY_LEVELS:-"1 4 8 14 32"}
OPS=${OPS:-400}
REPEATS=${REPEATS:-5}
WORKLOADS=${WORKLOADS:-one_hop}
NODES=${GRAXBENCH_NODES:-1000000}
EPN=${GRAXBENCH_EPN:-4}
RESULTS_DIR=${RESULTS_DIR:-$ROOT/bench/results}

mkdir -p "$RESULTS_DIR"
docker volume create "$VOLUME" > /dev/null

DOCKER_BUILDKIT=1 docker build \
  -f "$ROOT/bench/docker/Dockerfile" -t "$IMAGE" "$ROOT"

docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true
cleanup() { docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true; }
trap cleanup EXIT

start_server() {
  docker run -d --name "$SERVER_NAME" \
    --cpuset-cpus="$SERVER_CPUSET" \
    --memory="$SERVER_MEM" --memory-swap="$SERVER_MEM" \
    -e READ_CONCURRENCY="$READ_CONCURRENCY" \
    -e MAX_INFLIGHT_READS="$MAX_INFLIGHT_READS" \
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

# A fresh server per (level, repeat) burst: the query-handle registry's total_capacity is a
# cumulative-registrations-within-30s wall shared by whatever runs against one server process (see
# entrypoint.sh's header comment) -- restarting resets it, so each burst's ops budget only has to
# fit under total_capacity on its own, not cumulatively across the whole sweep.
{
  echo "tag=$TAG"
  echo "nodes=$NODES epn=$EPN ops=$OPS repeats=$REPEATS workloads=$WORKLOADS"
  echo "server_cpuset=$SERVER_CPUSET client_cpuset=$CLIENT_CPUSET"
  echo "read_concurrency=$READ_CONCURRENCY max_inflight_reads=$MAX_INFLIGHT_READS"
} > "$RESULTS_DIR/${TAG}_config.log"

for t in $CONCURRENCY_LEVELS; do
  for r in $(seq 1 "$REPEATS"); do
    echo "=== concurrency $t rep $r/$REPEATS (read_concurrency=$READ_CONCURRENCY max_inflight_reads=$MAX_INFLIGHT_READS) ==="
    start_server
    docker run --rm \
      --network "container:$SERVER_NAME" \
      --cpuset-cpus="$CLIENT_CPUSET" \
      --memory="$CLIENT_MEM" --memory-swap="$CLIENT_MEM" \
      -e THREADS="$t" \
      -e OPS="$OPS" \
      -e WORKLOADS="$WORKLOADS" \
      -e GRAXBENCH_NODES="$NODES" \
      -e OUT="/results/${TAG}_t${t}_r${r}.json" \
      -v "$RESULTS_DIR:/results" \
      "$IMAGE" client
    docker rm -f "$SERVER_NAME" > /dev/null 2>&1 || true
  done
done

echo "results in $RESULTS_DIR (tag=$TAG)"
