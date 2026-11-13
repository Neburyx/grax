#!/usr/bin/env bash
# Mode-dispatching entrypoint: `server` builds the shared dataset (if missing) and runs grax-serve
# in the foreground; `client` drives bench/py/run_http.py through the concurrency-level x repeat
# sweep against an already-running, already-healthy server. Split into two processes/containers
# (run-docker-bench.sh gives each its own --cpuset-cpus) so the client's own CPU usage never
# contends with the server's -- measuring server-side capacity, not a shared-core confound.
#
# The client repeats each level with a FRESH server (server-mode is invoked fresh per level x
# repeat by run-docker-bench.sh) because of a discovered interaction, orthogonal to
# max_read_concurrency/max_inflight_reads themselves: crates/grax-server/src/query_registry.rs
# bounds its query-handle registry at `active_capacity = max_inflight_reads + max_write_queue_depth
# + 1` (513 at shipped defaults). Empirically, even a SINGLE client thread issuing sequential reads
# on one keep-alive connection starts hitting `active_capacity` and getting a 429 `BUSY` somewhere
# in the few-hundred-request range (flagged separately for investigation: query_registry entries
# are not draining as fast as requests complete). That is unrelated to true concurrent execution --
# a conservative `--ops` well under the shipped-default active_capacity avoids measuring that
# unrelated wall instead of the one this sweep is about.
set -euo pipefail

MODE=${1:-}
DB=/data/grax.db
NODES=${GRAXBENCH_NODES:-1000000}
EPN=${GRAXBENCH_EPN:-4}
CEILING_MIB=${CEILING_MIB:-4096}
CACHE_MIB=${CACHE_MIB:-2048}

case "$MODE" in
server)
  READ_CONCURRENCY=${READ_CONCURRENCY:-8}
  MAX_INFLIGHT_READS=${MAX_INFLIGHT_READS:-256}
  mkdir -p "$(dirname "$DB")"
  if [[ ! -f "$DB" ]]; then
    echo "building shared dataset: $NODES nodes, epn=$EPN -> $DB"
    grax-load --db "$DB" --nodes "$NODES" --epn "$EPN" \
      --node-mode batch --batch 10000 --edge-batch 1000000 \
      --ceiling-mib "$CEILING_MIB" --cache-mib "$CACHE_MIB"
  else
    echo "reusing existing dataset at $DB (same-dataset requirement across runs)"
  fi
  echo "cpuset=$(cat /sys/fs/cgroup/cpuset.cpus.effective 2>/dev/null || echo unknown)"
  echo "mem_max=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo unknown)"
  exec grax-serve --db "$DB" --port 7999 --ceiling-mib "$CEILING_MIB" --cache-mib "$CACHE_MIB" \
    --read-concurrency "$READ_CONCURRENCY" --max-inflight-reads "$MAX_INFLIGHT_READS"
  ;;
client)
  # ONE burst per invocation (a single concurrency level, single repeat) -- the orchestrator
  # (run-docker-bench.sh) restarts the SERVER container fresh between bursts, since the
  # query-handle registry's total_capacity is a cumulative-throughput-over-30s wall shared by
  # whatever runs against one server process, not a per-client-container thing.
  THREADS=${THREADS:-1}
  OPS=${OPS:-400}
  WORKLOADS=${WORKLOADS:-one_hop}
  OUT=${OUT:?OUT (output json path) required}
  RESULTS=/results
  mkdir -p "$RESULTS" "$(dirname "$OUT")"

  if ! curl -sf -m 5 http://127.0.0.1:7999/health > /dev/null 2>&1; then
    echo "server at 127.0.0.1:7999 is not healthy (expected --network container:<server>)" >&2
    exit 1
  fi

  echo "cpuset=$(cat /sys/fs/cgroup/cpuset.cpus.effective 2>/dev/null || echo unknown) threads=$THREADS ops=$OPS"
  GRAXBENCH_NODES="$NODES" python3 /bench/py/run_http.py --ops "$OPS" --threads "$THREADS" --nodes "$NODES" \
    --dialect grax_literal --workloads "$WORKLOADS" \
    --out "$OUT"
  ;;
*)
  echo "usage: entrypoint.sh {server|client}" >&2
  exit 2
  ;;
esac
