#!/usr/bin/env bash
# The whole benchmark, end to end, one command.
#
#   bash bench/run-all.sh                 # frozen report shape: 10M nodes / 4 edges per node
#
# Design: every phase is compared against the SAME-SHAPED phase on the other engine, at the SAME
# batch size and the same durability. Where a shape exists on only one engine, it is reported as a
# separate labelled leg and never substituted for the like-for-like number.
#
# Legs, in order:
#   L1  nodes, statement parity      Grax `CREATE` x B per txn   vs  Neo4j `CREATE` x B per txn
#   L2  nodes, transaction parity    Grax `ingest`(B) per txn    vs  Neo4j `UNWIND`(B) per txn
#   L3  index build                  both
#   L4  edges, transaction parity    Grax `ingest`(B) per txn    vs  Neo4j `UNWIND`+MATCH(B) per txn
#   L5  edges by internal id (`cap.legacy.load.internal_id_edges`)
#   L6  Grax edges at its own tuned batch                (footnote: Grax's best case)
#   L7  `cap.legacy.load.offline_bulk_import`            footnote
#   P   cross-engine parity verification
#   R   read sweeps at 1/4/16 client threads, per engine, measured with the other stopped
#   W   write legs, per engine
#
# L1, L5, L6, and L7 feed only nullable `supplemental` facts (report_artifact.SUPPLEMENTAL_FACTS):
# no cell, no row, no R28/C5 completeness check depends on them. --skip-optional drops all four,
# in a plain run or alongside either --only flag below (their own five source JSON files are
# actively removed when skipped, not merely left un-regenerated -- a stale prior run's numbers
# must never be reported as this run's own).
# --r15-only / --r16-only run only one of R15's or R16's own isolated-reload comparison (plus the
# shared L2-L4 load, parity, and reads every isolated leg's own ledger requires as its own
# preflight -- --r15-only also keeps "W non-update writes", since R15's own merge step folds its
# isolated legs into that step's own grax_write.json/grax_write_http.json output), sealing that
# half's own R15_acceptance_handoff.json/R16_acceptance_handoff.json and stopping there -- no
# final report is assembled. Each side's acceptance-clearing preserves the other's prior sealed
# handoff on disk, so the two halves can be produced independently in separate sessions -- but
# they cannot later be stitched into one report by any existing flag: each invocation's own
# producer identity carries a freshly-generated `run_id` (step "0. build"'s own provenance
# capture), and
# assemble_report_artifact.py's own identity-binding checks
# (_require_r15_report_extension/_require_r16_report_extension) reject accepted evidence bound to
# any run but the CURRENT one, so a later plain run reseals both R15 and R16 from scratch rather
# than reusing either saved handoff. Skipping either isolated section's own required reloads
# (once that section's evidence is actually wanted) is never on the table, regardless of session
# splitting: R16's own ledger binds a real `artifact_sha256` per fresh reload and rejects a
# mismatch; R15's own ledger enforces the event *ordering* (a `fresh_grax_reload` immediately
# before each measured leg) without hashing the reload artifact itself -- but this script already
# satisfies that ordering by construction (each `grax_reload` call precedes its own leg's event),
# and reusing one dataset across legs would violate it outright, producing a ledger both
# validators (already exhaustively tested by phase6b_r15_isolation.rs/phase6b_r16_isolation.rs)
# reject.
set -euo pipefail

RUN_R15_ONLY=0
RUN_R16_ONLY=0
SKIP_OPTIONAL=0
for arg in "$@"; do
  case "$arg" in
    --r15-only) RUN_R15_ONLY=1 ;;
    --r16-only) RUN_R16_ONLY=1 ;;
    --skip-optional) SKIP_OPTIONAL=1 ;;
    *) echo "usage: $0 [--r15-only] [--r16-only] [--skip-optional]" >&2; exit 2 ;;
  esac
done
if (( RUN_R15_ONLY && RUN_R16_ONLY )); then
  echo "usage: $0: --r15-only and --r16-only are mutually exclusive" >&2
  exit 2
fi

NODES=${NODES:-10000000}
EPN=${EPN:-4}
BATCH=${BATCH:-10000}                # elements per transaction: IDENTICAL on both engines
GRAX_TUNED_EDGE_BATCH=${GRAX_TUNED_EDGE_BATCH:-1000000}
OPS=${OPS:-2000}
THREADS=${THREADS:-"1 4 16"}
MEM=${MEM:-12G}
CPUS=${CPUS:-16}
CEIL=${CEIL:-11264}
CACHE=${CACHE:-4096}
NEO4J_MEM=${NEO4J_MEM:-12g}

# Repo root, computed from this script's own location so the harness works from any
# checkout (this worktree, or a copy committed into the main repository) rather than only
# from one hardcoded path.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN=$ROOT/target/release
PY=$ROOT/bench/py
RES=$ROOT/bench/results
DATA=$ROOT/data
GRAXDB=$DATA/grax.db
CG="$ROOT/bench/run-in-cgroup.sh"
R15_COMMON="$RES/R15_common_provenance.json"
R15_LEDGER="$RES/R15_isolation.json"
R15_HEALTH="$RES/R15_health.json"
R15_HANDOFF="$RES/R15_acceptance_handoff.json"
R15_ARTIFACT="${BIN}/grax-write"
R15_SERVER_ARTIFACT="${BIN}/grax-serve"
NEO4J_COMMON="$RES/report_neo4j_common.json"
NEO4J_RESOURCE="$RES/report_neo4j_resource.json"
GRAX_REPORT_COMMON="$RES/report_grax_common.json"
REPORT_ARTIFACT="$RES/report-artifact.json"
R16_LEDGER="$RES/R16_isolation.json"
R16_PARITY="$RES/R16_plan_and_parity.json"
R16_NEO4J_PROVENANCE="$RES/R16_neo4j_provenance.json"
R16_HANDOFF="$RES/R16_acceptance_handoff.json"

export GRAXBENCH_NODES=$NODES
export GRAXBENCH_EPN=$EPN
export NEO4J_DATA=$DATA/neo4j

mkdir -p "$RES" "$DATA"
clear_common_acceptance() {
  rm -f "$R15_COMMON" "$R15_HEALTH"
}
r15_clear_acceptance() {
  rm -f "$R15_LEDGER" "$R15_HANDOFF" \
    "$RES/R15_validated_cells.json" \
    "$RES/grax_write_http_update.json" "$RES/grax_write_http_update_unwind.json" \
    "$RES/grax_write_embedded_update.json" "$RES/grax_write_embedded_update_unwind.json" \
    "$RES/R15_http_baseline_resource.json" "$RES/R15_http_bulk_resource.json" \
    "$RES/R15_embedded_baseline_resource.json" "$RES/R15_embedded_bulk_resource.json" \
    "$RES/R15_http_baseline_reload.json" "$RES/R15_http_bulk_reload.json" \
    "$RES/R15_embedded_baseline_reload.json" "$RES/R15_embedded_bulk_reload.json"
}
r16_clear_acceptance() {
  rm -f "$R16_LEDGER" "$RES/R16_grax_embedded.json" "$RES/R16_grax_http.json" \
    "$RES/R16_neo4j_bolt.json" "$RES/R16_grax_embedded_capture.json" \
    "$RES/R16_grax_http_capture.json" "$RES/R16_neo4j_bolt_capture.json" \
    "$RES/R16_embedded_reload.json" "$RES/R16_http_reload.json" "$RES/R16_bolt_reload.json" \
    "$RES/R16_grax_embedded_plan.json" "$RES/R16_grax_http_plan.json" "$R16_PARITY"
  rm -f "$R16_NEO4J_PROVENANCE" "$RES/R16_embedded_resource.json" "$RES/R16_http_resource.json" \
    "$RES/R16_validated_cells.json" "$R16_HANDOFF"
}
clear_common_acceptance
# Each side clears only its own stale acceptance state, so an --r15-only run's sealed handoff
# survives a later --r16-only run (and vice versa) -- letting the two isolated halves be produced
# in separate, shorter sessions and retained independently (see the header comment above for why
# they cannot then be stitched into one report by any existing flag).
if (( ! RUN_R15_ONLY )); then
  r16_clear_acceptance
fi
if (( ! RUN_R16_ONLY )); then
  r15_clear_acceptance
fi
if (( ! RUN_R15_ONLY && ! RUN_R16_ONLY )); then
  rm -f "$REPORT_ARTIFACT" "$RES/report.json" "$RES/REPORT.md" "$RES/report.seal.json" \
    "$GRAX_REPORT_COMMON" "$NEO4J_COMMON" "$NEO4J_RESOURCE"
fi
# L1/L5/L6/L7's own five source files gate report_artifact.SUPPLEMENTAL_SOURCES' own nullable
# fallback: supplemental_facts() reports None only when the file is *absent*, not when the leg
# that would have produced it merely didn't run this time. Whenever any of those four legs is
# skipped, their own prior output must be removed too, or a stale earlier run's numbers would be
# silently reported as this run's own.
if (( SKIP_OPTIONAL || RUN_R15_ONLY || RUN_R16_ONLY )); then
  rm -f "$RES/L1_grax_nodes_stmt.json" "$RES/L1_neo4j_nodes_stmt.json" \
    "$RES/L5_neo4j_edges_by_id.json" "$RES/L6_grax_tuned.json" \
    "$RES/L7_neo4j_offline_import.json"
fi
step() { echo; echo "=================== $* ==================="; }
grax_load() { MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-load" --db "$GRAXDB" --nodes "$NODES" --epn "$EPN" \
    --ceiling-mib "$CEIL" --cache-mib "$CACHE" "$@"; }
neo4j_up() { NAME=graxbench-neo4j MEM=$NEO4J_MEM DATA=$NEO4J_DATA bash "$ROOT/bench/neo4j/neo4j-up.sh"; }
neo4j_stop() { docker stop graxbench-neo4j >/dev/null 2>&1 || true; }
drop_caches() { sync; echo 3 > /proc/sys/vm/drop_caches; }
neo4j_wait() {
  for _ in $(seq 1 180); do
    docker exec graxbench-neo4j cypher-shell -u neo4j -p graxbench123 "RETURN 1" >/dev/null 2>&1 \
      && return 0
    sleep 1
  done
  echo "neo4j failed to become ready after restart" >&2
  return 1
}
neo4j_capture_report_identity() {
  python3 "$PY/assemble_report_artifact.py" prepare-identities \
    --r15-common "$R15_COMMON" --read-artifact "$BIN/grax-read" \
    --container graxbench-neo4j --grax-common-out "$GRAX_REPORT_COMMON" \
    --neo4j-common-out "$NEO4J_COMMON" --neo4j-resource-out "$NEO4J_RESOURCE"
}
# A genuinely fresh database for each load leg: stop the container, wipe the store, start again.
# Deterministic and instant, unlike deleting a million nodes through Cypher.
neo4j_reset() {
  mkdir -p "$NEO4J_DATA"
  python3 "$PY/r16_reset_guard.py" --target "$NEO4J_DATA" \
    --expected "$DATA/neo4j" --data-root "$DATA"
  docker rm -f graxbench-neo4j >/dev/null 2>&1 || true
  # Recheck immediately before deletion so a replaced/symlinked target cannot escape the data root.
  python3 "$PY/r16_reset_guard.py" --target "$NEO4J_DATA" \
    --expected "$DATA/neo4j" --data-root "$DATA"
  rm -rf "$NEO4J_DATA/data" "$NEO4J_DATA/logs"
  mkdir -p "$NEO4J_DATA/data" "$NEO4J_DATA/logs" "$NEO4J_DATA/import"
  neo4j_up > /dev/null
}
GRAX_SERVE_PID=""
grax_serve_start() {
  local resource_facts=${1:-}
  local resource_env=(env MEM="$MEM" CPUS="$CPUS")
  if [[ -n "$GRAX_SERVE_PID" ]] && kill -0 "$GRAX_SERVE_PID" 2>/dev/null; then
    echo "tracked grax-serve is already running" >&2; return 1
  fi
  if curl -sf -m 1 http://127.0.0.1:7999/health > /dev/null 2>&1; then
    echo "untracked grax-serve already owns port 7999" >&2; return 1
  fi
  if [[ -n "$resource_facts" ]]; then
    resource_env+=(GRAXBENCH_RESOURCE_FACTS_OUT="$resource_facts")
  fi
  setsid "${resource_env[@]}" "$CG" "$BIN/grax-serve" --db "$GRAXDB" --port 7999 --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
      --read-concurrency 16 --max-inflight-reads 8192 > "$RES/grax-serve.log" 2>&1 &
  GRAX_SERVE_PID=$!
  for _ in $(seq 1 60); do
    if ! kill -0 "$GRAX_SERVE_PID" 2>/dev/null; then
      wait "$GRAX_SERVE_PID" 2>/dev/null || true; GRAX_SERVE_PID=""
      echo "grax-serve exited during startup" >&2; cat "$RES/grax-serve.log"; return 1
    fi
    curl -sf -m 2 http://127.0.0.1:7999/health > /dev/null && return 0
    sleep 1
  done
  grax_serve_stop
  echo "grax-serve failed to start"; cat "$RES/grax-serve.log"; return 1
}
grax_serve_stop() {
  if [[ -n "$GRAX_SERVE_PID" ]]; then
    kill -TERM -- "-$GRAX_SERVE_PID" 2>/dev/null || true
    for _ in $(seq 1 30); do
      kill -0 "$GRAX_SERVE_PID" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$GRAX_SERVE_PID" 2>/dev/null; then
      echo "tracked grax-serve did not terminate" >&2; return 1
    fi
    wait "$GRAX_SERVE_PID" 2>/dev/null || true
    GRAX_SERVE_PID=""
  fi
  if curl -sf -m 1 http://127.0.0.1:7999/health > /dev/null 2>&1; then
    echo "grax-serve remains reachable after stop" >&2; return 1
  fi
}
# Any fail-fast exit while an HTTP measurement is live must still close the server/cgroup scope.
trap grax_serve_stop EXIT
grax_reload() {
  local out=$1
  [[ "$GRAXDB" == "$DATA/grax.db" && "$GRAXDB" != "/" && "$GRAXDB" != "$HOME" ]] || {
    echo "unsafe Grax reset target" >&2; return 2;
  }
  grax_serve_stop
  "$BIN/db-space" destroy --db "$GRAXDB"
  grax_load --node-mode batch --batch "$BATCH" --edge-batch "$BATCH" --out "$out" > /dev/null
}
r15_event() {
  python3 "$PY/r15_ledger.py" --ledger "$R15_LEDGER" --run-id "$R15_RUN_ID" --event "$1"
}
r16_event() {
  local args=(--ledger "$R16_LEDGER" --run-id "$R15_RUN_ID" --event "$1")
  if [[ $# -eq 2 ]]; then args+=(--artifact "$2"); fi
  python3 "$PY/r16_ledger.py" "${args[@]}"
}

step "0. build"
# Cargo must run with the working directory in the PRIMARY checkout: this worktree carries a
# committed .cargo/config.toml pointing at an internal Artifactory mirror that is unreachable here
# (and is deliberately left untouched), while /root/test's working tree has no such override.
( cd "${CARGO_CWD:-/root/test}" &&   cargo build --release --manifest-path "$ROOT/bench/graxbench/Cargo.toml" --bins )
echo "shape: $NODES nodes, $((NODES*EPN)) edges, batch $BATCH elements/txn"
python3 "$PY/r15_provenance.py" --write-artifact "$R15_ARTIFACT" \
  --serve-artifact "$R15_SERVER_ARTIFACT" --storage-path "$DATA" --repo-root "$ROOT" \
  --nodes "$NODES" --edges-per-node "$EPN" --out "$R15_COMMON"
R15_RUN_ID=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["run_id"])' "$R15_COMMON")
docker pull neo4j:5.26-community > /dev/null

# ---------------------------------------------------------------------------------------------
if (( ! SKIP_OPTIONAL && ! RUN_R15_ONLY && ! RUN_R16_ONLY )); then
  step "L1 nodes, STATEMENT parity (single-row CREATE x $BATCH per explicit txn)"
  "$BIN/db-space" destroy --db "$GRAXDB"
  grax_load --node-mode stmt --batch "$BATCH" --phases nodes \
    --out "$RES/L1_grax_nodes_stmt.json" > "$RES/L1_grax_nodes_stmt.log" 2>&1
  echo "grax:  $(python3 -c "import json;d=json.load(open('$RES/L1_grax_nodes_stmt.json'));print(f\"{d['node_secs']:.1f}s  {d['node_rate_per_sec']:,.0f} nodes/s\")")"

  neo4j_reset
  python3 "$PY/load_neo4j.py" --nodes "$NODES" --epn "$EPN" --node-mode stmt --batch "$BATCH" \
    --phases nodes --out "$RES/L1_neo4j_nodes_stmt.json" > "$RES/L1_neo4j_nodes_stmt.log" 2>&1
  echo "neo4j: $(python3 -c "import json;d=json.load(open('$RES/L1_neo4j_nodes_stmt.json'));print(f\"{d['node_secs']:.1f}s  {d['node_rate_per_sec']:,.0f} nodes/s\")")"
fi

# ---------------------------------------------------------------------------------------------
step "L2-L4 full pipeline, TRANSACTION parity (batch $BATCH per txn on both engines)"
"$BIN/db-space" destroy --db "$GRAXDB"
grax_load --node-mode batch --batch "$BATCH" --edge-batch "$BATCH" \
  --out "$RES/L2_grax_full.json" > "$RES/L2_grax_full.log" 2>&1
python3 -c "
import json; d=json.load(open('$RES/L2_grax_full.json'))
print(f\"grax:  nodes {d['node_secs']:.1f}s ({d['node_rate_per_sec']:,.0f}/s)  index {d['index_secs']:.1f}s  edges {d['edge_secs']:.1f}s ({d['edge_rate_per_sec']:,.0f}/s)  total {d['total_secs']:.1f}s\")"

neo4j_reset
python3 "$PY/load_neo4j.py" --nodes "$NODES" --epn "$EPN" --node-mode unwind \
  --edge-mode unwind-key --batch "$BATCH" \
  --out "$RES/L2_neo4j_full.json" > "$RES/L2_neo4j_full.log" 2>&1
python3 -c "
import json; d=json.load(open('$RES/L2_neo4j_full.json'))
print(f\"neo4j: nodes {d['node_secs']:.1f}s ({d['node_rate_per_sec']:,.0f}/s)  index {d['index_secs']:.1f}s  edges {d['edge_secs']:.1f}s ({d['edge_rate_per_sec']:,.0f}/s)  total {d['total_secs']:.1f}s\")"

# ---------------------------------------------------------------------------------------------
step "P cross-engine parity (data + every workload answer)"
grax_serve_start
set +e
python3 "$PY/parity.py" "$NODES" 7999 > "$RES/parity.log" 2>&1
PARITY_RC=$?
set -e
tail -3 "$RES/parity.log"
grax_serve_stop
if [ "$PARITY_RC" -ne 0 ]; then
  echo "PARITY FAILED - no later measurement from this run is admissible" >&2
  exit "$PARITY_RC"
fi
neo4j_capture_report_identity

# ---------------------------------------------------------------------------------------------
step "R reads: Grax embedded (Neo4j stopped)"
neo4j_stop
for t in $THREADS; do
  GRAXBENCH_RESOURCE_FACTS_OUT="$RES/report_grax_embedded_read_t${t}_resource.json" \
  MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-read" --db "$GRAXDB" --nodes "$NODES" --ops "$OPS" --threads "$t" \
    --ceiling-mib "$CEIL" --cache-mib "$CACHE" --dialect literal \
    --cache-state warm --provenance "$GRAX_REPORT_COMMON" \
    --resource-facts "$RES/report_grax_embedded_read_t${t}_resource.json" \
    --workloads point_lookup,one_hop,two_hop,var_len_1_3,degree,country_count,range_scan \
    --out "$RES/full_grax_embedded_t${t}.json" 2>&1 | grep -E "^\w"
done
GRAXBENCH_RESOURCE_FACTS_OUT="$RES/report_grax_embedded_param_resource.json" \
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-read" --db "$GRAXDB" --nodes "$NODES" --ops 20 --threads 1 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --dialect param --workloads point_lookup,one_hop \
  --cache-state warm --provenance "$GRAX_REPORT_COMMON" \
  --resource-facts "$RES/report_grax_embedded_param_resource.json" \
  --out "$RES/full_grax_embedded_param.json" 2>&1 | grep -E "^\w"
drop_caches
GRAXBENCH_RESOURCE_FACTS_OUT="$RES/report_grax_embedded_cold_resource.json" \
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-read" --db "$GRAXDB" --nodes "$NODES" --ops 200 --threads 1 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --dialect literal \
  --cache-state cold --provenance "$GRAX_REPORT_COMMON" \
  --resource-facts "$RES/report_grax_embedded_cold_resource.json" \
  --workloads point_lookup,one_hop,two_hop \
  --out "$RES/full_grax_embedded_cold.json" 2>&1 | grep -E "^\w"

step "R reads: Grax over HTTP (Neo4j stopped)"
grax_serve_start "$RES/report_grax_http_resource.json"
for t in $THREADS; do
  python3 "$PY/run_http.py" --ops "$OPS" --threads "$t" --nodes "$NODES" --dialect grax_literal \
    --deadline-ms 300000 \
    --cache-state warm --provenance "$GRAX_REPORT_COMMON" \
    --resource-facts "$RES/report_grax_http_resource.json" --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
    --workloads point_lookup,one_hop,two_hop,var_len_1_3,degree,country_count,range_scan \
    --out "$RES/full_grax_http_t${t}.json" 2>&1 | grep -E "^\w"
done

step "R reads: Neo4j over Bolt (Grax stopped)"
grax_serve_stop
neo4j_up > /dev/null
docker restart graxbench-neo4j > /dev/null
drop_caches
neo4j_wait
neo4j_capture_report_identity
python3 "$PY/run_bolt.py" --ops 200 --threads 1 --nodes "$NODES" --dialect neo4j_param \
  --cache-state cold --provenance "$NEO4J_COMMON" --resource-facts "$NEO4J_RESOURCE" \
  --workloads point_lookup,one_hop,two_hop \
  --out "$RES/full_neo4j_bolt_cold.json" 2>&1 | grep -E "^\w"
for t in $THREADS; do
  python3 "$PY/run_bolt.py" --ops "$OPS" --threads "$t" --nodes "$NODES" --dialect neo4j_param \
    --cache-state warm --provenance "$NEO4J_COMMON" --resource-facts "$NEO4J_RESOURCE" \
    --workloads point_lookup,one_hop,two_hop,var_len_1_3,degree,country_count,range_scan \
    --out "$RES/full_neo4j_bolt_t${t}.json" 2>&1 | grep -E "^\w"
done
python3 "$PY/run_bolt.py" --ops "$OPS" --threads 1 --nodes "$NODES" --dialect neo4j_literal \
  --cache-state warm --provenance "$NEO4J_COMMON" --resource-facts "$NEO4J_RESOURCE" \
  --workloads point_lookup,one_hop,two_hop,var_len_1_3,degree,country_count,range_scan \
  --out "$RES/full_neo4j_bolt_literal.json" 2>&1 | grep -E "^\w"

# This is the executable isolation contract's mandatory pre-mutation checkpoint. It validates the
# closed event vocabulary and pair grammar; a complete R15 ledger is intentionally impossible until
# the two update_unwind producers land later in sub-slice 4e.
if (( ! RUN_R16_ONLY )); then
  python3 "$PY/r15_isolation.py" --preflight
  r15_event reads_and_parity_complete
fi
if (( ! RUN_R15_ONLY )); then
  python3 "$PY/r16_isolation.py" --preflight --nodes "$NODES" --edges-per-node "$EPN"
  r16_event reads_and_parity_complete
fi

if (( ! RUN_R16_ONLY )); then
step "W non-update writes: Grax"
neo4j_stop
grax_serve_start "$RES/report_grax_http_write_resource.json"
python3 "$PY/run_writes.py" --engine http --ops 1000 --batch 1000 --nodes "$NODES" \
  --provenance "$GRAX_REPORT_COMMON" --resource-facts "$RES/report_grax_http_write_resource.json" \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
  --legs autocommit,unwind --out "$RES/grax_write_http.json" 2>&1 | grep -E "^\w"
grax_serve_stop
GRAXBENCH_RESOURCE_FACTS_OUT="$RES/report_grax_embedded_write_resource.json" \
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-write" --db "$GRAXDB" --nodes "$NODES" --ops 1000 --batch 1000 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --legs autocommit,batch_txn,unwind \
  --provenance "$GRAX_REPORT_COMMON" --resource-facts "$RES/report_grax_embedded_write_resource.json" \
  --out "$RES/grax_write.json" 2>&1 | grep -E "^\w"

# ---------------------------------------------------------------------------------------------
step "W non-update writes: Neo4j"
neo4j_up > /dev/null
neo4j_capture_report_identity
python3 "$PY/run_writes.py" --engine bolt --ops 1000 --batch 1000 --nodes "$NODES" \
  --provenance "$NEO4J_COMMON" --resource-facts "$NEO4J_RESOURCE" \
  --legs autocommit,batch_txn,unwind --out "$RES/neo4j_write.json" 2>&1 | grep -E "^\w"
fi

# ---------------------------------------------------------------------------------------------
# L5, L6, and L7 feed only nullable supplemental facts (report_artifact.SUPPLEMENTAL_FACTS) --
# no cell, no row, no R28/C5 completeness check depends on them.
if (( ! SKIP_OPTIONAL && ! RUN_R15_ONLY && ! RUN_R16_ONLY )); then
step "L5 edges by internal element id (cap.legacy.load.internal_id_edges)"
neo4j_reset
python3 "$PY/load_neo4j.py" --nodes "$NODES" --epn "$EPN" --node-mode unwind \
  --edge-mode unwind-id --batch "$BATCH" \
  --out "$RES/L5_neo4j_edges_by_id.json" > "$RES/L5_neo4j_edges_by_id.log" 2>&1
[ -f "$RES/L5_neo4j_edges_by_id.json" ] && python3 -c "
import json; d=json.load(open('$RES/L5_neo4j_edges_by_id.json'))
print(f\"neo4j edges by id: {d['edge_secs']:.1f}s ({d['edge_rate_per_sec']:,.0f}/s)\")"
neo4j_stop

step "L6 Grax edges at its own tuned batch ($GRAX_TUNED_EDGE_BATCH/txn)"
"$BIN/db-space" destroy --db "$GRAXDB"
grax_load --node-mode batch --batch 500000 --edge-batch "$GRAX_TUNED_EDGE_BATCH" \
  --max-mutations 24000000 --max-write-mib 3072 \
  --out "$RES/L6_grax_tuned.json" > "$RES/L6_grax_tuned.log" 2>&1
python3 -c "
import json; d=json.load(open('$RES/L6_grax_tuned.json'))
print(f\"grax tuned: nodes {d['node_secs']:.1f}s  index {d['index_secs']:.1f}s  edges {d['edge_secs']:.1f}s ({d['edge_rate_per_sec']:,.0f}/s)  total {d['total_secs']:.1f}s\")"

step "L7 offline import (see generated report inventory)"
"$BIN/gen-csv" "$NEO4J_DATA/import" "$NODES" "$EPN" > "$RES/L7_gen_csv.json" 2>&1
DATA=$NEO4J_DATA OUT="$RES/L7_neo4j_offline_import.json" MEM=$NEO4J_MEM \
  bash "$ROOT/bench/neo4j/neo4j-import.sh" > "$RES/L7_import.log" 2>&1
[ -f "$RES/L7_neo4j_offline_import.json" ] && python3 -c "
import json; d=json.load(open('$RES/L7_neo4j_offline_import.json'))
print(f\"neo4j offline import: {d['import_secs']:.1f}s + index {d['index_secs']:.1f}s = {d['total_secs']:.1f}s\")"
neo4j_stop
fi

# ---------------------------------------------------------------------------------------------
if (( ! RUN_R15_ONLY )); then
step "W R16 relationship-create comparison: isolated fresh reloads"
neo4j_stop
grax_reload "$RES/R16_embedded_reload.json"
r16_event fresh_reload_embedded "$RES/R16_embedded_reload.json"
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-write" --db "$GRAXDB" --ops 1000 --batch 1000 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --legs relationship_create --r16-setup-only \
  --r16-plan-out "$RES/R16_grax_embedded_plan.json" --r16-run-id "$R15_RUN_ID"
r16_event anchors_created_embedded
GRAXBENCH_RESOURCE_FACTS_OUT="$RES/R16_embedded_resource.json" \
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-write" --db "$GRAXDB" --ops 1000 --batch 1000 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --legs relationship_create --r16-measure-only \
  --provenance "$R15_COMMON" --resource-facts "$RES/R16_embedded_resource.json" \
  --out "$RES/R16_grax_embedded.json" > /dev/null
r16_event mutation_embedded
r16_event closed_embedded
grax_serve_start
r16_event reopened_embedded
python3 "$PY/r16_capture.py" --engine http --run-id "$R15_RUN_ID" --cell embedded \
  --out "$RES/R16_grax_embedded_capture.json"
r16_event captured_embedded
grax_serve_stop

grax_reload "$RES/R16_http_reload.json"
r16_event fresh_reload_http "$RES/R16_http_reload.json"
grax_serve_start "$RES/R16_http_resource.json"
curl -sf -m 10 http://127.0.0.1:7999/health > "$R15_HEALTH"
python3 "$PY/run_writes.py" --engine http --ops 1000 --batch 1000 --legs relationship_create \
  --r16-setup-only
r16_event anchors_created_http
python3 "$PY/r16_plan_http.py" --run-id "$R15_RUN_ID" --out "$RES/R16_grax_http_plan.json"
python3 "$PY/run_writes.py" --engine http --ops 1000 --batch 1000 --legs relationship_create \
  --r16-measure-only --provenance "$R15_COMMON" --resource-facts "$RES/R16_http_resource.json" \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --out "$RES/R16_grax_http.json" > /dev/null
r16_event mutation_http
r16_event closed_http
grax_serve_stop
grax_serve_start
r16_event reopened_http
python3 "$PY/r16_capture.py" --engine http --run-id "$R15_RUN_ID" --cell http \
  --out "$RES/R16_grax_http_capture.json"
r16_event captured_http
grax_serve_stop

docker pull neo4j:5.26-community > /dev/null
neo4j_reset
python3 "$PY/load_neo4j.py" --nodes "$NODES" --epn "$EPN" --node-mode unwind \
  --edge-mode unwind-key --batch "$BATCH" --out "$RES/R16_bolt_reload.json" > /dev/null
r16_event fresh_reload_bolt "$RES/R16_bolt_reload.json"
python3 "$PY/r16_neo4j_provenance.py" --common "$R15_COMMON" --out "$R16_NEO4J_PROVENANCE"
python3 "$PY/run_bolt.py" --r16-write --r16-setup-only --ops 1000 --batch 1000
r16_event anchors_created_bolt
python3 "$PY/run_bolt.py" --r16-write --r16-measure-only --ops 1000 --batch 1000 \
  --provenance "$R16_NEO4J_PROVENANCE" --out "$RES/R16_neo4j_bolt.json" > /dev/null
r16_event mutation_bolt
r16_event closed_bolt
python3 "$PY/run_bolt.py" --ops 1 --threads 1 --nodes "$NODES" --dialect neo4j_param \
  --workloads point_lookup > /dev/null
r16_event reopened_bolt
python3 "$PY/r16_capture.py" --engine bolt --run-id "$R15_RUN_ID" --cell bolt \
  --out "$RES/R16_neo4j_bolt_capture.json"
r16_event captured_bolt
neo4j_stop
r16_event run_sealed
python3 "$PY/r16_isolation.py" --validate "$R16_LEDGER"
python3 "$PY/r16_parity.py" \
  --embedded-capture "$RES/R16_grax_embedded_capture.json" \
  --http-capture "$RES/R16_grax_http_capture.json" \
  --bolt-capture "$RES/R16_neo4j_bolt_capture.json" \
  --embedded-plan "$RES/R16_grax_embedded_plan.json" \
  --http-plan "$RES/R16_grax_http_plan.json" --isolation "$R16_LEDGER" --out "$R16_PARITY"
python3 "$PY/r16_evidence.py" \
  --embedded-report "$RES/R16_grax_embedded.json" --http-report "$RES/R16_grax_http.json" \
  --bolt-report "$RES/R16_neo4j_bolt.json" --common "$R15_COMMON" \
  --neo4j-provenance "$R16_NEO4J_PROVENANCE" --isolation "$R16_LEDGER" \
  --parity "$R16_PARITY" --health "$R15_HEALTH" \
  --embedded-reload "$RES/R16_embedded_reload.json" \
  --http-reload "$RES/R16_http_reload.json" --bolt-reload "$RES/R16_bolt_reload.json" \
  --out "$RES/R16_validated_cells.json"
python3 "$PY/r16_accept.py" --validated-cells "$RES/R16_validated_cells.json" \
  --parity "$R16_PARITY" --isolation "$R16_LEDGER" --out "$R16_HANDOFF"
fi

if (( ! RUN_R16_ONLY )); then
# ---------------------------------------------------------------------------------------------
step "W indexed-update pairs: run last"
# Each baseline and bulk producer starts from its own fresh configured dataset. These files remain
# ordinary benchmark output: without the complete sealed isolation ledger they cannot be accepted
# as R15 evidence.
grax_reload "$RES/R15_http_baseline_reload.json"
r15_event fresh_grax_reload
grax_serve_start "$RES/R15_http_baseline_resource.json"
curl -sf -m 10 http://127.0.0.1:7999/health > "$R15_HEALTH"
python3 "$PY/run_writes.py" --engine http --ops 1000 --batch 1000 --nodes "$NODES" \
  --legs update --out "$RES/grax_write_http_update.json" --provenance "$R15_COMMON" \
  --resource-facts "$RES/R15_http_baseline_resource.json" --ceiling-mib "$CEIL" \
  --cache-mib "$CACHE" 2>&1 | grep -E "^\w"
r15_event update_http
python3 "$PY/merge_write_report.py" "$RES/grax_write_http.json" \
  "$RES/grax_write_http_update.json" update
grax_serve_stop

grax_reload "$RES/R15_http_bulk_reload.json"
r15_event fresh_grax_reload
grax_serve_start "$RES/R15_http_bulk_resource.json"
python3 "$PY/run_writes.py" --engine http --ops 1000 --batch 1000 --nodes "$NODES" \
  --legs update_unwind --out "$RES/grax_write_http_update_unwind.json" --provenance "$R15_COMMON" \
  --resource-facts "$RES/R15_http_bulk_resource.json" --ceiling-mib "$CEIL" \
  --cache-mib "$CACHE" 2>&1 | grep -E "^\w"
r15_event update_unwind_http
python3 "$PY/merge_write_report.py" "$RES/grax_write_http.json" \
  "$RES/grax_write_http_update_unwind.json" update_unwind
grax_serve_stop

grax_reload "$RES/R15_embedded_baseline_reload.json"
r15_event fresh_grax_reload
GRAXBENCH_RESOURCE_FACTS_OUT="$RES/R15_embedded_baseline_resource.json" \
  MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-write" --db "$GRAXDB" --nodes "$NODES" --ops 1000 --batch 1000 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --legs update \
  --out "$RES/grax_write_embedded_update.json" --provenance "$R15_COMMON" \
  --resource-facts "$RES/R15_embedded_baseline_resource.json" 2>&1 | grep -E "^\w"
r15_event update_embedded
python3 "$PY/merge_write_report.py" "$RES/grax_write.json" \
  "$RES/grax_write_embedded_update.json" update
grax_reload "$RES/R15_embedded_bulk_reload.json"
r15_event fresh_grax_reload
GRAXBENCH_RESOURCE_FACTS_OUT="$RES/R15_embedded_bulk_resource.json" \
  MEM=$MEM CPUS=$CPUS "$CG" "$BIN/grax-write" --db "$GRAXDB" --nodes "$NODES" --ops 1000 --batch 1000 \
  --ceiling-mib "$CEIL" --cache-mib "$CACHE" --legs update_unwind \
  --out "$RES/grax_write_embedded_update_unwind.json" --provenance "$R15_COMMON" \
  --resource-facts "$RES/R15_embedded_bulk_resource.json" 2>&1 | grep -E "^\w"
r15_event update_unwind_embedded
python3 "$PY/merge_write_report.py" "$RES/grax_write.json" \
  "$RES/grax_write_embedded_update_unwind.json" update_unwind

neo4j_reset
python3 "$PY/load_neo4j.py" --nodes "$NODES" --epn "$EPN" --node-mode unwind \
  --edge-mode unwind-key --batch "$BATCH" --out "$RES/R15_bolt_baseline_reload.json" > /dev/null
neo4j_capture_report_identity
python3 "$PY/run_writes.py" --engine bolt --ops 1000 --batch 1000 --nodes "$NODES" \
  --legs update --out "$RES/neo4j_write_update.json" \
  --provenance "$NEO4J_COMMON" --resource-facts "$NEO4J_RESOURCE" 2>&1 | grep -E "^\w"
python3 "$PY/merge_write_report.py" "$RES/neo4j_write.json" \
  "$RES/neo4j_write_update.json" update
neo4j_stop

r15_event run_sealed
python3 "$PY/r15_evidence.py" \
  --embedded-baseline "$RES/grax_write_embedded_update.json" \
  --embedded-bulk "$RES/grax_write_embedded_update_unwind.json" \
  --http-baseline "$RES/grax_write_http_update.json" \
  --http-bulk "$RES/grax_write_http_update_unwind.json" \
  --isolation "$R15_LEDGER" --health "$R15_HEALTH" --out "$RES/R15_validated_cells.json"
python3 "$PY/r15_accept.py" \
  --embedded-baseline "$RES/grax_write_embedded_update.json" \
  --embedded-bulk "$RES/grax_write_embedded_update_unwind.json" \
  --http-baseline "$RES/grax_write_http_update.json" \
  --http-bulk "$RES/grax_write_http_update_unwind.json" \
  --isolation "$R15_LEDGER" --health "$R15_HEALTH" --out "$R15_HANDOFF"
fi

if (( ! RUN_R15_ONLY && ! RUN_R16_ONLY )); then
step "SUMMARY"
PRODUCER_ARGS=()
for report in \
  "$RES/full_grax_embedded_t1.json" "$RES/full_grax_embedded_t4.json" \
  "$RES/full_grax_embedded_t16.json" "$RES/full_grax_embedded_param.json" \
  "$RES/full_grax_embedded_cold.json" "$RES/full_grax_http_t1.json" \
  "$RES/full_grax_http_t4.json" "$RES/full_grax_http_t16.json" \
  "$RES/full_neo4j_bolt_cold.json" "$RES/full_neo4j_bolt_t1.json" \
  "$RES/full_neo4j_bolt_t4.json" "$RES/full_neo4j_bolt_t16.json" \
  "$RES/full_neo4j_bolt_literal.json" "$RES/grax_write_http.json" \
  "$RES/grax_write.json" "$RES/neo4j_write.json" "$RES/neo4j_write_update.json"; do
  PRODUCER_ARGS+=(--producer "$report")
done
python3 "$PY/assemble_report_artifact.py" assemble "${PRODUCER_ARGS[@]}" \
  --results-dir "$RES" --health "$R15_HEALTH" \
  --r15-validated "$RES/R15_validated_cells.json" --r15-handoff "$R15_HANDOFF" \
  --r16-validated-cells "$RES/R16_validated_cells.json" --r16-parity "$R16_PARITY" \
  --r16-isolation "$R16_LEDGER" --r16-handoff "$R16_HANDOFF" \
  --out "$REPORT_ARTIFACT"
python3 "$PY/summarize.py" \
  --artifact "$REPORT_ARTIFACT" \
  --json-out "$RES/report.json" \
  --markdown-out "$RES/REPORT.md" \
  --seal-out "$RES/report.seal.json"
echo
echo "results in $RES"
elif (( RUN_R15_ONLY )); then
  step "R15 COMPLETE"
  echo "R15 accepted evidence in $R15_HANDOFF"
else
  step "R16 COMPLETE"
  echo "R16 accepted evidence in $R16_HANDOFF"
fi
