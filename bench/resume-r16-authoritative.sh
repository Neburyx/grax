#!/usr/bin/env bash
# Continue only the untouched Bolt tail of the one attested R16 provenance failure.
set -euo pipefail
set +x

RECOVERY_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PRODUCER_ROOT=""
PRODUCER_COMMIT=""
RECOVERY_COMMIT=""
TRANSCRIPT=""
STORAGE_MEDIUM=""
INSTANCE_TYPE=""
while (( $# > 0 )); do
  case "$1" in
    --producer-root) PRODUCER_ROOT=${2:-}; shift 2 ;;
    --producer-commit) PRODUCER_COMMIT=${2:-}; shift 2 ;;
    --recovery-commit) RECOVERY_COMMIT=${2:-}; shift 2 ;;
    --transcript) TRANSCRIPT=${2:-}; shift 2 ;;
    --storage-medium) STORAGE_MEDIUM=${2:-}; shift 2 ;;
    --instance-type) INSTANCE_TYPE=${2:-}; shift 2 ;;
    *) echo "unknown R16 recovery argument: $1" >&2; exit 2 ;;
  esac
done

[[ "$PRODUCER_ROOT" == /* && -d "$PRODUCER_ROOT" ]] || {
  echo "producer-root must be an existing absolute directory" >&2; exit 2;
}
[[ "$PRODUCER_COMMIT" =~ ^[0-9a-f]{40}$ && "$RECOVERY_COMMIT" =~ ^[0-9a-f]{40}$ ]] || {
  echo "invalid R16 recovery commit" >&2; exit 2;
}
[[ "$TRANSCRIPT" == /* && ! -e "$TRANSCRIPT" && -d "$(dirname "$TRANSCRIPT")" ]] || {
  echo "transcript must be a new absolute path under an existing directory" >&2; exit 2;
}
for value in "$STORAGE_MEDIUM" "$INSTANCE_TYPE"; do
  [[ ${#value} -le 512 && "$value" =~ ^[A-Za-z0-9][A-Za-z0-9_.:/+@=,-]*$ ]] || {
    echo "invalid R16 recovery host label" >&2; exit 2;
  }
done
for path in "$PRODUCER_ROOT" "$RECOVERY_ROOT"; do
  case "$(python3 -c 'import os,sys; print(os.path.commonpath([os.path.realpath(sys.argv[1]),os.path.realpath(sys.argv[2])]))' "$path" "$TRANSCRIPT")" in
    "$path") echo "transcript must be outside both repositories" >&2; exit 2 ;;
  esac
done
for command in cargo python3 docker tee; do
  command -v "$command" >/dev/null || { echo "missing required command: $command" >&2; exit 1; }
done
python3 -c 'import neo4j' || { echo "missing Python neo4j driver" >&2; exit 1; }

PRODUCER_PY="$PRODUCER_ROOT/bench/py"
RECOVERY_PY="$RECOVERY_ROOT/bench/py"
RESULTS="$PRODUCER_ROOT/bench/results"
COMMON="$RESULTS/R15_common_provenance.json"
LEDGER="$RESULTS/R16_isolation.json"
LINEAGE="$RESULTS/R16_resume_lineage.json"
NEO4J_PROVENANCE="$RESULTS/R16_neo4j_provenance.json"

{
  echo "R16_RECOVERY_BEGIN producer_commit=$PRODUCER_COMMIT recovery_commit=$RECOVERY_COMMIT"
  RUST_TEST_THREADS=1 cargo run --manifest-path "$RECOVERY_ROOT/Cargo.toml" -p xtask -- gate all
  python3 "$RECOVERY_PY/r16_worktree.py" --repo-root "$RECOVERY_ROOT" \
    --expected-commit "$RECOVERY_COMMIT" >/dev/null
  echo "R16_RECOVERY_GATE_OK recovery_commit=$RECOVERY_COMMIT"

  export GRAXBENCH_NODES=10000000
  export GRAXBENCH_EPN=4
  export NEO4J_DATA="$PRODUCER_ROOT/data/neo4j"
  python3 "$RECOVERY_PY/r16_resume.py" \
    --producer-root "$PRODUCER_ROOT" --recovery-root "$RECOVERY_ROOT" \
    --producer-commit "$PRODUCER_COMMIT" --recovery-commit "$RECOVERY_COMMIT" \
    --storage-medium "$STORAGE_MEDIUM" --instance-type "$INSTANCE_TYPE" --out "$LINEAGE"
  echo "R16_RECOVERY_PREFLIGHT_OK producer_commit=$PRODUCER_COMMIT"

  python3 "$RECOVERY_PY/r16_neo4j_provenance.py" --common "$COMMON" \
    --out "$NEO4J_PROVENANCE"
  python3 - "$LINEAGE" "$NEO4J_PROVENANCE" <<'PY'
import hashlib,json,sys
lineage=json.load(open(sys.argv[1], encoding="utf-8"))
actual=hashlib.sha256(open(sys.argv[2], "rb").read()).hexdigest()
if actual != lineage["neo4j_provenance_preview_sha256"]:
    raise SystemExit("R16 Neo4j provenance changed after recovery preflight")
PY

  RUN_ID=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["run_id"])' "$COMMON")
  r16_event() {
    python3 "$PRODUCER_PY/r16_ledger.py" --ledger "$LEDGER" --run-id "$RUN_ID" --event "$1"
  }
  python3 "$PRODUCER_PY/run_bolt.py" --r16-write --r16-setup-only --ops 1000 --batch 1000
  r16_event anchors_created_bolt
  python3 "$PRODUCER_PY/run_bolt.py" --r16-write --r16-measure-only --ops 1000 --batch 1000 \
    --provenance "$NEO4J_PROVENANCE" --out "$RESULTS/R16_neo4j_bolt.json" >/dev/null
  r16_event mutation_bolt
  r16_event closed_bolt
  python3 "$PRODUCER_PY/run_bolt.py" --ops 1 --threads 1 --nodes 10000000 \
    --dialect neo4j_param --workloads point_lookup >/dev/null
  r16_event reopened_bolt
  python3 "$PRODUCER_PY/r16_capture.py" --engine bolt --run-id "$RUN_ID" --cell bolt \
    --out "$RESULTS/R16_neo4j_bolt_capture.json"
  r16_event captured_bolt
  docker stop graxbench-neo4j >/dev/null
  r16_event run_sealed
  python3 "$PRODUCER_PY/r16_isolation.py" --validate "$LEDGER"
  python3 "$PRODUCER_PY/r16_parity.py" \
    --embedded-capture "$RESULTS/R16_grax_embedded_capture.json" \
    --http-capture "$RESULTS/R16_grax_http_capture.json" \
    --bolt-capture "$RESULTS/R16_neo4j_bolt_capture.json" \
    --embedded-plan "$RESULTS/R16_grax_embedded_plan.json" \
    --http-plan "$RESULTS/R16_grax_http_plan.json" --isolation "$LEDGER" \
    --out "$RESULTS/R16_plan_and_parity.json"
  python3 "$PRODUCER_PY/r16_evidence.py" \
    --embedded-report "$RESULTS/R16_grax_embedded.json" \
    --http-report "$RESULTS/R16_grax_http.json" \
    --bolt-report "$RESULTS/R16_neo4j_bolt.json" --common "$COMMON" \
    --neo4j-provenance "$NEO4J_PROVENANCE" --isolation "$LEDGER" \
    --parity "$RESULTS/R16_plan_and_parity.json" --health "$RESULTS/R15_health.json" \
    --embedded-reload "$RESULTS/R16_embedded_reload.json" \
    --http-reload "$RESULTS/R16_http_reload.json" \
    --bolt-reload "$RESULTS/R16_bolt_reload.json" \
    --out "$RESULTS/R16_validated_cells.json"
  python3 "$PRODUCER_PY/r16_accept.py" \
    --validated-cells "$RESULTS/R16_validated_cells.json" \
    --parity "$RESULTS/R16_plan_and_parity.json" --isolation "$LEDGER" \
    --out "$RESULTS/R16_acceptance_handoff.json"
  echo "R16_RECOVERY_HARNESS_OK producer_commit=$PRODUCER_COMMIT"
  echo "R16_RECOVERY_COMPLETE producer_commit=$PRODUCER_COMMIT recovery_commit=$RECOVERY_COMMIT"
} 2>&1 | tee "$TRANSCRIPT"
