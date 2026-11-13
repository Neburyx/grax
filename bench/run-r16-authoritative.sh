#!/usr/bin/env bash
# Run the exact R16 authoritative gate and benchmark on one qualified Linux host.
set -euo pipefail
set +x

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXPECTED_COMMIT=""
TRANSCRIPT=""
STORAGE_MEDIUM=""
INSTANCE_TYPE=""
while (( $# > 0 )); do
  case "$1" in
    --expected-commit) EXPECTED_COMMIT=${2:-}; shift 2 ;;
    --transcript) TRANSCRIPT=${2:-}; shift 2 ;;
    --storage-medium) STORAGE_MEDIUM=${2:-}; shift 2 ;;
    --instance-type) INSTANCE_TYPE=${2:-}; shift 2 ;;
    *) echo "unknown R16 authoritative argument: $1" >&2; exit 2 ;;
  esac
done

[[ "$EXPECTED_COMMIT" =~ ^[0-9a-f]{40}$ ]] || { echo "invalid expected commit" >&2; exit 2; }
[[ "$STORAGE_MEDIUM" =~ ^[A-Za-z0-9][A-Za-z0-9_.:/+@=,-]{0,511}$ ]] || {
  echo "invalid storage-medium label" >&2; exit 2;
}
[[ "$INSTANCE_TYPE" =~ ^[A-Za-z0-9][A-Za-z0-9_.:/+@=,-]{0,511}$ ]] || {
  echo "invalid instance-type label" >&2; exit 2;
}
[[ "$TRANSCRIPT" == /* && ! -e "$TRANSCRIPT" && -d "$(dirname "$TRANSCRIPT")" ]] || {
  echo "transcript must be a new absolute path under an existing directory" >&2; exit 2;
}
case "$(python3 -c 'import os,sys; print(os.path.commonpath([os.path.realpath(sys.argv[1]),os.path.realpath(sys.argv[2])]))' "$ROOT" "$TRANSCRIPT")" in
  "$ROOT") echo "transcript must be outside the repository" >&2; exit 2 ;;
esac
[[ "$(uname -s)" == Linux && -r /proc/meminfo && -r /sys/fs/cgroup/cgroup.controllers ]] || {
  echo "R16 authoritative run requires Linux with cgroup v2" >&2; exit 1;
}
for command in cargo rustc python3 docker systemd-run findmnt curl setsid tee; do
  command -v "$command" >/dev/null || { echo "missing required command: $command" >&2; exit 1; }
done
python3 -c 'import neo4j' || { echo "missing Python neo4j driver" >&2; exit 1; }
docker info >/dev/null || { echo "Docker daemon is unavailable" >&2; exit 1; }
(( $(getconf _NPROCESSORS_ONLN) >= 16 )) || { echo "R16 host needs at least 16 CPUs" >&2; exit 1; }
MEM_KIB=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
[[ "$MEM_KIB" =~ ^[0-9]+$ ]] && (( MEM_KIB >= 16 * 1024 * 1024 )) || {
  echo "R16 host needs at least 16 GiB RAM" >&2; exit 1;
}
python3 "$ROOT/bench/py/r16_worktree.py" --repo-root "$ROOT" \
  --expected-commit "$EXPECTED_COMMIT" >/dev/null

{
  echo "R16_AUTHORITATIVE_BEGIN commit=$EXPECTED_COMMIT"
  cargo run --manifest-path "$ROOT/Cargo.toml" -p xtask -- gate all
  python3 "$ROOT/bench/py/r16_worktree.py" --repo-root "$ROOT" \
    --expected-commit "$EXPECTED_COMMIT" >/dev/null
  echo "R16_GATE_OK commit=$EXPECTED_COMMIT"
  env NODES=10000000 EPN=4 BATCH=10000 OPS=2000 THREADS="1 4 16" \
    MEM=12G CPUS=16 CEIL=11264 CACHE=4096 NEO4J_MEM=12g \
    GRAX_TUNED_EDGE_BATCH=1000000 CARGO_CWD="$ROOT" \
    GRAX_BENCH_DEDICATED_HOST=1 GRAX_BENCH_STORAGE_MEDIUM="$STORAGE_MEDIUM" \
    GRAX_BENCH_INSTANCE_TYPE="$INSTANCE_TYPE" bash "$ROOT/bench/run-all.sh" --r16-only
  echo "R16_HARNESS_OK commit=$EXPECTED_COMMIT"
  python3 "$ROOT/bench/py/r16_worktree.py" --repo-root "$ROOT" \
    --expected-commit "$EXPECTED_COMMIT" >/dev/null
  echo "R16_AUTHORITATIVE_COMPLETE commit=$EXPECTED_COMMIT"
} 2>&1 | tee "$TRANSCRIPT"
