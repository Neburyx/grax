#!/usr/bin/env bash
# Core-P6B-R06's dedicated closure command -- the real "R06 gate" this sub-slice's own text
# refers to (never the ordinary `cargo xtask gate`, which the mandated test is deliberately
# `#[ignore]`d out of). Provisions an isolated, harness-owned Neo4j, runs the exact ignored
# differential test once, and tears everything down deterministically on success, failure, or
# interruption alike.
#
# Set PHASE6B_DIFF_RECORD=1 to (re)generate the committed evidence record and findings-doc
# section from a fresh real run; omit it (the default) to only validate the current real engines'
# behavior against what's already committed.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

NAME=graxbench-neo4j-phase6b-diff
DATA="$(mktemp -d)"

cleanup() {
  # Best-effort teardown: a cleanup failure never masks the test's own result (which has already
  # been determined by the time this runs), but it must not be silent either -- round-1 review
  # finding: `docker rm -f ... || true` swallowed a genuine teardown failure unconditionally,
  # which could leave a stray container with no visible trace. Round-2 review finding: the
  # warning was previously conditioned on a SECOND `docker inspect` call, which itself silently
  # swallows the case where that check also fails (e.g. the daemon just became unavailable) --
  # the warning is now unconditional on the `docker rm -f` failure alone.
  if ! docker rm -f "$NAME" >/dev/null 2>&1; then
    echo "warning: failed to remove container $NAME -- it may still exist" >&2
  fi
  rm -rf "$DATA"
}
trap cleanup EXIT
# Round-2 review finding: attaching `cleanup` directly to INT/TERM ran the trap but did not
# itself terminate the shell, so a signal delivered directly to this process could run cleanup
# and then fall through to continue execution. `exit` here terminates the script (which in turn
# still fires the EXIT trap above, so cleanup still runs exactly once) rather than merely
# handling the signal and continuing.
trap 'exit 130' INT
trap 'exit 143' TERM

# Sized for a two-node probe, not the 10M-node benchmark sweep -- neo4j-up.sh's own defaults
# (16 CPUs, 12g memory) can exceed a small/shared host's real resources.
NAME="$NAME" DATA="$DATA" MEM="${MEM:-2g}" CPUS="${CPUS:-2}" PAGECACHE="${PAGECACHE:-512m}" \
  HEAP="${HEAP:-512m}" bash "$ROOT/neo4j/neo4j-up.sh"

reported="$(docker exec "$NAME" cypher-shell -u neo4j -p graxbench123 --format plain \
  "CALL dbms.components() YIELD versions, edition RETURN versions[0], edition" 2>/dev/null | tail -n1)"
case "$reported" in
  *5.26*community*|*5.26*Community*) ;;
  *)
    echo "expected Neo4j 5.26 community, got: ${reported:-<no response>}" >&2
    exit 1
    ;;
esac

# Round-1 review finding: silently falling back to "unknown" on a `docker inspect` failure would
# let record mode publish evidence with unsubstantiated provenance. `set -e` already aborts this
# script if the command itself fails; the empty-value check below additionally catches a command
# that exits 0 but reports nothing (should not happen, but must not be trusted silently either).
export PHASE6B_DIFF_NEO4J_IMAGE_REFERENCE="neo4j:5.26-community"
PHASE6B_DIFF_NEO4J_IMAGE_DIGEST="$(docker inspect "$NAME" --format '{{.Image}}')"
if [ -z "$PHASE6B_DIFF_NEO4J_IMAGE_DIGEST" ]; then
  echo "docker inspect returned an empty image digest for $NAME" >&2
  exit 1
fi
export PHASE6B_DIFF_NEO4J_IMAGE_DIGEST

cargo test --release \
  --manifest-path "$ROOT/graxbench/Cargo.toml" \
  --test phase6b_diff \
  'phase6b_diff::unbound_create_vs_neo4j' \
  -- --exact --ignored --nocapture
