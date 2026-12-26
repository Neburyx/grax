#!/usr/bin/env bash
# tag-copy.sh TREE
# tag-copy.sh --main-hash
#
# Puts the paired driver, with the redb adapter, into a throwaway copy of the redb-final tree and
# prints the hash of the driver source both builds share. TREE is made as a detached worktree of the
# tag when it does not exist; otherwise it is an unpacked tag tree. Nothing is ever put on a branch.
# With --main-hash it copies nothing and prints the same hash for this tree, which must agree.
set -euo pipefail

arms=$(cd "$(dirname "$0")" && pwd)
bench=$(dirname "$arms")
tree=${1:?usage: tag-copy.sh TREE|--main-hash}
shared=(graxbench/src/bin/paired-driver.rs
    graxbench/src/paired/chain.rs
    graxbench/src/paired/chain_input.rs
    graxbench/src/paired/{mod,compaction,denominators,disk,drive,engine_log,engine_records,gate,identity,latency,lookup,memory,mix,observe,parity,quiesce,record,settings}.rs
    graxbench/src/paired/second/{mod,expected,interval}.rs
    graxbench/src/paired/space.rs
    graxbench/src/paired/fixture.rs
    graxbench/src/paired/fixture_store.rs
    graxbench/src/paired/reads.rs
    graxbench/src/paired/memory_series.rs
    graxbench/src/paired/scenario.rs
    graxbench/src/paired/read_phase.rs
    graxbench/src/paired/prepared.rs
    graxbench/src/paired/fixture_run.rs
    graxbench/src/paired/prefix.rs
    frozen-replay/{mapping,projection}.rs)

if command -v sha256sum >/dev/null; then hash=(sha256sum); else hash=(shasum -a 256); fi
driver_source() {
    echo "driver-source $(cd "$1" && cat "${shared[@]}" | "${hash[@]}" | cut -d' ' -f1)"
}
if [[ $tree == --main-hash ]]; then
    driver_source "$bench"
    exit
fi

if [[ ! -e $tree ]]; then
    git -C "$arms" worktree add --detach "$tree" redb-final
elif [[ -e $tree/.git ]] && git -C "$tree" symbolic-ref -q HEAD >/dev/null; then
    echo "tag-copy.sh: $tree is on a branch" >&2
    exit 1
fi
[[ -f $tree/bench/graxbench/Cargo.toml ]] || { echo "tag-copy.sh: $tree is not a Grax tree" >&2; exit 1; }

mkdir -p "$tree/bench/graxbench/src/bin" "$tree/bench/graxbench/src/paired/second" \
    "$tree/bench/paired-arms" "$tree/bench/frozen-replay"
for file in "${shared[@]}"; do
    cp "$bench/$file" "$tree/bench/$file"
done
cp "$arms/arm_tag.rs" "$tree/bench/paired-arms/arm.rs"
cp "$arms/survivor_arm.rs" "$tree/bench/paired-arms/survivor_arm.rs"
# The one change to the tag's own sources: the test-only call that skips edge ids. A tree that
# already has it is left as it is.
change=$arms/survivor_tag.patch
patch -d "$tree" -p1 -R -f -s --dry-run <"$change" >/dev/null 2>&1 || patch -d "$tree" -p1 -f -s <"$change"
echo "tag-patch $("${hash[@]}" <"$change" | cut -d' ' -f1)"
cp "$arms/series_arm_tag.rs" "$tree/bench/paired-arms/series_arm.rs"
cp "$arms/prepared_arm_tag.rs" "$tree/bench/paired-arms/prepared_arm.rs"

# The shared replay needs the workload crate, which the tag's harness does not depend on. The copy's
# lock gains its packages, with the hash crate at this tree's version.
manifest=$tree/bench/graxbench/Cargo.toml
if ! grep -q '^rocksdb-spike-workload' "$manifest"; then
    awk '{ print }
        $0 == "[dependencies]" {
            print "rocksdb-spike-workload = { path = \"../../spikes/rocksdb-spike/workload\" }"
        }' "$manifest" >"$manifest.new"
    mv "$manifest.new" "$manifest"
    version=$(awk '$0 == "name = \"sha2\"" { getline; gsub(/version = |"/, ""); print }' \
        "$bench/../Cargo.lock")
    (cd "$tree" && cargo metadata --format-version 1 >/dev/null &&
        cargo update -q -p sha2 --precise "$version")
fi

driver_source "$tree/bench"
