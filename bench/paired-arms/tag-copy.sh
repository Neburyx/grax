#!/usr/bin/env bash
# tag-copy.sh TREE
# tag-copy.sh --main-hash
#
# Puts the paired driver, with the redb adapter, into a throwaway copy of the redb-final tree and
# prints a hash of the copy's lock file, one hash over the three redb adapters, a hash of the
# change made to the tag's own sources and, last, the hash of the driver source both builds share.
# TREE must not exist: it is made here as a detached worktree of the tag, so it holds nothing but
# the tag's files and what this writes. One that exists is refused and left as it is. Nothing is ever put on a branch. With --main-hash it copies
# nothing and prints the driver source's hash for this tree, which must agree.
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
# Each digest is assigned before it is printed, so that a file that cannot be read ends this.
driver_source() {
    local digest
    digest=$(cd "$1" && cat "${shared[@]}" | "${hash[@]}" | cut -d' ' -f1)
    echo "driver-source $digest"
}
if [[ $tree == --main-hash ]]; then
    driver_source "$bench"
    exit
fi

if [[ -e $tree || -L $tree ]]; then
    echo "tag-copy.sh: $tree exists; a copy is made only where there is nothing" >&2
    exit 1
fi
# The adapters, as each is named here and in the copy.
adapters=(arm series_arm prepared_arm)
tagged=$(git -C "$arms" rev-parse --verify 'refs/tags/redb-final^{commit}')
git -C "$arms" worktree add --detach "$tree" "$tagged"

mkdir -p "$tree/bench/graxbench/src/bin" "$tree/bench/graxbench/src/paired/second" \
    "$tree/bench/paired-arms" "$tree/bench/frozen-replay"
for file in "${shared[@]}"; do
    cp "$bench/$file" "$tree/bench/$file"
done
for file in "${adapters[@]}"; do
    cp "$arms/${file}_tag.rs" "$tree/bench/paired-arms/$file.rs"
done
cp "$arms/survivor_arm.rs" "$tree/bench/paired-arms/survivor_arm.rs"
# The one change to the tag's own sources: the test-only call that skips edge ids.
change=$arms/survivor_tag.patch
patch -d "$tree" -p1 -f -s <"$change"

# The shared replay needs the workload crate, which the tag's harness does not depend on. The copy's
# lock gains its packages, with the hash crate at this tree's version.
manifest=$tree/bench/graxbench/Cargo.toml
awk '{ print }
    $0 == "[dependencies]" {
        print "rocksdb-spike-workload = { path = \"../../spikes/rocksdb-spike/workload\" }"
    }' "$manifest" >"$manifest.new"
mv "$manifest.new" "$manifest"
version=$(awk '$0 == "name = \"sha2\"" { getline; gsub(/version = |"/, ""); print }' \
    "$bench/../Cargo.lock")
(cd "$tree" && cargo metadata --format-version 1 >/dev/null &&
    cargo update -q -p sha2 --precise "$version")

lock=$("${hash[@]}" <"$tree/Cargo.lock" | cut -d' ' -f1)
adapted=$(cd "$tree/bench/paired-arms" && cat "${adapters[@]/%/.rs}" | "${hash[@]}" | cut -d' ' -f1)
patched=$("${hash[@]}" <"$change" | cut -d' ' -f1)
echo "lock $lock"
echo "adapters $adapted"
echo "tag-patch $patched"
driver_source "$tree/bench"
