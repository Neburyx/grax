#!/usr/bin/env bash
# tag-check.sh TREE
#
# Type-checks the shared replay source on the redb-final build and runs nothing from it. TREE is an
# absolute path to a throwaway copy of the tag: made as a detached worktree when it does not exist,
# otherwise a detached worktree at the tag or an unpacked tag tree. Nothing is put on a branch.
# CARGO_TARGET_DIR must name a build folder of the copy's own. Prints the hash of the shared source
# here and in the copy, and fails if they differ.
#
# Afterwards remove both: `git worktree remove --force TREE` (an unpacked tree: delete the folder),
# then delete the folder named by CARGO_TARGET_DIR.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
tree=${1:?usage: tag-check.sh TREE}
: "${CARGO_TARGET_DIR:?name a build folder for the tag copy}"
[[ $tree == /* ]] || { echo "tag-check.sh: $tree is not an absolute path" >&2; exit 1; }
shared=(projection.rs mapping.rs observe.rs)

if command -v sha256sum >/dev/null; then hash=(sha256sum); else hash=(shasum -a 256); fi
source_hash() { (cd "$1" && cat "${shared[@]}" | "${hash[@]}" | cut -d' ' -f1); }

if [[ ! -e $tree ]]; then
    git -C "$here" worktree add --detach "$tree" redb-final
elif [[ -e $tree/.git ]]; then
    if git -C "$tree" symbolic-ref -q HEAD >/dev/null; then
        echo "tag-check.sh: $tree is on a branch" >&2
        exit 1
    fi
    tag=$(git -C "$here" rev-parse --verify 'redb-final^{commit}')
    if [[ $(git -C "$tree" rev-parse --verify HEAD) != "$tag" ]]; then
        echo "tag-check.sh: $tree is not at redb-final" >&2
        exit 1
    fi
fi
storage=$tree/crates/grax-storage
[[ -f $storage/Cargo.toml ]] || { echo "tag-check.sh: $tree is not a Grax tree" >&2; exit 1; }
# Only the tag's build selects this engine by default.
grep -qxF 'default = ["backend-redb"]' "$storage/Cargo.toml" ||
    { echo "tag-check.sh: $tree is not the redb-final build" >&2; exit 1; }

mkdir -p "$tree/bench/frozen-replay"
for file in "${shared[@]}"; do
    cp "$here/$file" "$tree/bench/frozen-replay/$file"
done

{
    echo '#![forbid(unsafe_code)]'
    for file in "${shared[@]}"; do
        printf '#[path = "../../../bench/frozen-replay/%s"]\n#[allow(dead_code)]\nmod %s;\n' \
            "$file" "${file%.rs}"
    done
} >"$storage/tests/frozen_replay_check.rs"

if ! grep -q '^rocksdb-spike-workload' "$storage/Cargo.toml"; then
    awk '{ print }
        $0 == "[dev-dependencies]" {
            print "rocksdb-spike-workload = { path = \"../../spikes/rocksdb-spike/workload\" }"
        }' "$storage/Cargo.toml" >"$storage/Cargo.toml.new"
    mv "$storage/Cargo.toml.new" "$storage/Cargo.toml"
fi

# The copy's lock gains the workload crate's packages, with the hash crate at this tree's version.
version=$(awk '$0 == "name = \"sha2\"" { getline; gsub(/version = |"/, ""); print }' \
    "$here/../../Cargo.lock")
cd "$tree"
cargo metadata --format-version 1 >/dev/null
cargo update -p sha2 --precise "$version"
cargo check --locked -p grax-storage --test frozen_replay_check

ours=$(source_hash "$here")
copied=$(source_hash "$tree/bench/frozen-replay")
echo "shared-source here $ours"
echo "shared-source copy $copied"
[[ $ours == "$copied" ]] || { echo "tag-check.sh: the shared source differs" >&2; exit 1; }
