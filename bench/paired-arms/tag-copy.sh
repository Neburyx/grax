#!/usr/bin/env bash
# tag-copy.sh TREE
#
# Puts the paired driver, with the redb adapter, into a throwaway copy of the redb-final tree and
# prints the hash of the driver source both builds share. TREE is made as a detached worktree of the
# tag when it does not exist; otherwise it is an unpacked tag tree. Nothing is ever put on a branch.
set -euo pipefail

arms=$(cd "$(dirname "$0")" && pwd)
bench=$(dirname "$arms")
tree=${1:?usage: tag-copy.sh TREE}
shared=(graxbench/src/bin/paired-driver.rs graxbench/src/paired/mod.rs)

if [[ ! -e $tree ]]; then
    git -C "$arms" worktree add --detach "$tree" redb-final
elif [[ -e $tree/.git ]] && git -C "$tree" symbolic-ref -q HEAD >/dev/null; then
    echo "tag-copy.sh: $tree is on a branch" >&2
    exit 1
fi
[[ -f $tree/bench/graxbench/Cargo.toml ]] || { echo "tag-copy.sh: $tree is not a Grax tree" >&2; exit 1; }

mkdir -p "$tree/bench/graxbench/src/bin" "$tree/bench/graxbench/src/paired" "$tree/bench/paired-arms"
for file in "${shared[@]}"; do
    cp "$bench/$file" "$tree/bench/$file"
done
cp "$arms/arm_tag.rs" "$tree/bench/paired-arms/arm.rs"

if command -v sha256sum >/dev/null; then hash=(sha256sum); else hash=(shasum -a 256); fi
echo "driver-source $(cd "$tree/bench" && cat "${shared[@]}" | "${hash[@]}" | cut -d' ' -f1)"
