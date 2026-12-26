#!/usr/bin/env bash
# What tag-copy.sh makes, what it prints and what it refuses. It needs this repository, with the
# tag, and makes its trees in a folder of its own, which it removes. No branch is made.
set -uo pipefail
export LC_ALL=C

arms=$(cd "$(dirname "$0")" && pwd)
bench=$(dirname "$arms")
script=$arms/tag-copy.sh
work=$(mktemp -d) || exit 1
work=$(cd "${work:?}" && pwd -P) || exit 1
tree=$work/tree
trap 'for made in "${tree:?}" "${work:?}/gone-lock" "${work:?}/gone-adapter"; do
    git -C "$arms" worktree remove --force "$made" >/dev/null 2>&1
done
rm -rf "${work:?}"' EXIT
failures=0
if command -v sha256sum >/dev/null; then hash=(sha256sum); else hash=(shasum -a 256); fi

check() { # what, command
    local what=$1
    shift
    if "$@"; then
        echo "pass: $what"
    else
        echo "FAIL: $what"
        failures=$((failures + 1))
    fi
}

digest() { # files
    cat "$@" | "${hash[@]}" | cut -d' ' -f1
}
printed() { # name
    awk -v name="$1" '$1 == name { print $2 }' "$work/out"
}
# The driver's sources, listed here and not read from the script.
sources=("$bench"/graxbench/src/bin/paired-driver.rs
    "$bench"/graxbench/src/paired/{chain,chain_input}.rs
    "$bench"/graxbench/src/paired/{mod,compaction,denominators,disk,drive,engine_log}.rs
    "$bench"/graxbench/src/paired/{engine_records,gate,identity,latency,lookup,memory,mix}.rs
    "$bench"/graxbench/src/paired/{observe,parity,quiesce,record,settings}.rs
    "$bench"/graxbench/src/paired/second/{mod,expected,interval}.rs
    "$bench"/graxbench/src/paired/{space,fixture,fixture_store,reads,memory_series,scenario}.rs
    "$bench"/graxbench/src/paired/{read_phase,prepared,fixture_run,prefix}.rs
    "$bench"/frozen-replay/{mapping,projection}.rs)
source_hash=$(digest "${sources[@]}") || exit 1

bash "$script" "$tree" >"$work/out" 2>"$work/err"
made=$?
check "a tree that is not there is made" test "$made" -eq 0
# The checks after this one say little when it failed; why it did is here.
[[ $made -eq 0 ]] || { echo "tag-copy.sh ended with $made:" && tail -n 20 "$work/err"; }
tagged=$(git -C "$arms" for-each-ref --format='%(*objectname)' refs/tags/redb-final)
check "at the commit the tag names" test "$(git -C "$tree" rev-parse HEAD)" = "$tagged"
change=$arms/survivor_tag.patch
changed=$(git -C "$tree" status --porcelain --untracked-files=all -- . ':!bench' ':!Cargo.lock')
check "with nothing changed outside the harness and the lock but what the patch names" test \
    "$(awk '{ print $2 }' <<<"$changed")" = "$(awk '$1 == "+++" && $2 !~ /^b\/bench\// { print substr($2, 3) }' "$change" | sort)"
check "and those changed as the patch has them" \
    patch -d "$tree" -p1 -R -f -s --dry-run -i "$change"
check "the patch's hash" test "$(printed tag-patch)" = "$("${hash[@]}" <"$change" | cut -d' ' -f1)"
check "the call that skips edge ids, as this tree has it" \
    cmp "$arms/survivor_arm.rs" "$tree/bench/paired-arms/survivor_arm.rs"
check "its lock holds the workload" grep -q 'name = "rocksdb-spike-workload"' "$tree/Cargo.lock"
check "the lock's hash" test "$(printed lock)" = "$("${hash[@]}" "$tree/Cargo.lock" | cut -d' ' -f1)"
check "the adapters' hash" test "$(printed adapters)" = \
    "$(digest "$arms/arm_tag.rs" "$arms/series_arm_tag.rs" "$arms/prepared_arm_tag.rs")"
check "the driver source's hash" test "$(printed driver-source)" = "$source_hash"
check "and this tree's" test "$(bash "$script" --main-hash)" = "driver-source $source_hash"

refused() { # destination
    local said
    ! said=$(bash "$script" "$1" 2>&1) && grep -q ' exists; ' <<<"$said"
}
# A tree made before, with a file of it that is another name for one outside.
echo kept >"$work/outside"
ln -f "$work/outside" "${tree:?}/bench/paired-arms/arm.rs"
check "a tree made before is refused" refused "$tree"
check "and nothing is written through it" test "$(cat "$work/outside")" = kept
mkdir "$work/empty" && touch "$work/file" && ln -s "$work/nowhere" "$work/link"
check "an empty folder" refused "$work/empty"
check "which stays empty" test -z "$(ls -A "$work/empty")"
check "a file" refused "$work/file"
check "a link to nothing" refused "$work/link"
check "which leads nowhere still" test ! -e "$work/nowhere"

# A cargo that takes away a file the hashes are of.
mkdir "$work/stub"
printf '#!/bin/sh\nrm -f -- "${GONE:?}"\n' >"$work/stub/cargo"
chmod +x "$work/stub/cargo"
missing() { # tree, file of it
    ! GONE=$2 PATH=$work/stub:$PATH bash "$script" "$work/$1" >"$work/out" 2>/dev/null &&
        ! grep -q -e '^lock ' -e '^adapters ' "$work/out"
}
check "no lock file, no hashes" missing gone-lock Cargo.lock
check "no adapter, no hashes" missing gone-adapter bench/paired-arms/series_arm.rs

echo "failures: $failures"
[[ $failures -eq 0 ]]
