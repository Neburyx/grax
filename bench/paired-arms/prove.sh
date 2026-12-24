#!/usr/bin/env bash
# prove.sh LAUNCHER DRIVER rocksdb|redb WORK_FOLDER
#
# For one built driver, without and with the sync filter, under `strace -f` of all calls: the run
# survives, stores the same rows in a store of its engine's shape, has every thread filtered, takes
# no route to disk but the listed sync calls, and (RocksDB) flushed and compacted on its own. It
# prints a hash of the rows, for comparing builds, and RocksDB's flushes and compactions by reason.
# The filter's own answers are not checked here: bench/syncshim/test.sh does that. Linux only; needs strace. Its output
# holds no timing, and the stores, traces and engine logs it makes are removed.
set -uo pipefail
export LC_ALL=C

usage="usage: prove.sh LAUNCHER DRIVER rocksdb|redb WORK_FOLDER"
launcher=${1:?$usage}
driver=${2:?$usage}
arm=${3:?$usage}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "${4:?$usage}" || exit 1
work=$(mktemp -d "$4/proof.XXXXXX") || exit 1
trap 'rm -rf "$work"' EXIT
failures=0

# Small buffers and enough data for the engine to flush and compact by itself.
cache=16777216 groups=200 per_group=100 payload=200
rows_expected=$((groups * 2 * per_group))

check() {
    local what=$1
    shift
    if "$@"; then
        echo "pass: $what"
    else
        echo "FAIL: $what"
        failures=$((failures + 1))
    fi
}

# Every one of the three points reports at least `least` threads, all of them (or none) filtered.
threads() {
    awk -v all="$2" -v least="$3" '$1 == "threads" { points++
                      if ($3 != "total" || $4 < least || $6 != (all ? $4 : 0)) bad = 1 }
                    END { exit !(points == 3 && !bad) }' "$1"
}

# The engine started a flush, and a compaction, for a reason of its own.
logged() {
    find "$1" -type f -name 'LOG*' -exec cat {} + | grep -E -- "$2" >/dev/null
}

# A RocksDB store is a folder with a CURRENT file; a redb store is one file.
shaped() {
    if [[ $arm == rocksdb ]]; then [[ -f $1/CURRENT ]]; else [[ -f $1 ]]; fi
}

# How many flushes and compactions the engine's logs report, by reason.
reasons() {
    local event
    for event in flush compaction; do
        find "$1" -type f -name 'LOG*' -exec cat {} + |
            grep "\"event\": \"${event}_started\"" |
            grep -o "\"${event}_reason\": \"[^\"]*\"" |
            sort | uniq -c |
            awk -v mode="$2" '{ count = $1; $1 = ""; gsub(/"/, ""); print mode ":" $0, count }'
    done
}

# RocksDB runs background threads of its own.
least_threads=1
[[ $arm == rocksdb ]] && least_threads=2

for mode in plain filtered; do
    command=("$driver" exercise "$work/$mode-store" "$cache" "$groups" "$per_group" "$payload")
    [[ $mode == filtered ]] && command=("$launcher" --report "$work/report" -- "${command[@]}")
    timeout -k 10 1800 strace -f -qq -o "$work/$mode.trace" "${command[@]}" \
        </dev/null >"$work/$mode.rows" 2>"$work/$mode.err"
    status=$?
    check "$mode: the run survives" test "$status" -eq 0
    [[ $status -eq 0 ]] || tail -n 5 "$work/$mode.err"
    check "$mode: every node and edge is read back" \
        grep -qx "counts nodes $rows_expected edges $rows_expected" "$work/$mode.rows"
    check "$mode: it is the $arm build" grep -qx "arm $arm" "$work/$mode.err"
    check "$mode: the store is a $arm store" shaped "$work/$mode-store"
    check "$mode: thread modes" \
        threads "$work/$mode.err" "$([[ $mode == filtered ]] && echo 1 || echo 0)" "$least_threads"
    grep '^threads' "$work/$mode.err"
    check "$mode: no route to disk but the listed sync calls" \
        awk -f "$here/check-trace.awk" "$work/$mode.trace"
    if [[ $arm == rocksdb ]]; then
        check "$mode: a flush of the engine's own" \
            logged "$work/$mode-store" '"event": "flush_started".*"flush_reason": "Write Buffer'
        check "$mode: a compaction of the engine's own" \
            logged "$work/$mode-store" '"event": "compaction_started".*"compaction_reason": "Level'
        reasons "$work/$mode-store" "$mode"
    fi
done

check "the launcher installed its filter" grep -q '^syncfilter 1 seccomp_filters ' "$work/report"
check "the same rows with and without the filter" cmp "$work/plain.rows" "$work/filtered.rows"
echo "rows $arm $(sha256sum "$work/filtered.rows" | cut -d' ' -f1)"

echo "failures: $failures"
[[ $failures -eq 0 ]]
