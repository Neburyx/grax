#!/usr/bin/env bash
# prove.sh LAUNCHER DRIVER rocksdb|redb WORK_FOLDER
#
# For one built driver, without and with the sync filter, under `strace -f` of all calls: the run
# survives, stores the same rows in a store of its engine's shape, has every thread filtered, takes
# no route to disk but the listed sync calls, and (RocksDB) flushed and compacted on its own. It
# prints a hash of the rows, for comparing builds, and RocksDB's flushes and compactions by reason.
# The filter's own answers are not checked here: bench/syncshim/test.sh does that. Linux only; needs strace. Its output
# holds no timing, and the stores, traces and engine logs it makes are removed.
#
# When every check has passed, and only then, it writes WORK_FOLDER/filter-proof-ARM.json: the proof
# that `measure` asks of a filtered run, for this driver, this launcher and this machine. That file
# must not exist when it starts.
set -uo pipefail
export LC_ALL=C

usage="usage: prove.sh LAUNCHER DRIVER rocksdb|redb WORK_FOLDER"
launcher=${1:?$usage}
driver=${2:?$usage}
arm=${3:?$usage}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "${4:?$usage}" || exit 1
proof=$4/filter-proof-$arm.json
[[ ! -e $proof ]] || { echo "prove.sh: $proof: exists" >&2; exit 1; }
work=$(mktemp -d "$4/proof.XXXXXX") || exit 1
trap 'rm -rf "$work"' EXIT
failures=0

file_hash() { sha256sum "$1" | cut -d' ' -f1; }

# As the driver names a machine: a hash of /etc/machine-id under its own first line, refused where
# the id identifies nothing. The id itself is kept nowhere.
machine_hash() {
    local id
    id=$(cat /etc/machine-id) || return 1
    id=${id#"${id%%[![:space:]]*}"}
    id=${id%"${id##*[![:space:]]}"}
    [[ ! $id =~ ^[0-]*$ && $id != uninitialized ]] || return 1
    printf 'grax paired machine\n%s' "$id" | sha256sum | cut -d' ' -f1
}

# Taken before the programs run, and held to them after.
driver_hash=$(file_hash "$driver") || exit 1
launcher_hash=$(file_hash "$launcher") || exit 1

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

# The run that a measurement is made of: `check` under the filter, which tells of its end, waits to
# be told to go on and publishes its record. Its store and its record are its own.
cell="{\"name\":\"proof\",\"warm\":false,\"disk_waits\":false,
  \"settings\":{\"store_cache_bytes\":$cache,\"total_ceiling_bytes\":1073741824,
   \"write_buffer_percent\":25,\"log_flush_trigger_bytes\":536870912},
  \"input\":{\"profile\":\"tuning\",\"payload\":\"one_property\",\"edges\":2000,
   \"nodes_per_commit\":10,\"edges_per_commit\":20,\"loaded\":1000},
  \"phases\":[{\"kind\":\"apply\",\"write_path\":\"ordinary\",\"edges_per_commit\":20,\"end\":2000}]}"
cat >"$work/run.json" <<END
{"scope":"proof","repetition":0,"session":"proof","binary_sha256":"",
 "cell":$cell,
 "supplied":{"record":"$work/record","engine_log":"$work/check-engine-log",
  "base_check":"$work/base-check",
  "launcher":{"report":"$work/check-report","sha256":"$launcher_hash"}}}
END
under_filter=("$launcher" --report "$work/check-report" -- "$driver" check)
under_filter+=("$work/check-store" "$work/run.json" "$work/expected.json")
"$driver" load "$work/check-store" "$work/run.json" 2>"$work/check.err" &&
    "$driver" expect "$work/run.json" >"$work/expected.json" 2>>"$work/check.err" &&
    "$driver" verify "$work/check-store" "$work/run.json" "$work/expected.json" \
        >"$work/base-check" 2>>"$work/check.err"
check "check: a base and its expectations are made, and the base checked" test $? -eq 0
cp -R "$work/check-store" "$work/unanswered-store"
echo continue | timeout -k 10 1800 strace -f -qq -o "$work/check.trace" "${under_filter[@]}" \
    >"$work/check.out" 2>>"$work/check.err"
status=$?
check "check: the run survives the filter" test "$status" -eq 0
[[ $status -eq 0 ]] || tail -n 5 "$work/check.err"
check "check: it tells of its end" grep -qx ended "$work/check.out"
check "check: it publishes its record, under the filter" \
    grep -q '"filter":{"installed":true' "$work/record"
check "check: nothing unfinished is left" test ! -e "$work/record.part"
if [[ $arm == rocksdb ]]; then
    check "check: it keeps a copy of the engine's log" test -s "$work/check-engine-log"
fi
check "check: no route to disk but the listed sync calls" \
    awk -f "$here/check-trace.awk" "$work/check.trace"
# The launcher and the driver each refuse to write over a file of the run before.
rm -f "$work/record" "$work/check-report" "$work/check-engine-log"
under_filter[6]=$work/unanswered-store
timeout -k 10 1800 "${under_filter[@]}" </dev/null >"$work/check.out" 2>"$work/check.err"
check "check: a run that is not told to go on fails" test $? -ne 0
check "check: it had told of its end" grep -qx ended "$work/check.out"
check "check: and failed for want of the answer" \
    grep -q 'the runner did not say to go on' "$work/check.err"
check "check: and publishes nothing" test ! -e "$work/record"

check "the launcher installed its filter" grep -q '^syncfilter 1 seccomp_filters ' "$work/report"
check "the same rows with and without the filter" cmp "$work/plain.rows" "$work/filtered.rows"
echo "rows $arm $(sha256sum "$work/filtered.rows" | cut -d' ' -f1)"

check "the programs are those hashed at the start" \
    test "$(file_hash "$driver") $(file_hash "$launcher")" = "$driver_hash $launcher_hash"

# The entry is written aside and shown to the driver before it is put in place. `measure` is asked
# for a run that has no base check and no store: with a proof it takes, it goes on to refuse for the
# base check; it opens no store and takes no figure either way.
admits() { # proofs file, what the refusal must say
    rm -f "$work/admit-report"
    cat >"$work/admit.json" <<END
{"scope":"proof","repetition":0,"session":"proof","binary_sha256":"$driver_hash",
 "cell":$cell,
 "supplied":{"launcher":{"report":"$work/admit-report","sha256":"$launcher_hash"}}}
END
    cat >"$work/go-ahead.json" <<END
{"scope":"proof","cells":[$cell],"repetitions":1,"binary_sha256":{"$arm":"$driver_hash"},
 "expected_minutes":1,"disk_bytes":1,"stop_conditions":["none: nothing is run"]}
END
    timeout -k 10 1800 "$launcher" --report "$work/admit-report" -- "$driver" measure \
        "$work/no-store" "$work/admit.json" "$work/expected.json" "$work/go-ahead.json" "$1" \
        </dev/null >"$work/admit.out" 2>&1
    [[ $? -ne 0 && ! -e $work/no-store ]] && grep -q -- "$2" "$work/admit.out"
}

if [[ $failures -eq 0 ]]; then
    if machine=$(machine_hash); then
        entry() { # machine
            printf '[{"arm":"%s","binary_sha256":"%s","launcher_sha256":"%s","machine":"%s"}]\n' \
                "$arm" "$driver_hash" "$launcher_hash" "$1"
        }
        entry "$machine" >"$work/entry.json"
        entry "$(printf '0%.0s' {1..64})" >"$work/other-machine.json"
        check "proof: the driver takes the entry" admits "$work/entry.json" 'no base check'
        check "proof: and not one of another machine" \
            admits "$work/other-machine.json" 'no filter proof on record'
        [[ $failures -ne 0 ]] || check "proof: the entry is written" mv "$work/entry.json" "$proof"
    else
        check "proof: this machine has an identity" false
    fi
fi

echo "failures: $failures"
[[ $failures -eq 0 ]]
