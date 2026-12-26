#!/usr/bin/env bash
# Runs every check of the programs build.sh made in the given folder. No root, no databases; the
# output holds no timing.
set -uo pipefail

out=$(cd "${1:?usage: test.sh BUILD_FOLDER}" && pwd) || exit 1
work=$(mktemp -d "$out/work.XXXXXX") || exit 1
trap 'rm -rf "$work"' EXIT
failures=0

# expect STATUS WHAT COMMAND...
expect() {
    local wanted=$1 what=$2 status
    shift 2
    # No check can hang the run.
    if declare -F "$1" >/dev/null; then
        "$@"
    else
        timeout -k 5 120 "$@"
    fi
    status=$?
    if [[ $status -eq $wanted ]]; then
        echo "pass: $what"
    else
        echo "FAIL: $what (exit $status, expected $wanted)"
        failures=$((failures + 1))
    fi
}

launcher=$out/syncfilter
probe=$out/syncprobe

expect 0 "tracer arithmetic" "$out/waits_test"

expect 0 "every route without the filter" "$probe" run plain "$work"
expect 0 "every route under the filter" \
    "$launcher" --report "$work/report" -- "$probe" run filtered "$work"
expect 0 "the report shows one more filter" \
    awk 'NR == 1 && NF == 7 && $1 == "syncfilter" && $2 == 2 && $3 == "seccomp_filters" &&
             $5 == $4 + 1 && $6 == "pid" { ok = 1 }
         END { exit !(ok && NR == 1) }' "$work/report"
named() { [[ "$("$launcher" --report "$work/own" -- /bin/sh -c 'echo $$')" == "$(cut -d' ' -f7 "$work/own")" ]]; }
expect 0 "the report names the process the program runs in" named

expect 0 "no thread is filtered without the launcher" "$probe" threads plain
expect 0 "every thread is filtered under it" "$launcher" -- "$probe" threads filtered

expect 1 "descriptor 7 reaches a program started directly" "$probe" fd-closed 7 7</dev/null
expect 0 "the launcher closes it" "$launcher" -- "$probe" fd-closed 7 7</dev/null
expect 125 "synchronous standard input is refused" \
    "$probe" sync-stdin "$work" "$launcher" -- /bin/true
expect 125 "the launcher under itself refuses" "$launcher" -- "$launcher" -- /bin/true
expect 125 "no program is a refusal" "$launcher"
expect 125 "an existing report is refused" "$launcher" --report "$work/report" -- /bin/true
expect 127 "a missing program" "$launcher" -- "$work/absent"
expect 1 "the program's status passes through" "$launcher" -- /bin/false

waits=$work/waits
expect 3 "traced calls, the program's status passed through" \
    "$out/syncwait" --report "$waits" -- "$probe" waits "$work"
counted() {
    diff <(awk '$1 == "call" { print $2, $4, $6; next } { print }' "$waits") - <<'END'
syncwait 1
fsync 4 1
fdatasync 2 0
sync 0 0
syncfs 1 0
sync_file_range 1 0
msync 1 0
unfinished 0
program exit 3
complete
END
}
expect 0 "every call of every thread and child is counted" counted
# The times are checked against each other and never printed.
expect 0 "each call has a longest and a total time" \
    awk '$1 == "call" { calls++; if ($8 !~ /^[0-9]+$/ || $10 !~ /^[0-9]+$/ || $10 + 0 > $8 + 0) bad = 1
                        if (($4 == 0) != ($8 == 0)) bad = 1 }
         END { exit !(calls == 6 && !bad) }' "$waits"

# A run the tracer cannot account for ends in a refusal and a report without "complete".
refused() {
    local what=$1 report=$work/refused-$2
    shift 2
    expect 125 "$what is refused" "$out/syncwait" --report "$report" -- "$@"
    expect 1 "$what leaves no complete report" grep -qx complete "$report"
}
refused "the 32-bit entry" int80 "$probe" entry int80
refused "the x32 entry" x32 "$probe" entry x32
refused "a job-control stop" stop /bin/sh -c 'kill -STOP $$'
# Status 7 comes from the trap alone: the signal reached the program's handler.
expect 7 "a caught stop signal is delivered, not a stop" \
    "$out/syncwait" --report "$work/caught" -- /bin/sh -c 'trap "exit 7" TSTP; kill -TSTP $$; exit 1'
expect 0 "and its report is complete" grep -qx complete "$work/caught"

expect 143 "a program ended by a signal" \
    "$out/syncwait" --report "$work/signal" -- /bin/sh -c 'kill -TERM $$'
expect 0 "the report names the signal" grep -qx "program signal 15" "$work/signal"

echo "kernel: $(uname -r)"
echo "failures: $failures"
[[ $failures -eq 0 ]]
