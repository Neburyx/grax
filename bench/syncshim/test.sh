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

expect 0 "every route without the filter" "$probe" run plain "$work"
expect 0 "every route under the filter" \
    "$launcher" --report "$work/report" -- "$probe" run filtered "$work"
expect 0 "the report shows one more filter" \
    awk 'NR == 1 && $1 == "syncfilter" && $2 == 1 && $3 == "seccomp_filters" && $5 == $4 + 1 { ok = 1 }
         END { exit !(ok && NR == 1) }' "$work/report"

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

echo "kernel: $(uname -r)"
echo "failures: $failures"
[[ $failures -eq 0 ]]
