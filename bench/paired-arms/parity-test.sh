#!/usr/bin/env bash
# The lock comparison of parity.sh passes locks that agree and refuses each way they can differ.
set -uo pipefail

script=$(cd "$(dirname "$0")" && pwd)/parity.sh
work=$(mktemp -d) || exit 1
trap 'rm -rf "$work"' EXIT
failures=0

lock() { # file, name and version pairs
    local file=$1
    shift
    : >"$file"
    while (($#)); do
        printf '[[package]]\nname = "%s"\nversion = "%s"\n\n' "$1" "$2" >>"$file"
        shift 2
    done
}

check() { # what, pass or fail, name and version pairs of the other lock
    local what=$1 wanted=$2 found=fail
    shift 2
    lock "$work/other" "$@"
    bash "$script" locks "$work/root" "$work/other" >"$work/out" 2>&1 && found=pass
    if [[ $found != "$wanted" ]]; then
        echo "FAIL: $what"
        cat "$work/out"
        failures=$((failures + 1))
    fi
}

lock "$work/root" a 1.0.0 b 2.0.0 b 3.0.0 cpufeatures 0.3.1
check "one of the root's versions" pass a 1.0.0 b 3.0.0
check "a package the root has not" pass a 1.0.0 z 9.9.9
check "another version" fail a 1.0.1
check "a version the root holds of another package" fail a 2.0.0
check "one differing among agreeing" fail a 1.0.0 b 4.0.0
check "the one version excepted" pass a 1.0.0 cpufeatures 0.2.17
check "another version of the excepted package" fail a 1.0.0 cpufeatures 0.2.18
check "nothing shared" fail z 9.9.9

echo "failures: $failures"
[[ $failures -eq 0 ]]
