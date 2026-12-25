#!/usr/bin/env bash
# Builds the launcher, the tracer and their checks into the given folder. Linux on x86_64 only.
set -euo pipefail

source_dir=$(cd "$(dirname "$0")" && pwd)
out=${1:?usage: build.sh OUTPUT_FOLDER}
cc=${CC:-cc}
flags=(-std=c11 -D_GNU_SOURCE -O2 -g -Wall -Wextra -Werror)

[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]] || {
    echo "build.sh: Linux on x86_64 is required" >&2
    exit 1
}
mkdir -p "$out"
"$cc" "${flags[@]}" -o "$out/syncfilter" "$source_dir/syncfilter.c"
"$cc" "${flags[@]}" -o "$out/syncwait" "$source_dir/syncwait.c"
"$cc" "${flags[@]}" -o "$out/waits_test" "$source_dir/waits_test.c"
"$cc" "${flags[@]}" -pthread -o "$out/syncprobe" "$source_dir/syncprobe.c"
