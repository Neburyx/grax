#!/usr/bin/env bash
# parity.sh WORK REDB_READBACK_TREE
# parity.sh locks ROOT_LOCK OTHER_LOCK
#
# Runs the generated workload, and then every cell and memory scenario of the tiny fixture, on this
# tree's build and on a copy of the redb-final tree, in check mode. Each arm holds its base and its
# end to the expectations of the input; the generated workload's stores are also held to each
# other's rows. No figure is taken. Needs cargo-nextest.
# WORK is a new folder for the tag copy, the stores, their dumps and the records. The two builds go
# into PARITY_TARGETS, or into WORK. REDB_READBACK_TREE is a checkout of the local branch
# redb-final-measure at the commit named below, which holds bench/redb-readback; no other branch or
# remote has that program, so this script needs the local branch. It also needs the tag redb-final.
# `locks` only compares two lock files.
set -euo pipefail

usage="usage: parity.sh WORK REDB_READBACK_TREE"
# The one commit of redb-final-measure whose program's rows this comparison is written for.
redb_readback_commit=fe3a63f8bf1ce04959c0116db1780f678b35e020

# Every package two lock files both hold must be at a version the first one holds.
locks_agree() {
    # The observer's own hasher asks for this one; the root builds a later line of it.
    awk -v allowed="cpufeatures 0.2.17" '
        FNR == 1 { file++; name = "" }
        $1 == "[[package]]" { name = "" }
        $1 == "name" { name = $3; gsub(/"/, "", name) }
        $1 == "version" && name != "" {
            version = $3
            gsub(/"/, "", version)
            if (file == 1) { held[name] = 1; root[name " " version] = 1 }
            else if (held[name]) {
                shared++
                if (!root[name " " version] && name " " version != allowed) {
                    print "parity.sh: the root lock holds no " name " " version
                    differs = 1
                }
            }
            name = ""
        }
        END {
            if (!shared) print "parity.sh: the two locks share no package"
            exit differs || !shared
        }' "$1" "$2"
}

if [[ ${1:-} == locks ]]; then
    locks_agree "${2:?$usage}" "${3:?$usage}"
    exit
fi

arms=$(cd "$(dirname "$0")" && pwd)
bench=$(dirname "$arms")
root=$(dirname "$bench")
redb_tree=${2:?$usage}
if [[ ! -d $redb_tree/bench/redb-readback ]]; then
    echo "parity.sh: no tree with bench/redb-readback at $redb_tree" >&2
    exit 1
fi
redb_tree=$(cd "$redb_tree" && pwd)
mkdir "${1:?$usage}"
work=$(cd "$1" && pwd)
targets=${PARITY_TARGETS:-$work/targets}

CARGO_TARGET_DIR=$targets/rocksdb-readback "$bench/readback-rocks/test.sh"
locks_agree "$root/Cargo.lock" "$bench/readback-rocks/Cargo.lock"

redb_commit=$(git -C "$redb_tree" rev-parse HEAD)
if [[ $redb_commit != "$redb_readback_commit" ]]; then
    echo "parity.sh: the redb read-back tree is at $redb_commit, not $redb_readback_commit" >&2
    exit 1
fi
redb_changes=$(git -C "$redb_tree" status --porcelain -- bench/redb-readback)
if [[ -n $redb_changes ]]; then
    echo "parity.sh: the redb read-back program has uncommitted changes" >&2
    exit 1
fi
echo "redb-read-back $redb_commit"

trap 'git -C "$root" worktree remove --force "$work/tag-tree" 2>/dev/null || true' EXIT
tag_source=$("$arms/tag-copy.sh" "$work/tag-tree" | tail -n 1)
main_source=$("$arms/tag-copy.sh" --main-hash)
if [[ $tag_source != "$main_source" ]]; then
    echo "parity.sh: the two builds are not of one driver source" >&2
    exit 1
fi
echo "$main_source"

build() { # target folder, manifest, arguments
    local target=$1 manifest=$2
    shift 2
    CARGO_TARGET_DIR=$targets/$target cargo build -q --locked --manifest-path "$manifest" "$@"
}
build main "$root/Cargo.toml" -p graxbench --bin paired-driver
build tag "$work/tag-tree/Cargo.toml" -p graxbench --bin paired-driver
build rocksdb-readback "$bench/readback-rocks/Cargo.toml"
build redb-readback "$redb_tree/bench/redb-readback/Cargo.toml"

driver() { # arm, arguments
    local folder=main
    [[ $1 == redb ]] && folder=tag
    shift
    "$targets/$folder/debug/paired-driver" "$@"
}

old_logs() { # store
    find "$1" -maxdepth 1 -name 'LOG.old.*' | wc -l | tr -d ' '
}

# Run after a store was closed and opened again, and before anything else opens it: the store must
# keep the old logs those opens leave, and the last open must have had nothing to replay.
reopened_clean() { # arm, store, old logs
    # redb keeps no log.
    [[ $1 == redb ]] || driver "$1" reopened-clean "$2" "$3"
}

read_back() { # arm, store, output
    local program=rocks-readback
    [[ $1 == redb ]] && program=redb-readback
    "$targets/$1-readback/debug/$program" "$2" "$3"
}

arm_run() { # arm
    local arm=$1 store=$cell/$1-store before
    cat >"$cell/run-$arm.json" <<END
{$run,
 "supplied":{"record":"$cell/$arm-record","engine_log":"$cell/$arm-run-log",
  "compaction_record":"$cell/$arm-compaction",
  "base_check":"$cell/$arm-base-check"}}
END
    driver "$arm" load "$store" "$cell/run-$arm.json"
    # Dumps are of a copy, so that the run's base is not opened by anything but the driver. redb's
    # is taken before the driver opens the store again: its read-back program refuses a store that
    # was not closed, and an open by the driver would repair one unseen.
    [[ $arm != redb ]] || cp -R "$store" "$cell/$arm-base-store"
    before=$(old_logs "$store")
    # The run is refused without what this prints.
    driver "$arm" verify "$store" "$cell/run-$arm.json" "$cell/$arm-expected.json" \
        >"$cell/$arm-base-check"
    reopened_clean "$arm" "$store" $((before + 1))
    [[ $arm == redb ]] || cp -R "$store" "$cell/$arm-base-store"
    read_back "$arm" "$cell/$arm-base-store" "$cell/$arm-base"
    # The run ends with the store closed and opened again, two opens in all. On RocksDB a close
    # that fails ends the script. redb closes by a drop, whose result nothing checks, and the
    # driver has opened the store again before the dump: that close is not checked here.
    before=$(old_logs "$store")
    echo continue |
        driver "$arm" check "$store" "$cell/run-$arm.json" "$cell/$arm-expected.json" >"$cell/$arm-out"
    reopened_clean "$arm" "$store" $((before + 2))
    # The dump and the compaction step each open the store, which begins a new log.
    [[ $arm == redb ]] || cp "$store/LOG" "$cell/$arm-reopen-log"
    # The step takes only the store as the run left it, so it comes before the dump, which then
    # shows the rows after it.
    driver "$arm" compact-check "$store" "$cell/run-$arm.json" "$cell/$arm-record"
    read_back "$arm" "$store" "$cell/$arm-end"
}

apply() { # write path, edges per commit, end
    echo "{\"kind\":\"apply\",\"write_path\":\"$1\",\"edges_per_commit\":$2,\"end\":$3}"
}

# What every cell's run file states, and the expectations the two builds make of it.
prepare() { # name, input, phases
    cell=$work/$1
    mkdir "$cell"
    run="\"scope\":\"parity\",\"repetition\":0,\"session\":\"parity\",
 \"binary_sha256\":\"$(printf '0%.0s' {1..64})\",
 \"cell\":{\"name\":\"$1\",\"warm\":false,\"disk_waits\":true,
  \"settings\":{\"store_cache_bytes\":16777216,\"total_ceiling_bytes\":1073741824,
   \"write_buffer_percent\":25,\"log_flush_trigger_bytes\":536870912},
  \"input\":{$2},
  \"phases\":[$3]}"
    echo "== $1"
    printf '{%s,\n "supplied":{}}\n' "$run" >"$cell/run.json"
    for arm in redb rocksdb; do
        driver "$arm" expect "$cell/run.json" >"$cell/$arm-expected.json"
    done
    if ! cmp "$cell/redb-expected.json" "$cell/rocksdb-expected.json"; then
        echo "parity.sh: the two builds expect different things of one input" >&2
        exit 1
    fi
}

# Both arms' rows and records of the cell, and what each arm shows of what the input writes.
compare() {
    driver rocksdb parity "$cell/run.json" \
        "$cell/redb-base" "$cell/rocksdb-base" "$cell/redb-end" "$cell/rocksdb-end" \
        "$cell/redb-record" "$cell/rocksdb-record"
    local arm
    for arm in redb rocksdb; do
        driver "$arm" denominators "$cell/run.json" \
            "$cell/$arm-record" "$cell/$arm-base" "$cell/$arm-end"
    done
}

for profile in tuning holdout; do
    for payload in one_property three_property; do
        # Long enough for both ways of writing, and for several nodes and types.
        edges=400
        [[ $profile == holdout ]] && edges=600
        phases="$(apply ordinary 7 $((edges * 2 / 3))),$(apply ingest 30 $edges),{\"kind\":\"maintain\"}"
        prepare "$profile-$payload" "\"profile\":\"$profile\",\"payload\":\"$payload\",\"edges\":$edges,
   \"nodes_per_commit\":10,\"edges_per_commit\":20,\"loaded\":$((edges / 3))" "$phases"
        arm_run redb
        arm_run rocksdb
        compare
    done
done

# The remapped prefix, by both write paths, its rows compared as the generated cells' are.
for payload in one_property three_property; do
    phases="$(apply ordinary 8 750),$(apply ingest 100 1001),{\"kind\":\"maintain\"}"
    prepare "remapped-prefix-$payload" "\"profile\":\"remapped-prefix-300\",\"payload\":\"$payload\",
   \"edges\":1001,\"nodes_per_commit\":10000,\"edges_per_commit\":32,\"loaded\":500" "$phases"
    arm_run redb
    arm_run rocksdb
    compare
done

# One write path to a cell, so that what the arms show is of that path alone.
for path in ordinary ingest; do
    phases="$(apply "$path" 25 400),{\"kind\":\"maintain\"}"
    prepare "$path-alone" "\"profile\":\"tuning\",\"payload\":\"one_property\",\"edges\":400,
   \"nodes_per_commit\":10,\"edges_per_commit\":20,\"loaded\":133" "$phases"
    arm_run redb
    arm_run rocksdb
    compare
done

# The fixture. One prepared store of a base on each build, and a fresh copy of it for each run.
settings() { # log flush trigger
    echo "{\"store_cache_bytes\":16777216,\"total_ceiling_bytes\":1073741824,
   \"write_buffer_percent\":25,\"log_flush_trigger_bytes\":$1}"
}

fixture_file() { # file, name, base, warm, phases, supplied
    local input=input_$3 trigger=trigger_$3
    printf '{"scope":"parity","repetition":0,"session":"parity","binary_sha256":"%064d",
 "cell":{"name":"%s","warm":%s,"disk_waits":true,"settings":%s,
  "input":{%s},
  "phases":[%s]},
 "supplied":{%s}}\n' 0 "$2" "$4" "$(settings "${!trigger}")" "${!input}" \
        "$5" "$6" >"$1"
}

base() { # name, fixture, order, edges held, log flush trigger
    printf -v "input_$1" '"fixture":"%s","base":"%s","loaded":%s,"edges_per_commit":16' "$2" "$3" "$4"
    printf -v "trigger_$1" %s "$5"
    fixture_file "$work/$1.json" "$1" "$1" false "" ""
    for arm in redb rocksdb; do
        driver "$arm" prepare "$work/$1-$arm-prepared" "$work/$1.json" "$work/$1-$arm-proof"
    done
}

fixture_run() { # name, base, warm, phases
    cell=$work/$1
    mkdir "$cell"
    echo "== $1"
    for arm in redb rocksdb; do
        fixture_file "$cell/run-$arm.json" "$1" "$2" "$3" "$4" \
            "\"base_proof\":\"$work/$2-$arm-proof\",\"base_check\":\"$cell/$arm-base-check\",
  \"record\":\"$cell/$arm-record\",\"series\":\"$cell/$arm-series\""
        driver "$arm" expect "$cell/run-$arm.json" >"$cell/$arm-expected.json"
    done
    if ! cmp "$cell/redb-expected.json" "$cell/rocksdb-expected.json"; then
        echo "parity.sh: the two builds expect different things of one input" >&2
        exit 1
    fi
    for arm in redb rocksdb; do
        driver "$arm" restore "$work/$2-$arm-prepared" "$cell/$arm-store" >"$cell/$arm-restore"
        driver "$arm" verify "$cell/$arm-store" "$cell/run-$arm.json" "$cell/$arm-expected.json" \
            >"$cell/$arm-base-check"
        echo continue |
            driver "$arm" check "$cell/$arm-store" "$cell/run-$arm.json" \
                "$cell/$arm-expected.json" >"$cell/$arm-out"
    done
}

read_of() { # cell, observation
    local count=12
    case $1 in label-scan | full-scan | first-read | planted-inexpressible) count=1 ;; esac
    echo "{\"kind\":\"read\",\"cell\":\"$1\",\"observation\":\"$2\",\"seed\":7,\"count\":$count}"
}

# The tiny fixture's table of cells, and the cell planted so that no build expresses it.
gated="out-1 out-3 out-4 out-6 out-8"
reported="in-1 in-3 in-4 in-6 in-8 point-hit point-miss two-hop label-scan index-equality
    index-range full-scan"

base complete tiny complete 90 536870912
base burst tiny burst 63 536870912
# A log trigger at its floor, so that the burst flushes.
base flush tiny_flush burst 63 1048576

for name in $gated $reported first-read planted-inexpressible; do
    phases=$(read_of "$name" compacted_base)
    fixture_run "read-$name" complete false "$phases"
    # The first read after an open has no warmed form.
    [[ $name == first-read ]] || fixture_run "warmed-$name" complete true "$phases"
done
for arm in redb rocksdb; do
    grep -q '"not_expressible"' "$work/read-planted-inexpressible/$arm-record"
done

burst=$(apply ingest 10000 103)
for name in $gated; do
    fixture_run "burst-$name" burst false "$burst,$(read_of "$name" post_burst)"
done
phases=$burst
for name in $reported; do
    phases+=,$(read_of "$name" post_burst)
done
fixture_run burst-reported burst false "$phases"

for scenario in held_burst release_compaction; do
    fixture_run "memory-$scenario" flush false \
        "{\"kind\":\"memory\",\"scenario\":\"$scenario\",\"edges_per_commit\":10000}"
done
fixture_run memory-largest-reads complete false \
    '{"kind":"memory","scenario":"largest_reads","seed":7,"count":12}'

# No record but the planted cell's has that form.
for record in "$work"/{read,warmed,burst,memory}-*/{redb,rocksdb}-record; do
    [[ $record == */*-planted-inexpressible/* ]] && continue
    [[ -f $record ]] || { echo "parity.sh: no record at $record" >&2; exit 1; }
    if grep -q '"not_expressible"' "$record"; then
        echo "parity.sh: $record holds a cell that was not expressed" >&2
        exit 1
    fi
done

# A fixture run has no compaction step.
for arm in redb rocksdb; do
    cell=$work/read-full-scan
    if driver "$arm" compact-check "$cell/$arm-store" "$cell/run-$arm.json" "$cell/$arm-record" \
        2>"$cell/$arm-compaction-refused"; then
        echo "parity.sh: $arm: a compaction step took a fixture run" >&2
        exit 1
    fi
    grep "fixture run" "$cell/$arm-compaction-refused"
done

# A store with an edge missing, or with a degree that is another, is refused on both builds.
# Each test on its own, so that one that is gone does not hide behind the other.
for of in "main $root" "tag $work/tag-tree"; do
    read -r folder tree <<<"$of"
    for planted in a_planted_missing_edge_is_refused a_planted_wrong_degree_is_refused; do
        CARGO_TARGET_DIR=$targets/$folder cargo nextest run --locked \
            --manifest-path "$tree/Cargo.toml" -p graxbench --bin paired-driver --no-tests=fail \
            -E "test($planted)"
    done
done
echo "parity passed"
