#!/usr/bin/env bash
# Realistic-data Grax-only load + read benchmark, built from the real IMDB non-commercial datasets.
#
# NOT part of the Grax-vs-Neo4j comparison harness (`run-all.sh`'s synthetic SplitMix64 spec, `L1`-
# `L7`/`R`/`W`/`R15`/`R16` legs) -- no Neo4j, no parity checks, no resource-envelope comparison.
# Just: download IMDB -> build a realistic labeled property graph -> load it into Grax -> time reads.
#
#   bash bench/run-imdb.sh                    # ~230k titles, ~1.26M nodes, ~3.76M edges (default)
#
# Environment knobs: TARGET_TITLES=230000 OPS=2000 THREADS="1 4 16" CEIL=11264 CACHE=4096
#                     WITH_UNWIND_LOAD=0 -- set to 1 to also load the same dataset a second time
#                     through the query language's UNWIND write path (imdb-load-unwind), into a
#                     separate database, for a direct ingest-API-vs-UNWIND load comparison. Off by
#                     default: it takes roughly 2x as long as the direct-ingest load and answers a
#                     different question (write-path cost, not read performance).
set -euo pipefail

TARGET_TITLES=${TARGET_TITLES:-230000}
OPS=${OPS:-2000}
THREADS=${THREADS:-"1 4 16"}
CEIL=${CEIL:-11264}
CACHE=${CACHE:-4096}
MEM=${MEM:-12G}
CPUS=${CPUS:-16}
WITH_UNWIND_LOAD=${WITH_UNWIND_LOAD:-0}

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$ROOT/bench/data/imdb"
RAW="$DATA/raw"
CSV="$DATA/csv"
RES="$ROOT/bench/results"
DB="$ROOT/data/imdb-grax.db"
UNWIND_DB="$ROOT/data/imdb-grax-unwind.db"
BIN="$ROOT/target/release"
CG="$ROOT/bench/run-in-cgroup.sh"

mkdir -p "$RAW" "$CSV" "$RES" "$ROOT/data"

step() { echo; echo "=================== $* ==================="; }

BUILD_BINS=(--bin db-space --bin imdb-load --bin imdb-read)
if (( WITH_UNWIND_LOAD )); then
  BUILD_BINS+=(--bin imdb-load-unwind)
fi
step "0. build (${BUILD_BINS[*]})"
( cd "${CARGO_CWD:-/root/test}" && \
  cargo build --release --manifest-path "$ROOT/bench/graxbench/Cargo.toml" "${BUILD_BINS[@]}" )

step "1. download IMDB non-commercial datasets (skips files already present)"
for f in title.basics.tsv.gz title.ratings.tsv.gz title.principals.tsv.gz name.basics.tsv.gz; do
  if [[ ! -s "$RAW/$f" ]]; then
    echo "downloading $f..."
    curl -sS -o "$RAW/$f" "https://datasets.imdbws.com/$f"
  else
    echo "already have $f"
  fi
done

step "2. select the top $TARGET_TITLES most-voted titles + their cast/crew + those persons"
python3 "$ROOT/bench/py/imdb_prepare.py" --raw-dir "$RAW" --out-dir "$CSV" \
  --target-titles "$TARGET_TITLES"

step "3. load into a fresh Grax database"
"$BIN/db-space" destroy --db "$DB"
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/imdb-load" --db "$DB" \
  --titles "$CSV/titles.tsv" --persons "$CSV/persons.tsv" --edges "$CSV/edges.tsv" \
  --batch 10000 --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
  --out "$RES/imdb_load.json"

if (( WITH_UNWIND_LOAD )); then
  step "3b. load the SAME dataset again through UNWIND writes (ingest-vs-UNWIND comparison)"
  "$BIN/db-space" destroy --db "$UNWIND_DB"
  MEM=$MEM CPUS=$CPUS "$CG" "$BIN/imdb-load-unwind" --db "$UNWIND_DB" \
    --titles "$CSV/titles.tsv" --persons "$CSV/persons.tsv" --edges "$CSV/edges.tsv" \
    --batch 10000 --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
    --out "$RES/imdb_load_unwind.json"
fi

step "4. read workloads, warm cache, at $THREADS client threads"
for t in $THREADS; do
  MEM=$MEM CPUS=$CPUS "$CG" "$BIN/imdb-read" --db "$DB" \
    --titles "$CSV/titles.tsv" --persons "$CSV/persons.tsv" \
    --ops "$OPS" --threads "$t" --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
    --out "$RES/imdb_read_t${t}.json" 2>&1 | grep -E "^\w|probe pools"
done

step "5. read workloads, cold cache (one pass, 200 ops, single thread)"
sync; echo 3 > /proc/sys/vm/drop_caches 2>/dev/null || echo "skip: drop_caches not writable"
MEM=$MEM CPUS=$CPUS "$CG" "$BIN/imdb-read" --db "$DB" \
  --titles "$CSV/titles.tsv" --persons "$CSV/persons.tsv" \
  --ops 200 --threads 1 --ceiling-mib "$CEIL" --cache-mib "$CACHE" \
  --out "$RES/imdb_read_cold.json" 2>&1 | grep -E "^\w|probe pools"

echo
echo "results in $RES/imdb_load.json, $RES/imdb_read_t*.json, $RES/imdb_read_cold.json"
