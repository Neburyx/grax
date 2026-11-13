#!/usr/bin/env bash
# Launch a fresh, dedicated Neo4j container and load the SAME real IMDB-derived dataset
# (`bench/py/imdb_prepare.py`'s TSVs) into it through UNWIND writes -- the Neo4j-side counterpart of
# `bench/run-imdb.sh`'s `WITH_UNWIND_LOAD=1` Grax-UNWIND leg (`imdb-load-unwind`), so the two
# engines' UNWIND write costs are comparable on identical data.
#
# NOT part of `run-all.sh`'s synthetic Grax-vs-Neo4j comparison harness: separate container name
# (`imdb-neo4j`, not `graxbench-neo4j`) and separate data directory, so it never collides with that
# harness's own container/state. No parity checks, no resource-envelope verification -- this is a
# load-time measurement only, matched in shape (batch size, schema, UNWIND statement forms) to the
# Grax-UNWIND run for a direct comparison, not a certified apples-to-apples benchmark leg.
#
#   bash bench/run-imdb-neo4j.sh                 # uses bench/data/imdb/csv/*.tsv, building it first
#                                                 # if missing (same TARGET_TITLES default as
#                                                 # run-imdb.sh: 230k titles / ~1.26M nodes / ~3.76M
#                                                 # edges)
#
# Environment knobs: TARGET_TITLES=230000 BATCH=10000 MEM=12g CPUS=16 KEEP_UP=0
set -euo pipefail

TARGET_TITLES=${TARGET_TITLES:-230000}
BATCH=${BATCH:-10000}
MEM=${MEM:-12g}
CPUS=${CPUS:-16}
KEEP_UP=${KEEP_UP:-0}
NAME=imdb-neo4j

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$ROOT/bench/data/imdb"
RAW="$DATA/raw"
CSV="$DATA/csv"
RES="$ROOT/bench/results"
NEO4J_DATA="$ROOT/data/imdb-neo4j"

mkdir -p "$RAW" "$CSV" "$RES" "$NEO4J_DATA"

step() { echo; echo "=================== $* ==================="; }

step "1. download IMDB non-commercial datasets (skips files already present)"
for f in title.basics.tsv.gz title.ratings.tsv.gz title.principals.tsv.gz name.basics.tsv.gz; do
  if [[ ! -s "$RAW/$f" ]]; then
    echo "downloading $f..."
    curl -sS -o "$RAW/$f" "https://datasets.imdbws.com/$f"
  else
    echo "already have $f"
  fi
done

if [[ ! -s "$CSV/titles.tsv" || ! -s "$CSV/persons.tsv" || ! -s "$CSV/edges.tsv" ]]; then
  step "2. select the top $TARGET_TITLES most-voted titles + their cast/crew + those persons"
  python3 "$ROOT/bench/py/imdb_prepare.py" --raw-dir "$RAW" --out-dir "$CSV" \
    --target-titles "$TARGET_TITLES"
else
  echo
  echo "reusing existing $CSV/{titles,persons,edges}.tsv (delete them to regenerate)"
fi

step "3. fresh Neo4j container ($NAME), same memory envelope as the rest of the harness"
rm -rf "$NEO4J_DATA/data" "$NEO4J_DATA/logs"
mkdir -p "$NEO4J_DATA/data" "$NEO4J_DATA/logs" "$NEO4J_DATA/import"
NAME=$NAME MEM=$MEM CPUS=$CPUS DATA=$NEO4J_DATA bash "$ROOT/bench/neo4j/neo4j-up.sh"

cleanup() {
  if (( ! KEEP_UP )); then
    docker stop "$NAME" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

step "4. load into Neo4j via UNWIND writes"
NEO4J_DATA=$NEO4J_DATA python3 "$ROOT/bench/py/load_imdb_neo4j.py" \
  --titles "$CSV/titles.tsv" --persons "$CSV/persons.tsv" --edges "$CSV/edges.tsv" \
  --batch "$BATCH" --out "$RES/imdb_load_neo4j.json"

echo
echo "results in $RES/imdb_load_neo4j.json"
if (( KEEP_UP )); then
  echo "container $NAME left running (KEEP_UP=1): bolt://127.0.0.1:7687, neo4j/graxbench123"
else
  echo "container $NAME stopped (KEEP_UP=1 to leave it running for follow-up reads)"
fi
