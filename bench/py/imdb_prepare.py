#!/usr/bin/env python3
"""Build a ~1M-node / ~4M-edge Grax-loadable dataset from the real IMDB non-commercial datasets.

Not part of the Grax-vs-Neo4j comparison harness (`run-all.sh`'s synthetic SplitMix64 spec) --
this is a separate, realistic-data path: download IMDB's public TSVs, pick the most-voted subset
of titles, keep every principal (cast/crew) credit for those titles, and keep every person that
credit set references. Output is three plain CSVs that `imdb-load` turns into a Grax database.

Usage:
    python3 imdb_prepare.py --raw-dir <dir with the four *.tsv.gz files> --out-dir <dir for CSVs> \
        --target-titles 500000
"""
import argparse
import csv
import gzip
import sys
from pathlib import Path

NA = "\\N"

# IMDB caps principals at ~10 per title already; a title type filter avoids pulling in the huge
# tvEpisode pool (7M+ rows) which would otherwise dominate the "most voted" ranking with per-episode
# noise rather than real, well-known works.
ELIGIBLE_TITLE_TYPES = {"movie", "tvSeries", "tvMovie", "tvMiniSeries", "video"}


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def read_ratings(path):
    ratings = {}
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        header = next(r)
        assert header == ["tconst", "averageRating", "numVotes"], header
        for row in r:
            tconst, avg, votes = row
            ratings[tconst] = (float(avg), int(votes))
    log(f"ratings: {len(ratings):,} titles rated")
    return ratings


def select_titles(basics_path, ratings, target_titles):
    """Rank eligible titles by numVotes desc, return the top `target_titles` as tconst -> row dict."""
    candidates = []  # (numVotes, tconst, fields...)
    with gzip.open(basics_path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        header = next(r)
        assert header == [
            "tconst", "titleType", "primaryTitle", "originalTitle", "isAdult",
            "startYear", "endYear", "runtimeMinutes", "genres",
        ], header
        for row in r:
            tconst, ttype, primary, _orig, _adult, start, _end, runtime, genres = row
            if ttype not in ELIGIBLE_TITLE_TYPES:
                continue
            rating = ratings.get(tconst)
            if rating is None:
                continue
            avg, votes = rating
            candidates.append((votes, tconst, ttype, primary, start, runtime, genres, avg))
    log(f"basics: {len(candidates):,} eligible rated titles scanned")
    candidates.sort(key=lambda c: c[0], reverse=True)
    chosen = candidates[:target_titles]
    titles = {}
    for votes, tconst, ttype, primary, start, runtime, genres, avg in chosen:
        titles[tconst] = {
            "tconst": tconst,
            "titleType": ttype,
            "primaryTitle": primary,
            "startYear": start,
            "runtimeMinutes": runtime,
            "genres": genres,
            "numVotes": votes,
            "averageRating": avg,
        }
    log(f"titles selected: {len(titles):,} (min votes {chosen[-1][0]:,})")
    return titles


# IMDB's principal `category` values, collapsed onto a small realistic relationship-type set --
# mirrors how a hand-modeled movie graph names these edges (Neo4j's own movie demo graph uses the
# same ACTED_IN/DIRECTED shape).
CATEGORY_TO_RELTYPE = {
    "actor": "ACTED_IN",
    "actress": "ACTED_IN",
    "self": "ACTED_IN",
    "director": "DIRECTED",
    "writer": "WROTE",
    "producer": "PRODUCED",
    "composer": "COMPOSED",
    "cinematographer": "SHOT",
    "editor": "EDITED",
    "production_designer": "DESIGNED",
    "archive_footage": "ACTED_IN",
    "archive_sound": "ACTED_IN",
}


def collect_edges_and_persons(principals_path, titles):
    edges = []  # (tconst, nconst, reltype, category, ordering, characters)
    persons = set()
    with gzip.open(principals_path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        header = next(r)
        assert header == [
            "tconst", "ordering", "nconst", "category", "job", "characters",
        ], header
        for i, row in enumerate(r):
            if i % 20_000_000 == 0 and i:
                log(f"principals: scanned {i:,} rows, kept {len(edges):,} edges so far")
            tconst, ordering, nconst, category, _job, characters = row
            if tconst not in titles:
                continue
            reltype = CATEGORY_TO_RELTYPE.get(category)
            if reltype is None:
                continue
            edges.append((tconst, nconst, reltype, category, ordering, characters))
            persons.add(nconst)
    log(f"principals: {len(edges):,} edges kept, {len(persons):,} distinct persons referenced")
    return edges, persons


def collect_person_rows(names_path, persons):
    rows = {}
    with gzip.open(names_path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        header = next(r)
        assert header == [
            "nconst", "primaryName", "birthYear", "deathYear",
            "primaryProfession", "knownForTitles",
        ], header
        for row in r:
            nconst, name, birth, _death, profession, _known = row
            if nconst not in persons:
                continue
            rows[nconst] = {
                "nconst": nconst,
                "primaryName": name,
                "birthYear": birth,
                "primaryProfession": profession,
            }
            if len(rows) == len(persons):
                break
    log(f"names: {len(rows):,}/{len(persons):,} persons resolved")
    return rows


def opt_int(s):
    return "" if s == NA else s


def opt_float(s):
    return "" if s == NA else s


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--target-titles", type=int, default=500_000)
    args = ap.parse_args()

    raw = Path(args.raw_dir)
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    ratings = read_ratings(raw / "title.ratings.tsv.gz")
    titles = select_titles(raw / "title.basics.tsv.gz", ratings, args.target_titles)
    edges, persons = collect_edges_and_persons(raw / "title.principals.tsv.gz", titles)
    person_rows = collect_person_rows(raw / "name.basics.tsv.gz", persons)

    # Tab-separated, like every IMDB source file: none of these fields can contain a literal tab
    # (inherited guarantee from the IMDB TSVs themselves), so the Rust loader can split on '\t'
    # with no CSV-quoting machinery needed for a field like `characters` that does contain commas.
    titles_csv = out / "titles.tsv"
    with titles_csv.open("w", newline="") as f:
        w = csv.writer(f, delimiter="\t", quoting=csv.QUOTE_NONE, quotechar="", escapechar="\\")
        w.writerow(["tconst", "primaryTitle", "titleType", "startYear", "runtimeMinutes", "genres", "numVotes", "averageRating"])
        for t in titles.values():
            w.writerow([
                t["tconst"], t["primaryTitle"], t["titleType"], opt_int(t["startYear"]),
                opt_int(t["runtimeMinutes"]), t["genres"], t["numVotes"], t["averageRating"],
            ])

    persons_csv = out / "persons.tsv"
    with persons_csv.open("w", newline="") as f:
        w = csv.writer(f, delimiter="\t", quoting=csv.QUOTE_NONE, quotechar="", escapechar="\\")
        w.writerow(["nconst", "primaryName", "birthYear", "primaryProfession"])
        for p in person_rows.values():
            w.writerow([p["nconst"], p["primaryName"], opt_int(p["birthYear"]), p["primaryProfession"]])

    edges_csv = out / "edges.tsv"
    with edges_csv.open("w", newline="") as f:
        w = csv.writer(f, delimiter="\t", quoting=csv.QUOTE_NONE, quotechar="", escapechar="\\")
        w.writerow(["tconst", "nconst", "reltype", "category", "ordering", "characters"])
        for tconst, nconst, reltype, category, ordering, characters in edges:
            if nconst not in person_rows:
                continue
            w.writerow([tconst, nconst, reltype, category, ordering, characters])

    total_nodes = len(titles) + len(person_rows)
    log(f"DONE: titles={len(titles):,} persons={len(person_rows):,} total_nodes={total_nodes:,} edges={len(edges):,}")
    log(f"wrote {titles_csv}, {persons_csv}, {edges_csv}")


if __name__ == "__main__":
    main()
