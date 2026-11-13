#!/usr/bin/env python3
"""Build a ~4M-node / ~12M-edge Grax-loadable dataset from the real IMDB non-commercial datasets.

The richer sibling of `imdb_prepare.py`. That script emits a 2-label / 8-reltype graph (Title,
Person + the credit edges); this one keeps those exactly as they are -- same three files, same
columns, so `imdb-load`'s existing phases and the Neo4j loader still work unchanged -- and adds a
**dimensional layer** on top, drawn from fields the narrow script discards:

    (:Title)-[:OF_TYPE]->(:TitleType)          titleType
    (:Title)-[:IN_GENRE]->(:Genre)             genres (multi-valued)
    (:Title)-[:RELEASED_IN]->(:Year)           startYear
    (:Person)-[:BORN_IN]->(:Year)              birthYear
    (:Person)-[:HAS_PROFESSION]->(:Profession) primaryProfession (multi-valued)
    (:Person)-[:KNOWN_FOR]->(:Title)           knownForTitles (multi-valued, in-set only)
    (:Person)-[:PLAYED]->(:Character)          principals.characters (multi-valued)
    (:Character)-[:APPEARS_IN]->(:Title)       principals.characters

That is 7 node labels and 16 relationship types, with deliberately varied shapes: a handful of
**very** high-degree dimension nodes (5 title types, ~28 genres, ~150 years) alongside a long tail
of low-degree `Character` nodes. The narrow dataset had neither -- every node there sat in a
3-to-14-degree band -- so a supernode-sensitive or degree-skew-sensitive cost never showed up in it.

Two structural notes:

* **Streaming, not accumulating.** At this scale the edge list does not fit comfortably in memory
  as Python tuples, so credit rows are streamed straight to their output file during the principals
  scan and the unresolved-person filter runs as a cheap second pass over that file. The narrow
  script's accumulate-then-write shape would need several GiB here.
* **No rating requirement.** `imdb_prepare.py` drops any title without a rating, which caps the
  eligible pool at ~606k. This script keeps unrated titles (their `numVotes`/`averageRating` are
  empty -> `Value::Null`) and ranks by votes with a `tconst` tie-break, so the pool is the full
  ~1.6M eligible titles and `--target-titles` is the only size knob that matters.

Usage:
    python3 imdb_prepare_rich.py --raw-dir <dir with the four *.tsv.gz files> \
        --out-dir <dir for TSVs> --target-titles 650000
"""
import argparse
import csv
import gzip
import json
import sys
from pathlib import Path

NA = "\\N"

# Widened vs `imdb_prepare.py`: `short`/`tvSpecial`/`videoGame`/`tvShort` are real works with real
# credits, and including them roughly doubles the eligible pool. `tvEpisode` stays out -- 9.9M rows
# that would swamp everything else, and without `title.episode.tsv` there is nothing to link an
# episode to its series, so they would land as a disconnected blob rather than real structure.
ELIGIBLE_TITLE_TYPES = {
    "movie", "tvSeries", "tvMovie", "tvMiniSeries", "video",
    "short", "tvSpecial", "videoGame", "tvShort",
}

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

TSV = dict(delimiter="\t", quoting=csv.QUOTE_NONE, quotechar="", escapechar="\\")


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def read_ratings(path):
    ratings = {}
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        assert next(r) == ["tconst", "averageRating", "numVotes"]
        for tconst, avg, votes in r:
            ratings[tconst] = (float(avg), int(votes))
    log(f"ratings: {len(ratings):,} titles rated")
    return ratings


def select_titles(basics_path, ratings, target_titles):
    """Rank eligible titles by numVotes desc (unrated = 0), `tconst` breaking ties so the selection
    is deterministic across runs, and return the top `target_titles`."""
    candidates = []
    with gzip.open(basics_path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        assert next(r) == [
            "tconst", "titleType", "primaryTitle", "originalTitle", "isAdult",
            "startYear", "endYear", "runtimeMinutes", "genres",
        ]
        for row in r:
            tconst, ttype, primary, _orig, _adult, start, _end, runtime, genres = row
            if ttype not in ELIGIBLE_TITLE_TYPES:
                continue
            avg, votes = ratings.get(tconst, (None, 0))
            candidates.append((votes, tconst, ttype, primary, start, runtime, genres, avg))
    log(f"basics: {len(candidates):,} eligible titles scanned")
    candidates.sort(key=lambda c: (-c[0], c[1]))
    chosen = candidates[:target_titles]
    titles = {}
    for votes, tconst, ttype, primary, start, runtime, genres, avg in chosen:
        titles[tconst] = {
            "tconst": tconst, "titleType": ttype, "primaryTitle": primary,
            "startYear": start, "runtimeMinutes": runtime, "genres": genres,
            "numVotes": votes, "averageRating": avg,
        }
    log(f"titles selected: {len(titles):,} (min votes {chosen[-1][0]:,})")
    return titles


def parse_characters(field):
    """`characters` is a JSON array like `["Bruce Wayne","Batman"]`, or `\\N`. Malformed rows are
    dropped rather than guessed at -- a character name is a node key here, so a bad parse would
    mint a junk node."""
    if field == NA or not field:
        return []
    try:
        v = json.loads(field)
    except (ValueError, TypeError):
        return []
    if not isinstance(v, list):
        return []
    # Tabs would corrupt the output TSV; newlines likewise. Both are absent from IMDB data, but a
    # character name is free text, so this is checked rather than assumed.
    return [c.strip() for c in v if isinstance(c, str) and c.strip() and "\t" not in c and "\n" not in c]


def scan_principals(principals_path, titles, credits_tmp, max_characters):
    """One pass over the 780 MiB principals file. Streams credit rows to `credits_tmp`, and returns
    the referenced person set plus the character vocabulary and the (person, character, title)
    triples that back `PLAYED`/`APPEARS_IN`."""
    persons = set()
    characters = {}
    char_edges = []
    kept = 0
    with gzip.open(principals_path, "rt", encoding="utf-8", newline="") as f, \
            credits_tmp.open("w", newline="") as out:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        w = csv.writer(out, **TSV)
        assert next(r) == ["tconst", "ordering", "nconst", "category", "job", "characters"]
        for i, row in enumerate(r):
            if i and i % 20_000_000 == 0:
                log(f"principals: scanned {i:,} rows, kept {kept:,} credits")
            tconst, ordering, nconst, category, _job, characters_field = row
            if tconst not in titles:
                continue
            reltype = CATEGORY_TO_RELTYPE.get(category)
            if reltype is None:
                continue
            w.writerow([tconst, nconst, reltype, category, ordering, characters_field])
            persons.add(nconst)
            kept += 1
            for name in parse_characters(characters_field):
                if name not in characters:
                    if len(characters) >= max_characters:
                        continue
                    characters[name] = len(characters)
                char_edges.append((nconst, name, tconst))
    log(f"principals: {kept:,} credits, {len(persons):,} persons, "
        f"{len(characters):,} characters, {len(char_edges):,} character credits")
    return persons, characters, char_edges


def collect_person_rows(names_path, persons):
    """Person rows plus the profession vocabulary and raw `knownForTitles`, in one pass."""
    rows = {}
    professions = {}
    known_for = {}
    with gzip.open(names_path, "rt", encoding="utf-8", newline="") as f:
        r = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        assert next(r) == [
            "nconst", "primaryName", "birthYear", "deathYear",
            "primaryProfession", "knownForTitles",
        ]
        for nconst, name, birth, _death, profession, known in r:
            if nconst not in persons:
                continue
            rows[nconst] = {
                "nconst": nconst, "primaryName": name,
                "birthYear": birth, "primaryProfession": profession,
            }
            for p in (profession.split(",") if profession != NA else []):
                if p:
                    professions.setdefault(p, len(professions))
            if known != NA and known:
                known_for[nconst] = [t for t in known.split(",") if t]
            if len(rows) == len(persons):
                break
    log(f"names: {len(rows):,}/{len(persons):,} persons resolved, "
        f"{len(professions):,} professions")
    return rows, professions, known_for


def opt(s):
    return "" if s == NA else s


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--target-titles", type=int, default=576_000)
    ap.add_argument("--max-characters", type=int, default=1_500_000,
                    help="cap on distinct Character nodes (the long-tail node family)")
    # Three families are multi-valued per row and explode: uncapped at 576k titles they contribute
    # ~11M edges on their own, which would put total edges near 24M while node count stayed at 4M.
    # Capping them keeps each relationship type present and exercised without letting any single
    # one dominate the edge budget. APPEARS_IN is instead deduplicated to one edge per Character,
    # since its job is to keep the 1.5M Character nodes connected rather than to add volume.
    ap.add_argument("--max-known-for", type=int, default=100_000)
    ap.add_argument("--max-played", type=int, default=100_000)
    ap.add_argument("--max-has-profession", type=int, default=100_000)
    args = ap.parse_args()

    raw, out = Path(args.raw_dir), Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    ratings = read_ratings(raw / "title.ratings.tsv.gz")
    titles = select_titles(raw / "title.basics.tsv.gz", ratings, args.target_titles)
    del ratings

    credits_tmp = out / "_credits.raw.tsv"
    persons, characters, char_edges = scan_principals(
        raw / "title.principals.tsv.gz", titles, credits_tmp, args.max_characters
    )
    person_rows, professions, known_for = collect_person_rows(
        raw / "name.basics.tsv.gz", persons
    )
    del persons

    # ---- node files -------------------------------------------------------------------------
    with (out / "titles.tsv").open("w", newline="") as f:
        w = csv.writer(f, **TSV)
        w.writerow(["tconst", "primaryTitle", "titleType", "startYear",
                    "runtimeMinutes", "genres", "numVotes", "averageRating"])
        for t in titles.values():
            w.writerow([t["tconst"], t["primaryTitle"], t["titleType"], opt(t["startYear"]),
                        opt(t["runtimeMinutes"]), t["genres"], t["numVotes"],
                        "" if t["averageRating"] is None else t["averageRating"]])

    with (out / "persons.tsv").open("w", newline="") as f:
        w = csv.writer(f, **TSV)
        w.writerow(["nconst", "primaryName", "birthYear", "primaryProfession"])
        for p in person_rows.values():
            w.writerow([p["nconst"], p["primaryName"], opt(p["birthYear"]),
                        opt(p["primaryProfession"])])

    # Dimension + character nodes share one generic `(kind, key, name)` file, so the loader needs a
    # single extra phase rather than one per label.
    genres, title_types, years = {}, {}, {}
    for t in titles.values():
        title_types.setdefault(t["titleType"], len(title_types))
        if t["genres"] != NA and t["genres"]:
            for g in t["genres"].split(","):
                if g:
                    genres.setdefault(g, len(genres))
        if t["startYear"] != NA and t["startYear"]:
            years.setdefault(t["startYear"], len(years))
    for p in person_rows.values():
        if p["birthYear"] != NA and p["birthYear"]:
            years.setdefault(p["birthYear"], len(years))

    n_dims = 0
    with (out / "dims.tsv").open("w", newline="") as f:
        w = csv.writer(f, **TSV)
        w.writerow(["kind", "key", "name"])
        for kind, vocab in (("TitleType", title_types), ("Genre", genres),
                            ("Year", years), ("Profession", professions),
                            ("Character", characters)):
            for key in vocab:
                w.writerow([kind, key, key])
                n_dims += 1
    log(f"dims: {n_dims:,} nodes "
        f"(TitleType {len(title_types)}, Genre {len(genres)}, Year {len(years)}, "
        f"Profession {len(professions)}, Character {len(characters):,})")

    # ---- edge files -------------------------------------------------------------------------
    # Credit edges, filtered to persons that actually resolved in name.basics.
    n_credits = 0
    with credits_tmp.open(newline="") as src, (out / "edges.tsv").open("w", newline="") as f:
        r = csv.reader(src, delimiter="\t", quoting=csv.QUOTE_NONE)
        w = csv.writer(f, **TSV)
        w.writerow(["tconst", "nconst", "reltype", "category", "ordering", "characters"])
        for row in r:
            if row[1] not in person_rows:
                continue
            w.writerow(row)
            n_credits += 1
    credits_tmp.unlink()

    counts = {}
    with (out / "edges_extra.tsv").open("w", newline="") as f:
        w = csv.writer(f, **TSV)
        w.writerow(["src_kind", "src_key", "dst_kind", "dst_key", "reltype"])

        def emit(sk, s, dk, d, rt):
            w.writerow([sk, s, dk, d, rt])
            counts[rt] = counts.get(rt, 0) + 1

        for t in titles.values():
            emit("Title", t["tconst"], "TitleType", t["titleType"], "OF_TYPE")
            if t["genres"] != NA and t["genres"]:
                for g in t["genres"].split(","):
                    if g:
                        emit("Title", t["tconst"], "Genre", g, "IN_GENRE")
            if t["startYear"] != NA and t["startYear"]:
                emit("Title", t["tconst"], "Year", t["startYear"], "RELEASED_IN")
        for p in person_rows.values():
            if p["birthYear"] != NA and p["birthYear"]:
                emit("Person", p["nconst"], "Year", p["birthYear"], "BORN_IN")
            if p["primaryProfession"] != NA and p["primaryProfession"]:
                for prof in p["primaryProfession"].split(","):
                    if prof and counts.get("HAS_PROFESSION", 0) < args.max_has_profession:
                        emit("Person", p["nconst"], "Profession", prof, "HAS_PROFESSION")
        for nconst, tlist in known_for.items():
            for tconst in tlist:
                # in-set only: a KNOWN_FOR to a title outside the selection has no endpoint
                if tconst in titles and counts.get("KNOWN_FOR", 0) < args.max_known_for:
                    emit("Person", nconst, "Title", tconst, "KNOWN_FOR")
        # APPEARS_IN: exactly one per Character, so every Character node is reachable but the
        # 1.5M-strong family costs 1.5M edges rather than 4.3M. PLAYED is deduplicated to distinct
        # (person, character) pairs and capped -- the raw credit list repeats a pairing once per
        # title, which is volume without new structure.
        appeared = set()
        played = set()
        for nconst, name, tconst in char_edges:
            if nconst not in person_rows or name not in characters:
                continue
            if name not in appeared:
                appeared.add(name)
                emit("Character", name, "Title", tconst, "APPEARS_IN")
            if (nconst, name) not in played and len(played) < args.max_played:
                played.add((nconst, name))
                emit("Person", nconst, "Character", name, "PLAYED")

    n_extra = sum(counts.values())
    total_nodes = len(titles) + len(person_rows) + n_dims
    total_edges = n_credits + n_extra
    log("")
    log(f"NODES {total_nodes:,}  = Title {len(titles):,} + Person {len(person_rows):,} "
        f"+ dims {n_dims:,}")
    log(f"EDGES {total_edges:,}  = credits {n_credits:,} + extra {n_extra:,}")
    for rt, n in sorted(counts.items(), key=lambda kv: -kv[1]):
        log(f"    {rt:<16}{n:>12,}")
    # 7 = Title + Person + the five dimension labels; 8 credit reltypes + the emitted extras.
    log(f"labels=7 reltypes={8 + len(counts)}")


if __name__ == "__main__":
    main()
