//! Load the real IMDB-derived dataset (`bench/py/imdb_prepare.py`'s three TSVs) into a fresh Grax
//! database through the direct `WriteTxn::ingest` storage API, for `bench/run-imdb.sh`.
//!
//! Schema, identical to the Neo4j loader (`bench/py/load_imdb_neo4j.py`) and to the statement-path IMDB loader:
//!
//! ```text
//! (:Title {tconst, primaryTitle, titleType, startYear, runtimeMinutes, genres, numVotes,
//!          averageRating})
//! (:Person {nconst, primaryName, birthYear, primaryProfession})
//! (:Person)-[:ACTED_IN|DIRECTED|WROTE|PRODUCED|COMPOSED|SHOT|EDITED|DESIGNED
//!            {category, ordering, characters}]->(:Title)
//! ```
//!
//! Phases, each its own timed window: title nodes, person nodes, the `(Title, tconst)` and
//! `(Person, nconst)` indexes (timed until online), then the credit edges. Node phases commit one
//! `ingest` call of `--batch` nodes per transaction and keep the ids the engine assigned, so the edge
//! phase resolves each row's endpoints by key without a lookup. Edge rows commit `--batch` per
//! transaction in file order.
//!
//! TSV fields are split on tabs and taken verbatim, exactly as the Neo4j loader reads them
//! (`QUOTE_NONE`, no escape character), so both engines store the same text. An empty optional
//! numeric field is left off the entity, not stored as zero.
//!
//! Every phase boundary samples the physical-write counters of the volume named by `--device`
//! (`/proc/self/io` and `/proc/diskstats`, Linux only). A counter that cannot be read fails the run before
//! any report is published; a write-amplification result is never built from a missing counter.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::{Database, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::IndexState;
use graxbench::{create_db, phase_amplification, read_counters, Budget};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const RELTYPES: [&str; 8] = [
    "ACTED_IN", "DIRECTED", "WROTE", "PRODUCED", "COMPOSED", "SHOT", "EDITED", "DESIGNED",
];
const TITLES_HEADER: [&str; 8] = [
    "tconst",
    "primaryTitle",
    "titleType",
    "startYear",
    "runtimeMinutes",
    "genres",
    "numVotes",
    "averageRating",
];
const PERSONS_HEADER: [&str; 4] = ["nconst", "primaryName", "birthYear", "primaryProfession"];
const EDGES_HEADER: [&str; 6] = [
    "tconst",
    "nconst",
    "reltype",
    "category",
    "ordering",
    "characters",
];

#[derive(Debug)]
struct Args {
    db: String,
    titles: PathBuf,
    persons: PathBuf,
    edges: PathBuf,
    batch: usize,
    ceiling_mib: usize,
    cache_mib: usize,
    device: String,
    out: Option<PathBuf>,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let mut parsed = Args {
        db: concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb-grax.db").to_string(),
        titles: PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../data/imdb/csv/titles.tsv"
        )),
        persons: PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../data/imdb/csv/persons.tsv"
        )),
        edges: PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../data/imdb/csv/edges.tsv"
        )),
        batch: 10_000,
        ceiling_mib: 11 * 1024,
        cache_mib: 4 * 1024,
        device: "nvme1n1".to_string(),
        out: None,
    };
    let positive = |flag: &str, value: &str| -> Result<usize, String> {
        match value.parse::<usize>() {
            Ok(0) => Err(format!("{flag} must be positive")),
            Ok(n) => Ok(n),
            Err(e) => Err(format!("{flag} {value:?}: {e}")),
        }
    };
    let mut it = args.into_iter();
    while let Some(flag) = it.next() {
        let value = it
            .next()
            .ok_or_else(|| format!("{flag} requires a value"))?;
        match flag.as_str() {
            "--db" => parsed.db = value,
            "--titles" => parsed.titles = PathBuf::from(value),
            "--persons" => parsed.persons = PathBuf::from(value),
            "--edges" => parsed.edges = PathBuf::from(value),
            "--batch" => parsed.batch = positive(&flag, &value)?,
            "--ceiling-mib" => parsed.ceiling_mib = positive(&flag, &value)?,
            "--cache-mib" => parsed.cache_mib = positive(&flag, &value)?,
            "--device" => parsed.device = value,
            "--out" => parsed.out = Some(PathBuf::from(value)),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(parsed)
}

/// The data rows of one prepared TSV, after checking its header. A short or long row, or an
/// unreadable file, panics: a load from a malformed input must not publish anything.
fn tsv_rows<const N: usize>(
    path: &Path,
    header: [&str; N],
) -> impl Iterator<Item = [String; N]> + use<N> {
    let path = path.to_path_buf();
    let file = std::fs::File::open(&path)
        .unwrap_or_else(|e| panic!("cannot open {}: {e}", path.display()));
    let mut lines = BufReader::new(file).lines().enumerate();
    let first = lines
        .next()
        .map(|(_, line)| line.unwrap_or_else(|e| panic!("read {}: {e}", path.display())));
    let expected = header.join("\t");
    assert_eq!(
        first.as_deref(),
        Some(expected.as_str()),
        "{}: unexpected header",
        path.display()
    );
    lines.map(move |(index, line)| {
        let line = line.unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let fields: Vec<String> = line.split('\t').map(str::to_owned).collect();
        fields.try_into().unwrap_or_else(|fields: Vec<String>| {
            panic!(
                "{} line {}: expected {N} fields, found {}",
                path.display(),
                index + 1,
                fields.len()
            )
        })
    })
}

/// An optional integer field: empty means no property. A non-empty unparsable value is a malformed input.
fn opt_int(field: &str) -> Option<Value> {
    (!field.is_empty()).then(|| {
        Value::Int(
            field
                .parse()
                .unwrap_or_else(|e| panic!("integer field {field:?}: {e}")),
        )
    })
}

/// An optional float field: empty means no property.
fn opt_float(field: &str) -> Option<Value> {
    (!field.is_empty()).then(|| {
        Value::Float(
            field
                .parse()
                .unwrap_or_else(|e| panic!("float field {field:?}: {e}")),
        )
    })
}

/// The interned ids the IMDB schema uses.
struct Dict {
    title: grax::LabelId,
    person: grax::LabelId,
    tconst: PropKeyId,
    primary_title: PropKeyId,
    title_type: PropKeyId,
    start_year: PropKeyId,
    runtime_minutes: PropKeyId,
    genres: PropKeyId,
    num_votes: PropKeyId,
    average_rating: PropKeyId,
    nconst: PropKeyId,
    primary_name: PropKeyId,
    birth_year: PropKeyId,
    primary_profession: PropKeyId,
    category: PropKeyId,
    ordering: PropKeyId,
    characters: PropKeyId,
    reltypes: HashMap<&'static str, RelTypeId>,
}

fn intern(db: &Database) -> Dict {
    let w = db.storage().begin_write().expect("begin write");
    let key = |name: &str| w.intern_propkey(name).expect("intern property key");
    let dict = Dict {
        title: w.intern_label("Title").expect("intern label"),
        person: w.intern_label("Person").expect("intern label"),
        tconst: key("tconst"),
        primary_title: key("primaryTitle"),
        title_type: key("titleType"),
        start_year: key("startYear"),
        runtime_minutes: key("runtimeMinutes"),
        genres: key("genres"),
        num_votes: key("numVotes"),
        average_rating: key("averageRating"),
        nconst: key("nconst"),
        primary_name: key("primaryName"),
        birth_year: key("birthYear"),
        primary_profession: key("primaryProfession"),
        category: key("category"),
        ordering: key("ordering"),
        characters: key("characters"),
        reltypes: RELTYPES
            .iter()
            .map(|name| (*name, w.intern_reltype(name).expect("intern reltype")))
            .collect(),
    };
    w.commit().expect("commit dictionary");
    dict
}

/// Commit `rows` in `batch`-node `ingest` transactions under `label`, keyed by the row's first field.
fn ingest_nodes<const N: usize>(
    db: &Database,
    label: grax::LabelId,
    rows: impl Iterator<Item = [String; N]>,
    batch: usize,
    props: impl Fn(&[String; N]) -> PropMap,
    phase: &str,
) -> HashMap<String, NodeId> {
    let started = Instant::now();
    let mut ids = HashMap::new();
    let flush = |chunk: &mut Vec<[String; N]>, ids: &mut HashMap<String, NodeId>| {
        if chunk.is_empty() {
            return;
        }
        let w = db.storage().begin_write().expect("begin write");
        let mut created = Vec::with_capacity(chunk.len());
        w.ingest(|b| {
            for row in chunk.iter() {
                created.push(b.create_node(vec![label], props(row))?);
            }
            Ok(())
        })
        .unwrap_or_else(|e| panic!("ingest {phase}: {e}"));
        w.commit().unwrap_or_else(|e| panic!("commit {phase}: {e}"));
        for (mut row, id) in chunk.drain(..).zip(created) {
            let key = std::mem::take(&mut row[0]);
            assert!(
                ids.insert(key.clone(), id).is_none(),
                "duplicate {phase} key {key}"
            );
        }
        if ids.len().is_multiple_of(batch.saturating_mul(10)) {
            eprintln!(
                "{phase} {} {:.0}/s",
                ids.len(),
                ids.len() as f64 / started.elapsed().as_secs_f64()
            );
        }
    };
    let mut chunk = Vec::with_capacity(batch);
    for row in rows {
        chunk.push(row);
        if chunk.len() == batch {
            flush(&mut chunk, &mut ids);
        }
    }
    flush(&mut chunk, &mut ids);
    ids
}

fn load_titles(db: &Database, d: &Dict, path: &Path, batch: usize) -> HashMap<String, NodeId> {
    ingest_nodes(
        db,
        d.title,
        tsv_rows(path, TITLES_HEADER),
        batch,
        |r| {
            let mut p = PropMap::new();
            p.insert(d.tconst, Value::Str(r[0].clone()));
            p.insert(d.primary_title, Value::Str(r[1].clone()));
            p.insert(d.title_type, Value::Str(r[2].clone()));
            for (key, value) in [
                (d.start_year, opt_int(&r[3])),
                (d.runtime_minutes, opt_int(&r[4])),
                (d.num_votes, opt_int(&r[6])),
                (d.average_rating, opt_float(&r[7])),
            ] {
                if let Some(value) = value {
                    p.insert(key, value);
                }
            }
            p.insert(d.genres, Value::Str(r[5].clone()));
            p
        },
        "titles",
    )
}

fn load_persons(db: &Database, d: &Dict, path: &Path, batch: usize) -> HashMap<String, NodeId> {
    ingest_nodes(
        db,
        d.person,
        tsv_rows(path, PERSONS_HEADER),
        batch,
        |r| {
            let mut p = PropMap::new();
            p.insert(d.nconst, Value::Str(r[0].clone()));
            p.insert(d.primary_name, Value::Str(r[1].clone()));
            if let Some(year) = opt_int(&r[2]) {
                p.insert(d.birth_year, year);
            }
            p.insert(d.primary_profession, Value::Str(r[3].clone()));
            p
        },
        "persons",
    )
}

/// Register the `(Title, tconst)` and `(Person, nconst)` indexes and wait until both are online,
/// for at most two hours (the Neo4j counterpart's `awaitIndexes(7200)`). A target that leaves the
/// building state other than by coming online fails the load.
/// The edge phase does not need them (it resolves endpoints from the node phase's ids); every
/// later reader of this database does, so they are built, and timed, as part of the load.
fn build_indexes(db: &Database, d: &Dict) {
    db.create_index(d.title, d.tconst).expect("create index");
    db.create_index(d.person, d.nconst).expect("create index");
    let deadline = Instant::now() + Duration::from_secs(7200);
    loop {
        let views = db.indexes().expect("list indexes");
        let state = |label: &str, property: &str| {
            views
                .value()
                .iter()
                .find(|v| v.label == label && v.property == property)
                .map(|v| v.state)
        };
        let targets = [state("Title", "tconst"), state("Person", "nconst")];
        if targets.iter().all(|s| *s == Some(IndexState::Online)) {
            return;
        }
        for target in targets {
            assert!(
                matches!(target, Some(IndexState::Building | IndexState::Online)),
                "index build failed: {target:?}"
            );
        }
        assert!(Instant::now() < deadline, "indexes not online after 7200 s");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Commit the credit edges, `batch` per `ingest` transaction, in file order.
fn load_edges(
    db: &Database,
    d: &Dict,
    path: &Path,
    batch: usize,
    titles: &HashMap<String, NodeId>,
    persons: &HashMap<String, NodeId>,
) -> usize {
    let started = Instant::now();
    let mut loaded = 0usize;
    let mut flush = |chunk: &mut Vec<[String; 6]>| {
        if chunk.is_empty() {
            return;
        }
        let w = db.storage().begin_write().expect("begin write");
        w.ingest(|b| {
            for [tconst, nconst, reltype, category, ordering, characters] in chunk.iter() {
                let title = titles
                    .get(tconst)
                    .unwrap_or_else(|| panic!("edge to unknown title {tconst}"));
                let person = persons
                    .get(nconst)
                    .unwrap_or_else(|| panic!("edge from unknown person {nconst}"));
                let rel = d
                    .reltypes
                    .get(reltype.as_str())
                    .unwrap_or_else(|| panic!("unknown reltype {reltype}"));
                let mut p = PropMap::new();
                p.insert(d.category, Value::Str(category.clone()));
                if let Some(ordering) = opt_int(ordering) {
                    p.insert(d.ordering, ordering);
                }
                p.insert(d.characters, Value::Str(characters.clone()));
                b.create_edge(*person, *title, *rel, p)?;
            }
            Ok(())
        })
        .expect("ingest edges");
        w.commit().expect("commit edges");
        loaded += chunk.len();
        chunk.clear();
        if loaded.is_multiple_of(batch.saturating_mul(10)) {
            eprintln!(
                "edges {loaded} {:.0}/s",
                loaded as f64 / started.elapsed().as_secs_f64()
            );
        }
    };
    let mut chunk = Vec::with_capacity(batch);
    for row in tsv_rows(path, EDGES_HEADER) {
        chunk.push(row);
        if chunk.len() == batch {
            flush(&mut chunk);
        }
    }
    flush(&mut chunk);
    loaded
}

/// `(Title nodes, Person nodes, relationships)` actually stored.
fn verify(db: &Database) -> (u64, u64, u64) {
    let session = db.session();
    let count = |statement: &str| match &session
        .run(statement, HashMap::new())
        .expect("verification count")
        .rows[0][0]
    {
        grax::ResultCell::Value(Value::Int(n)) => *n as u64,
        other => panic!("expected a count, got {other:?}"),
    };
    (
        count("MATCH (t:Title) RETURN count(*)"),
        count("MATCH (p:Person) RETURN count(*)"),
        db.storage()
            .snapshot_read()
            .expect("snapshot read")
            .edge_count()
            .expect("edge count"),
    )
}

/// Load the dataset into a fresh database at `args.db` and return the report. Every failure,
/// including a physical-write counter that cannot be read, panics before anything is published.
fn run(args: &Args) -> serde_json::Value {
    let db_path = args.db.clone();
    let device = args.device.clone();
    let batch = args.batch;
    let budget = Budget {
        ceiling_mib: args.ceiling_mib,
        cache_mib: args.cache_mib,
    };
    let db = create_db(&db_path, budget, grax_storage::WriteLimits::default());
    let d = intern(&db);

    let c_start = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let t0 = Instant::now();
    let titles = load_titles(&db, &d, &args.titles, batch);
    let c_after_titles = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let title_secs = t0.elapsed().as_secs_f64();
    let n_titles = titles.len();
    eprintln!("titles done: {n_titles} in {title_secs:.1}s");

    let t1 = Instant::now();
    let persons = load_persons(&db, &d, &args.persons, batch);
    let c_after_persons = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let person_secs = t1.elapsed().as_secs_f64();
    let n_persons = persons.len();
    eprintln!("persons done: {n_persons} in {person_secs:.1}s");

    let t2 = Instant::now();
    build_indexes(&db, &d);
    let c_after_index = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let index_secs = t2.elapsed().as_secs_f64();
    eprintln!("indexes done in {index_secs:.1}s");

    let t3 = Instant::now();
    let n_edges = load_edges(&db, &d, &args.edges, batch, &titles, &persons);
    let c_after_edges = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let edge_secs = t3.elapsed().as_secs_f64();
    eprintln!("edges done: {n_edges} in {edge_secs:.1}s");

    let (verified_titles, verified_persons, verified_edges) = verify(&db);
    assert_eq!(verified_titles, n_titles as u64, "verified Title nodes");
    assert_eq!(verified_persons, n_persons as u64, "verified Person nodes");
    assert_eq!(verified_edges, n_edges as u64, "verified relationships");

    let file_bytes =
        grax_storage::database_physical_bytes(&db_path).expect("measure database physical bytes");
    let amplification = serde_json::json!({
        "device": device,
        "titles": phase_amplification("titles", c_start, c_after_titles).expect("compute write amplification"),
        "persons": phase_amplification("persons", c_after_titles, c_after_persons).expect("compute write amplification"),
        "index": phase_amplification("index", c_after_persons, c_after_index).expect("compute write amplification"),
        "edges": phase_amplification("edges", c_after_index, c_after_edges).expect("compute write amplification"),
        "whole_load": phase_amplification("whole load", c_start, c_after_edges).expect("compute write amplification"),
    });
    let report = serde_json::json!({
        "dataset": "imdb",
        "engine": "grax",
        "mode": "ingest",
        "write_amplification": amplification,
        "titles": n_titles,
        "persons": n_persons,
        "edges": n_edges,
        "batch": batch,
        "memory": {"ceiling_mib": budget.ceiling_mib, "store_cache_mib": budget.cache_mib},
        "title_secs": title_secs,
        "title_rate_per_sec": n_titles as f64 / title_secs,
        "person_secs": person_secs,
        "person_rate_per_sec": n_persons as f64 / person_secs,
        "index_secs": index_secs,
        "edge_secs": edge_secs,
        "edge_rate_per_sec": n_edges as f64 / edge_secs,
        "total_secs": title_secs + person_secs + index_secs + edge_secs,
        "db_bytes": file_bytes,
        "verified": {"titles": verified_titles, "persons": verified_persons, "edges": verified_edges},
    });
    drop(db);
    report
}

fn remove_stale_output(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!(
            "cannot remove stale output {}: {e}",
            path.display()
        )),
    }
}

fn atomic_write(path: &Path, text: &str) -> Result<(), String> {
    let name = path
        .file_name()
        .ok_or_else(|| format!("output path has no file name: {}", path.display()))?;
    let temporary = path.with_file_name(format!(
        ".{}.{}.tmp",
        name.to_string_lossy(),
        std::process::id()
    ));
    let written = (|| {
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        match path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            Some(parent) => std::fs::File::open(parent)?.sync_all(),
            None => std::fs::File::open(".")?.sync_all(),
        }
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written.map_err(|e| format!("cannot publish {}: {e}", path.display()))
}

/// Remove a stale `--out`, load, then publish. A panic anywhere in the load leaves no report.
fn load_and_publish(args: &Args) -> Result<String, String> {
    if let Some(out) = &args.out {
        remove_stale_output(out)?;
    }
    let report = run(args);
    let text = serde_json::to_string_pretty(&report).expect("serialize report");
    if let Some(out) = &args.out {
        atomic_write(out, &text)?;
    }
    Ok(text)
}

fn main() {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("imdb-load: {e}");
            std::process::exit(2);
        }
    };
    match load_and_publish(&args) {
        Ok(text) => println!("{text}"),
        Err(e) => {
            eprintln!("imdb-load: {e}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax::ResultCell;
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    /// The shared IMDB fixture, identical in both IMDB loaders' tests (`imdb-load.rs` and the
    /// statement-path loader). It covers empty optional numeric fields, a doubled backslash and a `\\N` as
    /// `imdb_prepare.py` writes them, fields with commas and quotes, CRLF line endings (the Python
    /// `csv` default) in the titles file, a person with no credits, and four relationship types. At
    /// the tests' batch size of 2, the odd-sized phases (titles, edges) end on a partial batch.
    const FIXTURE_TITLES: &str = "tconst\tprimaryTitle\ttitleType\tstartYear\truntimeMinutes\tgenres\tnumVotes\taverageRating\r
tt001\tThe First\tmovie\t1994\t142\tDrama\t2900000\t9.3\r
tt002\tTom\\\\Jerry\ttvSeries\t\t\tAnimation,Comedy\t1200\t7.5\r
tt003\tThird, \"Quoted\"\tshort\t2001\t\t\\\\N\t15\t6\r
";
    const FIXTURE_PERSONS: &str = "nconst\tprimaryName\tbirthYear\tprimaryProfession
nm001\tAda One\t1960\tactor,producer
nm002\tBo Two\t\tdirector
nm003\tCy Three\t1985\twriter
nm004\tDi Four\t1990\tactress
";
    const FIXTURE_EDGES: &str = "tconst\tnconst\treltype\tcategory\tordering\tcharacters
tt001\tnm001\tACTED_IN\tactor\t1\t[\"Red, the Narrator\"]
tt001\tnm002\tDIRECTED\tdirector\t2\t\\\\N
tt002\tnm001\tPRODUCED\tproducer\t\t
tt002\tnm003\tWROTE\twriter\t3\t
tt003\tnm001\tACTED_IN\tself\t4\t[\"Himself\"]
";
    /// The canonical stored graph the fixture must load to, in both IMDB loaders: per entity, its
    /// sorted labels and sorted stored property keys (so an empty optional field must be no
    /// property, not a stored null), then every property value.
    const FIXTURE_DIGEST: [&str; 12] = [
        "Person|Str(\"nm001\")|[Str(\"Person\")]|[Str(\"birthYear\"),Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Str(\"Ada One\")|Int(1960)|Str(\"actor,producer\")",
        "Person|Str(\"nm002\")|[Str(\"Person\")]|[Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Str(\"Bo Two\")|Null|Str(\"director\")",
        "Person|Str(\"nm003\")|[Str(\"Person\")]|[Str(\"birthYear\"),Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Str(\"Cy Three\")|Int(1985)|Str(\"writer\")",
        "Person|Str(\"nm004\")|[Str(\"Person\")]|[Str(\"birthYear\"),Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Str(\"Di Four\")|Int(1990)|Str(\"actress\")",
        "Rel|ACTED_IN|Str(\"nm001\")|Str(\"tt001\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"actor\")|Int(1)|Str(\"[\\\"Red, the Narrator\\\"]\")",
        "Rel|ACTED_IN|Str(\"nm001\")|Str(\"tt003\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"self\")|Int(4)|Str(\"[\\\"Himself\\\"]\")",
        "Rel|DIRECTED|Str(\"nm002\")|Str(\"tt001\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"director\")|Int(2)|Str(\"\\\\\\\\N\")",
        "Rel|PRODUCED|Str(\"nm001\")|Str(\"tt002\")|[Str(\"category\"),Str(\"characters\")]|Str(\"producer\")|Null|Str(\"\")",
        "Rel|WROTE|Str(\"nm003\")|Str(\"tt002\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"writer\")|Int(3)|Str(\"\")",
        "Title|Str(\"tt001\")|[Str(\"Title\")]|[Str(\"averageRating\"),Str(\"genres\"),Str(\"numVotes\"),Str(\"primaryTitle\"),Str(\"runtimeMinutes\"),Str(\"startYear\"),Str(\"tconst\"),Str(\"titleType\")]|Str(\"The First\")|Str(\"movie\")|Int(1994)|Int(142)|Str(\"Drama\")|Int(2900000)|Float(9.3)",
        "Title|Str(\"tt002\")|[Str(\"Title\")]|[Str(\"averageRating\"),Str(\"genres\"),Str(\"numVotes\"),Str(\"primaryTitle\"),Str(\"tconst\"),Str(\"titleType\")]|Str(\"Tom\\\\\\\\Jerry\")|Str(\"tvSeries\")|Null|Null|Str(\"Animation,Comedy\")|Int(1200)|Float(7.5)",
        "Title|Str(\"tt003\")|[Str(\"Title\")]|[Str(\"averageRating\"),Str(\"genres\"),Str(\"numVotes\"),Str(\"primaryTitle\"),Str(\"startYear\"),Str(\"tconst\"),Str(\"titleType\")]|Str(\"Third, \\\"Quoted\\\"\")|Str(\"short\")|Int(2001)|Null|Str(\"\\\\\\\\N\")|Int(15)|Float(6.0)",
    ];

    struct Fixture {
        dir: PathBuf,
        authority: TemporaryCleanupAuthority,
    }

    impl Fixture {
        fn new(tag: &str) -> Fixture {
            let dir = std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(format!("grax-imdb-load-{tag}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("titles.tsv"), FIXTURE_TITLES).unwrap();
            std::fs::write(dir.join("persons.tsv"), FIXTURE_PERSONS).unwrap();
            std::fs::write(dir.join("edges.tsv"), FIXTURE_EDGES).unwrap();
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("grax-imdb-load-unit").unwrap(),
            );
            Fixture { dir, authority }
        }

        fn db(&self) -> String {
            self.authority.path().unwrap().to_str().unwrap().to_owned()
        }

        fn args(&self, extra: &[&str]) -> Args {
            let db = self.db();
            let paths = ["titles", "persons", "edges"].map(|name| {
                self.dir
                    .join(format!("{name}.tsv"))
                    .to_str()
                    .unwrap()
                    .to_owned()
            });
            let mut values = vec![
                "--db",
                db.as_str(),
                "--titles",
                paths[0].as_str(),
                "--persons",
                paths[1].as_str(),
                "--edges",
                paths[2].as_str(),
                "--batch",
                "2",
                // 384 MiB: the 256 MiB write lane, the 32 MiB cache and the 1 MiB floor need 289.
                "--ceiling-mib",
                "384",
                "--cache-mib",
                "32",
            ];
            values.extend_from_slice(extra);
            parse_args(values.into_iter().map(str::to_owned)).unwrap()
        }

        fn finish(self) {
            let path = self.authority.path().unwrap();
            if path.exists() {
                grax_storage::destroy_database(&path).unwrap();
            }
            self.authority.checked_cleanup().unwrap();
            std::fs::remove_dir_all(self.dir).unwrap();
        }
    }

    fn budget() -> Budget {
        Budget {
            ceiling_mib: 384,
            cache_mib: 32,
        }
    }

    /// The canonical, sorted rendering of every stored node and relationship: list cells (labels,
    /// keys) render with their items sorted, since interning order differs between loaders.
    fn digest(db: &Database) -> Vec<String> {
        let session = db.session();
        let render = |value: &Value| match value {
            Value::List(items) => {
                let mut items: Vec<String> = items.iter().map(|v| format!("{v:?}")).collect();
                items.sort();
                format!("[{}]", items.join(","))
            }
            value => format!("{value:?}"),
        };
        let rows = |statement: &str| {
            session
                .run(statement, HashMap::new())
                .unwrap()
                .rows
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|cell| match cell {
                            ResultCell::Value(value) => render(value),
                            other => panic!("expected a value, got {other:?}"),
                        })
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>()
        };
        let mut lines = Vec::new();
        for row in rows(
            "MATCH (t:Title) RETURN t.tconst, labels(t), keys(t), t.primaryTitle, t.titleType, \
             t.startYear, t.runtimeMinutes, t.genres, t.numVotes, t.averageRating",
        ) {
            lines.push(format!("Title|{row}"));
        }
        for row in rows(
            "MATCH (p:Person) RETURN p.nconst, labels(p), keys(p), p.primaryName, p.birthYear, \
             p.primaryProfession",
        ) {
            lines.push(format!("Person|{row}"));
        }
        for reltype in RELTYPES {
            for row in rows(&format!(
                "MATCH (p:Person)-[r:{reltype}]->(t:Title) \
                 RETURN p.nconst, t.tconst, keys(r), r.category, r.ordering, r.characters"
            )) {
                lines.push(format!("Rel|{reltype}|{row}"));
            }
        }
        lines.sort();
        lines
    }

    #[test]
    fn phases_load_the_fixture_to_the_shared_digest_with_online_indexes() {
        let fixture = Fixture::new("phases");
        let args = fixture.args(&[]);
        {
            let db = create_db(&args.db, budget(), grax_storage::WriteLimits::default());
            let d = intern(&db);
            let titles = load_titles(&db, &d, &args.titles, args.batch);
            let persons = load_persons(&db, &d, &args.persons, args.batch);
            build_indexes(&db, &d);
            let edges = load_edges(&db, &d, &args.edges, args.batch, &titles, &persons);
            assert_eq!((titles.len(), persons.len(), edges), (3, 4, 5));
            assert_eq!(verify(&db), (3, 4, 5));
        }
        let reopened = graxbench::open_db(&args.db, budget());
        assert_eq!(digest(&reopened), FIXTURE_DIGEST);
        let views = reopened.indexes().unwrap();
        let mut indexes: Vec<_> = views
            .value()
            .iter()
            .map(|v| (v.label.as_str(), v.property.as_str(), v.state))
            .collect();
        indexes.sort_by_key(|(label, property, _)| (*label, *property));
        assert_eq!(
            indexes,
            [
                ("Person", "nconst", IndexState::Online),
                ("Title", "tconst", IndexState::Online)
            ]
        );
        drop(reopened);
        fixture.finish();
    }

    /// With a device name no `/proc/diskstats` entry carries, the counter source cannot be read on
    /// every platform (no `/proc/self/io` on macOS; no matching device on Linux), so the run fails
    /// closed: it panics, publishes nothing, and has already removed a stale `--out`.
    #[test]
    fn unavailable_counters_fail_closed_without_a_report() {
        let fixture = Fixture::new("counters");
        let out = fixture.dir.join("report.json");
        std::fs::write(&out, b"{\"stale\": true}").unwrap();
        let out_arg = out.to_str().unwrap().to_owned();
        let args = fixture.args(&[
            "--device",
            "definitely-not-a-real-device-9f3b21",
            "--out",
            out_arg.as_str(),
        ]);
        let outcome =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| load_and_publish(&args)));
        let message = match outcome {
            Ok(result) => panic!("the load must fail closed, got {result:?}"),
            Err(payload) => payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default(),
        };
        assert!(
            message.starts_with("read physical-I/O counters"),
            "{message}"
        );
        eprintln!("fail-closed path reached: {message}");
        assert!(!out.exists(), "no report may be published");
        fixture.finish();
    }

    /// `bench/run-imdb.sh` step 3's argument shape.
    #[test]
    fn run_imdb_argument_shape_parses() {
        let args = parse_args(
            [
                "--db",
                "/root/data/imdb-grax.db",
                "--titles",
                "/c/titles.tsv",
                "--persons",
                "/c/persons.tsv",
                "--edges",
                "/c/edges.tsv",
                "--batch",
                "10000",
                "--ceiling-mib",
                "11264",
                "--cache-mib",
                "4096",
                "--out",
                "/r/imdb_load.json",
            ]
            .map(str::to_owned),
        )
        .unwrap();
        assert_eq!(args.db, "/root/data/imdb-grax.db");
        assert_eq!(args.titles, PathBuf::from("/c/titles.tsv"));
        assert_eq!(args.persons, PathBuf::from("/c/persons.tsv"));
        assert_eq!(args.edges, PathBuf::from("/c/edges.tsv"));
        assert_eq!(args.batch, 10_000);
        assert_eq!((args.ceiling_mib, args.cache_mib), (11264, 4096));
        assert_eq!(args.device, "nvme1n1");
        assert_eq!(args.out, Some(PathBuf::from("/r/imdb_load.json")));
    }

    #[test]
    fn malformed_arguments_fail() {
        let cases: [(&[&str], &str); 4] = [
            (&["--bogus", "1"], "unknown argument \"--bogus\""),
            (&["--batch"], "--batch requires a value"),
            (&["--batch", "0"], "--batch must be positive"),
            (&["--cache-mib", "x"], "--cache-mib \"x\""),
        ];
        for (values, needle) in cases {
            let error =
                parse_args(values.iter().map(|value| value.to_string())).expect_err("must fail");
            assert!(error.contains(needle), "{values:?}: {error}");
        }
    }

    /// A wrong header, a short or long row, or an unparsable numeric field panics with a message
    /// naming the defect; the load phases call these readers, so such input fails the run.
    #[test]
    fn malformed_input_fails_with_a_named_defect() {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("grax-imdb-load-malformed-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let header = "nconst\tprimaryName\tbirthYear\tprimaryProfession\n";
        let cases = [
            (
                "header.tsv",
                "nconst\tname\tbirthYear\tprimaryProfession\n".to_owned(),
                "unexpected header",
            ),
            (
                "short.tsv",
                format!("{header}nm1\tA\n"),
                "line 2: expected 4 fields, found 2",
            ),
            (
                "long.tsv",
                format!("{header}nm1\tA\t1\tx\ty\n"),
                "line 2: expected 4 fields, found 5",
            ),
        ];
        let message = |payload: Box<dyn std::any::Any + Send>| {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default()
        };
        let mut failures = Vec::new();
        for (name, text, needle) in &cases {
            let path = dir.join(name);
            std::fs::write(&path, text).unwrap();
            let outcome = std::panic::catch_unwind(|| tsv_rows(&path, PERSONS_HEADER).count());
            match outcome {
                Ok(_) => failures.push(format!("{name}: must fail")),
                Err(payload) => {
                    let got = message(payload);
                    if !got.contains(needle) {
                        failures.push(format!("{name}: {got}"));
                    }
                }
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
        for (field, needle) in [
            ("19x0", "integer field \"19x0\""),
            ("n/a", "float field \"n/a\""),
        ] {
            let outcome = std::panic::catch_unwind(|| {
                if needle.starts_with("integer") {
                    opt_int(field)
                } else {
                    opt_float(field)
                }
            });
            match outcome {
                Ok(value) => failures.push(format!("{field}: must fail, got {value:?}")),
                Err(payload) => {
                    let got = message(payload);
                    if !got.contains(needle) {
                        failures.push(format!("{field}: {got}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
