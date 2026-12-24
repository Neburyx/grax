//! Load the same IMDB-derived dataset as `imdb-load.rs`, but entirely through the query language's
//! `UNWIND` write path instead of the direct `WriteTxn::ingest` storage API -- the Grax-only
//! counterpart of `run-all.sh`'s L2 "transaction parity" comparison (Grax `ingest` vs Neo4j
//! `UNWIND`), except both sides of *this* comparison are Grax: `imdb-load.rs` (direct ingest) vs
//! this binary (`UNWIND ... CREATE`).
//!
//! Node phase: `UNWIND $rows AS r CREATE (:Title {..: r.f, ..})` / `(:Person {..})`, batched.
//! Edge phase: `UNWIND $rows AS r MATCH (p:Person {nconst: r.n}) MATCH (t:Title {tconst: r.t})
//! CREATE (p)-[:<RELTYPE> {category: r.category, ordering: r.ordering, characters: r.characters}]
//! ->(t)`, one statement per (batch, reltype) since a relationship type is a pattern token, not a
//! runtime value -- edges are bucketed by reltype as the file streams past and each bucket flushes
//! independently once it reaches `batch`.
//!
//! Every phase boundary samples the physical-write counters of the volume named by `--device`
//! (`/proc/self/io` and `/proc/diskstats`, Linux only). A counter that cannot be read fails the run
//! before any report is published (a stale `--out` removed first).
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]
use grax::{params, Database, Value};
use grax_storage::IndexState;
use graxbench::{create_db, load_limits, phase_amplification, read_counters, Budget};
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader};
use std::time::{Duration, Instant};

const RELTYPES: &[&str] = &[
    "ACTED_IN", "DIRECTED", "WROTE", "PRODUCED", "COMPOSED", "SHOT", "EDITED", "DESIGNED",
];

const TITLE_CREATE: &str = "UNWIND $rows AS r CREATE (:Title {tconst: r.tconst, \
    primaryTitle: r.primaryTitle, titleType: r.titleType, startYear: r.startYear, \
    runtimeMinutes: r.runtimeMinutes, genres: r.genres, numVotes: r.numVotes, \
    averageRating: r.averageRating})";

const PERSON_CREATE: &str = "UNWIND $rows AS r CREATE (:Person {nconst: r.nconst, \
    primaryName: r.primaryName, birthYear: r.birthYear, primaryProfession: r.primaryProfession})";

fn edge_create_statement(reltype: &str) -> String {
    format!(
        "UNWIND $rows AS r \
         MATCH (p:Person {{nconst: r.n}}) \
         MATCH (t:Title {{tconst: r.t}}) \
         CREATE (p)-[:{reltype} {{category: r.category, ordering: r.ordering, \
         characters: r.characters}}]->(t)"
    )
}

fn opt_int(s: &str) -> Value {
    if s.is_empty() {
        Value::Null
    } else {
        s.parse::<i64>().map(Value::Int).unwrap_or(Value::Null)
    }
}

fn opt_float(s: &str) -> Value {
    if s.is_empty() {
        Value::Null
    } else {
        s.parse::<f64>().map(Value::Float).unwrap_or(Value::Null)
    }
}

/// An optional numeric field as the statement receives it: `parse` maps an empty field to `Null`,
/// which the statement's map literal leaves off the entity. A non-empty field `parse` cannot read
/// is a malformed input and panics, as in `imdb-load.rs` and the Neo4j loader's `int()`/`float()`.
fn numeric(field: &str, parse: fn(&str) -> Value) -> Value {
    let value = parse(field);
    assert!(
        field.is_empty() || !matches!(value, Value::Null),
        "numeric field {field:?} does not parse"
    );
    value
}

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

fn run_unwind(db: &Database, stmt: &str, rows: Vec<Value>) {
    db.session()
        .run(stmt, params! { "rows" => Value::List(rows) })
        .unwrap_or_else(|e| panic!("unwind write failed: {e} :: {stmt}"));
}

#[derive(Debug)]
struct Args {
    db: String,
    titles: std::path::PathBuf,
    persons: std::path::PathBuf,
    edges: std::path::PathBuf,
    batch: usize,
    ceiling_mib: usize,
    cache_mib: usize,
    device: String,
    out: Option<std::path::PathBuf>,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let mut parsed = Args {
        db: concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb-grax-unwind.db").to_string(),
        titles: concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb/csv/titles.tsv").into(),
        persons: concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb/csv/persons.tsv").into(),
        edges: concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb/csv/edges.tsv").into(),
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
            "--titles" => parsed.titles = value.into(),
            "--persons" => parsed.persons = value.into(),
            "--edges" => parsed.edges = value.into(),
            "--batch" => parsed.batch = positive(&flag, &value)?,
            "--ceiling-mib" => parsed.ceiling_mib = positive(&flag, &value)?,
            "--cache-mib" => parsed.cache_mib = positive(&flag, &value)?,
            "--device" => parsed.device = value,
            "--out" => parsed.out = Some(value.into()),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(parsed)
}

/// The data rows of one prepared TSV, after checking its header, split on tabs and taken verbatim
/// (as the Neo4j loader reads them: `QUOTE_NONE`, no escape character). A wrong header, a short or
/// long row, or an unreadable file panics: a load from a malformed input must not publish anything.
fn tsv_rows<const N: usize>(
    path: &std::path::Path,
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

fn row(fields: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
    Value::Map(
        fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// Run `stmt` over `rows` in `batch`-row statements, each its own transaction. Returns the row count.
fn load_batched(
    db: &Database,
    stmt: &str,
    rows: impl Iterator<Item = Value>,
    batch: usize,
    phase: &str,
) -> usize {
    let started = Instant::now();
    let mut loaded = 0usize;
    let mut chunk = Vec::with_capacity(batch);
    for value in rows {
        chunk.push(value);
        if chunk.len() == batch {
            loaded += chunk.len();
            run_unwind(db, stmt, std::mem::take(&mut chunk));
            if loaded.is_multiple_of(batch.saturating_mul(10)) {
                eprintln!(
                    "{phase} {loaded} {:.0}/s",
                    loaded as f64 / started.elapsed().as_secs_f64()
                );
            }
        }
    }
    if !chunk.is_empty() {
        loaded += chunk.len();
        run_unwind(db, stmt, chunk);
    }
    loaded
}

fn load_titles(db: &Database, path: &std::path::Path, batch: usize) -> usize {
    let rows = tsv_rows(path, TITLES_HEADER).map(|r| {
        let [tconst, primary_title, title_type, start_year, runtime, genres, votes, rating] = r;
        row([
            ("tconst", Value::Str(tconst)),
            ("primaryTitle", Value::Str(primary_title)),
            ("titleType", Value::Str(title_type)),
            ("startYear", numeric(&start_year, opt_int)),
            ("runtimeMinutes", numeric(&runtime, opt_int)),
            ("genres", Value::Str(genres)),
            ("numVotes", numeric(&votes, opt_int)),
            ("averageRating", numeric(&rating, opt_float)),
        ])
    });
    load_batched(db, TITLE_CREATE, rows, batch, "titles")
}

fn load_persons(db: &Database, path: &std::path::Path, batch: usize) -> usize {
    let rows = tsv_rows(path, PERSONS_HEADER).map(|r| {
        let [nconst, primary_name, birth_year, profession] = r;
        row([
            ("nconst", Value::Str(nconst)),
            ("primaryName", Value::Str(primary_name)),
            ("birthYear", numeric(&birth_year, opt_int)),
            ("primaryProfession", Value::Str(profession)),
        ])
    });
    load_batched(db, PERSON_CREATE, rows, batch, "persons")
}

/// Register the `(Title, tconst)` and `(Person, nconst)` indexes and wait until both are online,
/// for at most two hours (the Neo4j counterpart's `awaitIndexes(7200)`). A target that leaves the
/// building state other than by coming online fails the load.
fn build_indexes(db: &Database, targets: [(grax::LabelId, grax::PropKeyId); 2]) {
    for (label, property) in targets {
        db.create_index(label, property).expect("create index");
    }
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

/// Bucket the credit rows by relationship type as the file streams past; each bucket runs its own
/// statement once it reaches `batch`, and the remainders run last, in `RELTYPES` order.
fn load_edges(db: &Database, path: &std::path::Path, batch: usize) -> usize {
    let started = Instant::now();
    let statements: HashMap<&str, String> = RELTYPES
        .iter()
        .map(|reltype| (*reltype, edge_create_statement(reltype)))
        .collect();
    let mut buckets: HashMap<&str, Vec<Value>> = HashMap::new();
    let mut loaded = 0usize;
    for [tconst, nconst, reltype, category, ordering, characters] in tsv_rows(path, EDGES_HEADER) {
        let (reltype, stmt) = statements
            .get_key_value(reltype.as_str())
            .unwrap_or_else(|| panic!("unknown reltype {reltype}"));
        let bucket = buckets.entry(reltype).or_default();
        bucket.push(row([
            ("t", Value::Str(tconst)),
            ("n", Value::Str(nconst)),
            ("category", Value::Str(category)),
            ("ordering", numeric(&ordering, opt_int)),
            ("characters", Value::Str(characters)),
        ]));
        if bucket.len() == batch {
            loaded += bucket.len();
            run_unwind(db, stmt, std::mem::take(bucket));
            if loaded.is_multiple_of(batch.saturating_mul(10)) {
                eprintln!(
                    "edges {loaded} {:.0}/s",
                    loaded as f64 / started.elapsed().as_secs_f64()
                );
            }
        }
    }
    for reltype in RELTYPES {
        if let Some(bucket) = buckets.remove(reltype).filter(|b| !b.is_empty()) {
            loaded += bucket.len();
            run_unwind(db, &statements[reltype], bucket);
        }
    }
    loaded
}

/// `(Title nodes, Person nodes, relationships)` actually stored. An edge row whose endpoint does not
/// resolve matches nothing and creates nothing, so the relationship count is what catches it.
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
    // The default per-commit caps, named explicitly: a 10000-row edge statement charges 80k mutations.
    let db = create_db(&db_path, budget, load_limits(1_000_000, 256));

    let c_start = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let t0 = Instant::now();
    let n_titles = load_titles(&db, &args.titles, batch);
    let c_after_titles = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let title_secs = t0.elapsed().as_secs_f64();
    eprintln!("titles done: {n_titles} in {title_secs:.1}s");

    let t1 = Instant::now();
    let n_persons = load_persons(&db, &args.persons, batch);
    let c_after_persons = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let person_secs = t1.elapsed().as_secs_f64();
    eprintln!("persons done: {n_persons} in {person_secs:.1}s");

    // --- indexes: required BEFORE the edge phase, since every edge row correlates by a MATCH on
    // exactly these two properties -- without the index each MATCH would be a full label scan.
    // `intern_label`/`intern_propkey` are get-or-create, so this just resolves the ids the CREATE
    // statements above already interned -- it allocates nothing new. ------------------------------
    let t2 = Instant::now();
    let w = db.storage().begin_write().expect("begin write");
    let title_label = w.intern_label("Title").unwrap();
    let tconst_prop = w.intern_propkey("tconst").unwrap();
    let person_label = w.intern_label("Person").unwrap();
    let nconst_prop = w.intern_propkey("nconst").unwrap();
    w.commit().expect("commit dictionary");
    build_indexes(
        &db,
        [(title_label, tconst_prop), (person_label, nconst_prop)],
    );
    let c_after_index = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let index_secs = t2.elapsed().as_secs_f64();
    eprintln!("indexes done in {index_secs:.1}s");

    let t3 = Instant::now();
    let n_edges = load_edges(&db, &args.edges, batch);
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
        "mode": "unwind",
        "write_amplification": amplification,
        "titles": n_titles,
        "persons": n_persons,
        "edges": n_edges,
        "title_secs": title_secs,
        "title_rate_per_sec": n_titles as f64 / title_secs,
        "person_secs": person_secs,
        "person_rate_per_sec": n_persons as f64 / person_secs,
        "index_secs": index_secs,
        "edge_secs": edge_secs,
        "edge_rate_per_sec": n_edges as f64 / edge_secs,
        "total_secs": title_secs + person_secs + index_secs + edge_secs,
        "batch": batch,
        "memory": {"ceiling_mib": budget.ceiling_mib, "store_cache_mib": budget.cache_mib},
        "db_bytes": file_bytes,
        "verified": {"titles": verified_titles, "persons": verified_persons, "edges": verified_edges},
    });
    drop(db);
    report
}

fn remove_stale_output(path: &std::path::Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!(
            "cannot remove stale output {}: {e}",
            path.display()
        )),
    }
}

fn atomic_write(path: &std::path::Path, text: &str) -> Result<(), String> {
    use std::io::Write;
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
    let name = env!("CARGO_BIN_NAME");
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("{name}: {e}");
            std::process::exit(2);
        }
    };
    match load_and_publish(&args) {
        Ok(text) => println!("{text}"),
        Err(e) => {
            eprintln!("{name}: {e}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax::ResultCell;
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::path::PathBuf;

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
            let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
                "grax-imdb-statement-load-{tag}-{}",
                std::process::id()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("titles.tsv"), FIXTURE_TITLES).unwrap();
            std::fs::write(dir.join("persons.tsv"), FIXTURE_PERSONS).unwrap();
            std::fs::write(dir.join("edges.tsv"), FIXTURE_EDGES).unwrap();
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("grax-imdb-statement-load-unit").unwrap(),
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

    /// The index phase as `run` performs it: resolve the two targets, then build and wait.
    fn index_phase(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let targets = [("Title", "tconst"), ("Person", "nconst")].map(|(label, property)| {
            (
                w.intern_label(label).unwrap(),
                w.intern_propkey(property).unwrap(),
            )
        });
        w.commit().unwrap();
        build_indexes(db, targets);
    }

    #[test]
    fn phases_load_the_fixture_to_the_shared_digest_with_online_indexes() {
        let fixture = Fixture::new("phases");
        let args = fixture.args(&[]);
        {
            let db = create_db(&args.db, budget(), grax_storage::WriteLimits::default());
            let titles = load_titles(&db, &args.titles, args.batch);
            let persons = load_persons(&db, &args.persons, args.batch);
            index_phase(&db);
            let edges = load_edges(&db, &args.edges, args.batch);
            assert_eq!((titles, persons, edges), (3, 4, 5));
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

    /// An edge row whose endpoint key matches no node creates nothing, so the stored relationship
    /// count falls short of the rows read; `run` compares the two and fails the load.
    #[test]
    fn an_edge_to_an_unknown_title_is_caught_by_the_count_check() {
        let fixture = Fixture::new("dangling");
        std::fs::write(
            fixture.dir.join("edges.tsv"),
            "tconst\tnconst\treltype\tcategory\tordering\tcharacters\n\
             tt001\tnm001\tACTED_IN\tactor\t1\t\n\
             tt999\tnm001\tACTED_IN\tactor\t2\t\n",
        )
        .unwrap();
        let args = fixture.args(&[]);
        {
            let db = create_db(&args.db, budget(), grax_storage::WriteLimits::default());
            load_titles(&db, &args.titles, args.batch);
            load_persons(&db, &args.persons, args.batch);
            index_phase(&db);
            let read = load_edges(&db, &args.edges, args.batch);
            assert_eq!(read, 2);
            assert_eq!(verify(&db).2, 1);
        }
        fixture.finish();
    }

    /// With a device name no `/proc/diskstats` entry carries, the counter source cannot be read on
    /// every platform (no `/proc/self/io` on macOS; no matching device on Linux), so the run fails
    /// closed: it panics, publishes nothing, and has already removed a stale `--out`.
    #[test]
    fn unreadable_counters_fail_closed_without_a_report() {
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

    /// `bench/run-imdb.sh` step 3b's argument shape (`WITH_UNWIND_LOAD=1`), with neutral paths.
    #[test]
    fn run_imdb_second_load_argument_shape_parses() {
        let args = parse_args(
            [
                "--db",
                "/root/data/second.db",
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
                "/r/second.json",
            ]
            .map(str::to_owned),
        )
        .unwrap();
        assert_eq!(args.db, "/root/data/second.db");
        assert_eq!(args.titles, PathBuf::from("/c/titles.tsv"));
        assert_eq!(args.persons, PathBuf::from("/c/persons.tsv"));
        assert_eq!(args.edges, PathBuf::from("/c/edges.tsv"));
        assert_eq!(args.batch, 10_000);
        assert_eq!((args.ceiling_mib, args.cache_mib), (11264, 4096));
        assert_eq!(args.device, "nvme1n1");
        assert_eq!(args.out, Some(PathBuf::from("/r/second.json")));
        let defaults = parse_args(Vec::new()).unwrap();
        assert!(defaults.db.ends_with(".db") && defaults.db != args.db);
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

    /// An unparsable non-empty numeric field panics instead of loading as `Null`, matching
    /// `imdb-load.rs` and the Neo4j loader; an empty one is `Null`.
    #[test]
    fn an_unparsable_numeric_field_fails() {
        assert!(matches!(numeric("", opt_int), Value::Null));
        assert!(matches!(numeric("", opt_float), Value::Null));
        assert!(matches!(numeric("7", opt_int), Value::Int(7)));
        assert!(matches!(numeric("6", opt_float), Value::Float(f) if f == 6.0));
        for (field, parse) in [("19x0", opt_int as fn(&str) -> Value), ("n/a", opt_float)] {
            let outcome = std::panic::catch_unwind(|| numeric(field, parse));
            assert!(outcome.is_err(), "{field} must fail");
        }
    }
}
