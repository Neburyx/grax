//! Load the **rich** IMDB dataset (7 labels / 16 reltypes, ~4M nodes / ~12M edges) entirely through
//! the query language's `UNWIND` write path -- the apples-to-apples counterpart to the Neo4j loader,
//! which drives the same statements over Bolt.
//!
//! This is the load path to quote in engine comparisons. `imdb-load-rich.rs` uses the direct
//! `WriteTxn::ingest` storage API, which skips parsing and planning; both loaders store the
//! same graph from the same five files, and their tests share one fixture and digest.
//! The statement path shapes this loader in two ways:
//!
//! * **Every edge endpoint is found through an index.** The direct loader keeps the node id
//!   that each node phase was given, by key, so its edge phases look nothing up, and go
//!   straight to `create_edge`; here each edge row
//!   correlates through two indexed `MATCH`es. So every dimension label needs an index on `name`
//!   before its edge phase, not just `Title`/`Person` -- without one, each `MATCH` degrades to a
//!   full label scan (and a `Character` scan is 1.5M nodes per row).
//! * **A relationship type is a pattern token, not a runtime value**, so edges bucket by reltype and
//!   each bucket compiles its own statement. Each reltype in this schema joins one pair of
//!   endpoint kinds; this loader checks it.
//!
//! On physical-write counters, see `run`.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]
use grax::{params, Database, Value};
use grax_storage::IndexState;
use graxbench::{create_db, load_limits, phase_amplification, read_counters, Budget};
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader};
use std::time::{Duration, Instant};

const CREDIT_RELTYPES: &[&str] = &[
    "ACTED_IN", "DIRECTED", "WROTE", "PRODUCED", "COMPOSED", "SHOT", "EDITED", "DESIGNED",
];
/// The dimension labels, each keyed by `name`.
const DIM_KINDS: &[&str] = &["TitleType", "Genre", "Year", "Profession", "Character"];

const TITLE_CREATE: &str = "UNWIND $rows AS r CREATE (:Title {tconst: r.tconst, \
    primaryTitle: r.primaryTitle, titleType: r.titleType, startYear: r.startYear, \
    runtimeMinutes: r.runtimeMinutes, genres: r.genres, numVotes: r.numVotes, \
    averageRating: r.averageRating})";

const PERSON_CREATE: &str = "UNWIND $rows AS r CREATE (:Person {nconst: r.nconst, \
    primaryName: r.primaryName, birthYear: r.birthYear, primaryProfession: r.primaryProfession})";

/// A dimension node is `(:<Kind> {name})` -- the label is a pattern token, so one statement per kind.
fn dim_create_statement(kind: &str) -> String {
    format!("UNWIND $rows AS r CREATE (:{kind} {{name: r.name}})")
}

/// The property each kind is looked up by. `Title`/`Person` keep their natural IMDB keys; every
/// dimension label is keyed by `name`.
fn key_prop(kind: &str) -> &'static str {
    match kind {
        "Title" => "tconst",
        "Person" => "nconst",
        _ => "name",
    }
}

fn credit_edge_statement(reltype: &str) -> String {
    format!(
        "UNWIND $rows AS r \
         MATCH (p:Person {{nconst: r.n}}) \
         MATCH (t:Title {{tconst: r.t}}) \
         CREATE (p)-[:{reltype} {{category: r.category, ordering: r.ordering, \
         characters: r.characters}}]->(t)"
    )
}

/// Dimension edges carry no properties; both endpoints correlate by their kind's key property.
fn dim_edge_statement(src_kind: &str, dst_kind: &str, reltype: &str) -> String {
    format!(
        "UNWIND $rows AS r \
         MATCH (a:{src_kind} {{{src_key}: r.s}}) \
         MATCH (b:{dst_kind} {{{dst_key}: r.d}}) \
         CREATE (a)-[:{reltype}]->(b)",
        src_key = key_prop(src_kind),
        dst_key = key_prop(dst_kind),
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
/// is a malformed input and panics, as in `imdb-load-rich.rs` and the Neo4j loader's `int()`/`float()`.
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
const DIMS_HEADER: [&str; 3] = ["kind", "key", "name"];
const EDGES_HEADER: [&str; 6] = [
    "tconst",
    "nconst",
    "reltype",
    "category",
    "ordering",
    "characters",
];
const EXTRA_HEADER: [&str; 5] = ["src_kind", "src_key", "dst_kind", "dst_key", "reltype"];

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
    dims: std::path::PathBuf,
    edges: std::path::PathBuf,
    edges_extra: std::path::PathBuf,
    batch: usize,
    ceiling_mib: usize,
    cache_mib: usize,
    device: String,
    out: Option<std::path::PathBuf>,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let base = concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb/csv-rich");
    let mut parsed = Args {
        db: concat!(env!("CARGO_MANIFEST_DIR"), "/../data/imdb-rich-unwind.db").to_string(),
        titles: format!("{base}/titles.tsv").into(),
        persons: format!("{base}/persons.tsv").into(),
        dims: format!("{base}/dims.tsv").into(),
        edges: format!("{base}/edges.tsv").into(),
        edges_extra: format!("{base}/edges_extra.tsv").into(),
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
            "--dims" => parsed.dims = value.into(),
            "--edges" => parsed.edges = value.into(),
            "--edges-extra" => parsed.edges_extra = value.into(),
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

/// Progress for a phase, every ten full batches.
fn progress(phase: &str, loaded: usize, batch: usize, started: Instant) {
    if loaded.is_multiple_of(batch.saturating_mul(10)) {
        eprintln!(
            "{phase} {loaded} {:.0}/s",
            loaded as f64 / started.elapsed().as_secs_f64()
        );
    }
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
            progress(phase, loaded, batch, started);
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

/// Dimension nodes `(:<kind> {name})`, bucketed by kind as the file streams past; each bucket runs
/// its own statement once it reaches `batch`, and the remainders run last, in `DIM_KINDS` order.
/// The node's `name` is the file's `name` column, the property dimension-edge endpoints match on, as
/// in the Neo4j loader; the file's `key` column is not used. An unknown kind fails the load.
fn load_dims(db: &Database, path: &std::path::Path, batch: usize) -> usize {
    let started = Instant::now();
    let statements: HashMap<&str, String> = DIM_KINDS
        .iter()
        .map(|kind| (*kind, dim_create_statement(kind)))
        .collect();
    let mut buckets: HashMap<&str, Vec<Value>> = HashMap::new();
    let mut loaded = 0usize;
    for [kind, _key, name] in tsv_rows(path, DIMS_HEADER) {
        let (kind, stmt) = statements
            .get_key_value(kind.as_str())
            .unwrap_or_else(|| panic!("unknown dimension kind {kind}"));
        let bucket = buckets.entry(kind).or_default();
        bucket.push(row([("name", Value::Str(name))]));
        if bucket.len() == batch {
            loaded += bucket.len();
            run_unwind(db, stmt, std::mem::take(bucket));
            progress("dims", loaded, batch, started);
        }
    }
    for kind in DIM_KINDS {
        if let Some(bucket) = buckets.remove(kind).filter(|b| !b.is_empty()) {
            loaded += bucket.len();
            run_unwind(db, &statements[kind], bucket);
        }
    }
    loaded
}

/// Register the seven key indexes (`Title.tconst`, `Person.nconst`, each dimension label's `name`)
/// and wait until all are online, for at most two hours (the Neo4j loader's `awaitIndexes(7200)`).
/// `intern_label`/`intern_propkey` are get-or-create, so resolving the ids allocates only what the
/// node phases did not: a dimension label with no rows in `dims.tsv` (and `name`, if it has none at
/// all). A target that leaves the building state other than by coming online fails the load.
fn build_indexes(db: &Database) {
    let mut kinds = vec!["Title", "Person"];
    kinds.extend_from_slice(DIM_KINDS);
    let w = db.storage().begin_write().expect("begin write");
    let ids: Vec<_> = kinds
        .iter()
        .map(|kind| {
            (
                w.intern_label(kind).expect("intern label"),
                w.intern_propkey(key_prop(kind))
                    .expect("intern property key"),
            )
        })
        .collect();
    w.commit().expect("commit dictionary");
    for (label, property) in ids {
        db.create_index(label, property).expect("create index");
    }
    let deadline = Instant::now() + Duration::from_secs(7200);
    loop {
        let views = db.indexes().expect("list indexes");
        let states: Vec<Option<IndexState>> = kinds
            .iter()
            .map(|kind| {
                views
                    .value()
                    .iter()
                    .find(|v| v.label == *kind && v.property == key_prop(kind))
                    .map(|v| v.state)
            })
            .collect();
        if states.iter().all(|s| *s == Some(IndexState::Online)) {
            return;
        }
        for state in &states {
            assert!(
                matches!(state, Some(IndexState::Building | IndexState::Online)),
                "index build failed: {state:?}"
            );
        }
        assert!(Instant::now() < deadline, "indexes not online after 7200 s");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Bucket the credit rows by relationship type as the file streams past; each bucket runs its own
/// statement once it reaches `batch`, and the remainders run last, in `CREDIT_RELTYPES` order.
fn load_credit_edges(db: &Database, path: &std::path::Path, batch: usize) -> usize {
    let started = Instant::now();
    let statements: HashMap<&str, String> = CREDIT_RELTYPES
        .iter()
        .map(|reltype| (*reltype, credit_edge_statement(reltype)))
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
            progress("credit edges", loaded, batch, started);
        }
    }
    for reltype in CREDIT_RELTYPES {
        if let Some(bucket) = buckets.remove(reltype).filter(|b| !b.is_empty()) {
            loaded += bucket.len();
            run_unwind(db, &statements[reltype], bucket);
        }
    }
    loaded
}

/// Bucket the dimension rows by relationship type as the file streams past, as the Neo4j loader
/// does; each bucket runs its own statement once it reaches `batch`, and the remainders run last, in
/// the order the types first appeared. Kinds and types are pattern tokens spliced into the statement
/// text, so each endpoint kind must be `Title`, `Person` or a dimension kind, and each type must be
/// upper-case letters and underscores. A type must keep one `(source kind, destination kind)` pair
/// and must not reuse a credit type. Returns the rows read and each type's endpoint kinds.
fn load_dim_edges(
    db: &Database,
    path: &std::path::Path,
    batch: usize,
) -> (usize, BTreeMap<String, (String, String)>) {
    let started = Instant::now();
    let mut xbuckets: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut pending: HashMap<String, (String, Vec<Value>)> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut loaded = 0usize;
    for [src_kind, src_key, dst_kind, dst_key, reltype] in tsv_rows(path, EXTRA_HEADER) {
        for kind in [&src_kind, &dst_kind] {
            assert!(
                kind == "Title" || kind == "Person" || DIM_KINDS.contains(&kind.as_str()),
                "unknown endpoint kind {kind}"
            );
        }
        assert!(
            !reltype.is_empty() && reltype.bytes().all(|b| b.is_ascii_uppercase() || b == b'_'),
            "malformed relationship type {reltype:?}"
        );
        assert!(
            !CREDIT_RELTYPES.contains(&reltype.as_str()),
            "dimension edge reuses credit type {reltype}"
        );
        let kinds = xbuckets
            .entry(reltype.clone())
            .or_insert_with(|| (src_kind.clone(), dst_kind.clone()));
        assert!(
            kinds.0 == src_kind && kinds.1 == dst_kind,
            "{reltype} has mixed endpoint kinds"
        );
        let (stmt, bucket) = pending.entry(reltype.clone()).or_insert_with(|| {
            order.push(reltype.clone());
            (
                dim_edge_statement(&src_kind, &dst_kind, &reltype),
                Vec::new(),
            )
        });
        bucket.push(row([
            ("s", Value::Str(src_key)),
            ("d", Value::Str(dst_key)),
        ]));
        if bucket.len() == batch {
            loaded += bucket.len();
            run_unwind(db, stmt, std::mem::take(bucket));
            progress("dim edges", loaded, batch, started);
        }
    }
    for reltype in &order {
        if let Some((stmt, bucket)) = pending.remove(reltype).filter(|(_, b)| !b.is_empty()) {
            loaded += bucket.len();
            run_unwind(db, &stmt, bucket);
        }
    }
    (loaded, xbuckets)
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

/// Compare what the store holds with the rows the phases read, and fail the load on a difference.
/// An edge row whose endpoint key matches no node creates nothing, and a key two nodes share creates
/// two relationships, so the relationship count catches both.
fn check_counts(db: &Database, titles: usize, persons: usize, edges: usize) -> (u64, u64, u64) {
    let verified = verify(db);
    assert_eq!(verified.0, titles as u64, "verified Title nodes");
    assert_eq!(verified.1, persons as u64, "verified Person nodes");
    assert_eq!(verified.2, edges as u64, "verified relationships");
    verified
}

/// Load the dataset into a fresh database at `args.db` and return the report. Each phase is its own
/// timed window, in the Neo4j loader's order: title, person and dimension nodes, the seven key
/// indexes (timed until online), credit edges, then dimension edges. Every phase boundary samples
/// the physical-write counters of the volume named by `--device` (`/proc/self/io` and
/// `/proc/diskstats`, Linux only). Every failure, including a counter that cannot be read, panics
/// before anything is published.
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

    let t2 = Instant::now();
    let n_dims = load_dims(&db, &args.dims, batch);
    let c_after_dims = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let dim_secs = t2.elapsed().as_secs_f64();
    eprintln!("dims done: {n_dims} in {dim_secs:.1}s");

    let t3 = Instant::now();
    build_indexes(&db);
    let c_after_index = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let index_secs = t3.elapsed().as_secs_f64();
    eprintln!(
        "indexes done ({} indexes) in {index_secs:.1}s",
        2 + DIM_KINDS.len()
    );

    let t4 = Instant::now();
    let n_edges = load_credit_edges(&db, &args.edges, batch);
    let c_after_edges = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let edge_secs = t4.elapsed().as_secs_f64();
    eprintln!("credit edges done: {n_edges} in {edge_secs:.1}s");

    let t5 = Instant::now();
    let (n_extra, xbuckets) = load_dim_edges(&db, &args.edges_extra, batch);
    let c_after_extra = read_counters(&db_path, &device).expect("read physical-I/O counters");
    let extra_secs = t5.elapsed().as_secs_f64();
    eprintln!("dim edges done: {n_extra} in {extra_secs:.1}s");

    let total_edges = n_edges + n_extra;
    let all_edge_secs = edge_secs + extra_secs;
    let file_bytes =
        grax_storage::database_physical_bytes(&db_path).expect("measure database physical bytes");
    let report = serde_json::json!({
        "dataset": "imdb-rich",
        "mode": "unwind",
        "labels": 2 + DIM_KINDS.len(),
        "reltypes": CREDIT_RELTYPES.len() + xbuckets.len(),
        "write_amplification": {
            "device": device,
            "titles": phase_amplification("titles", c_start, c_after_titles).expect("compute write amplification"),
            "persons": phase_amplification("persons", c_after_titles, c_after_persons).expect("compute write amplification"),
            "dims": phase_amplification("dims", c_after_persons, c_after_dims).expect("compute write amplification"),
            "index": phase_amplification("index", c_after_dims, c_after_index).expect("compute write amplification"),
            "credit_edges": phase_amplification("credit edges", c_after_index, c_after_edges).expect("compute write amplification"),
            "dim_edges": phase_amplification("dim edges", c_after_edges, c_after_extra).expect("compute write amplification"),
            "whole_load": phase_amplification("whole load", c_start, c_after_extra).expect("compute write amplification"),
        },
        "engine": "grax",
        "titles": n_titles,
        "persons": n_persons,
        "dims": n_dims,
        "nodes_total": n_titles + n_persons + n_dims,
        "credit_edges": n_edges,
        "dim_edges": n_extra,
        "edges_total": total_edges,
        "batch": batch,
        "memory": {"ceiling_mib": budget.ceiling_mib, "store_cache_mib": budget.cache_mib},
        "title_secs": title_secs,
        "title_rate_per_sec": n_titles as f64 / title_secs,
        "person_secs": person_secs,
        "person_rate_per_sec": n_persons as f64 / person_secs,
        "dim_secs": dim_secs,
        "index_secs": index_secs,
        "credit_edge_secs": edge_secs,
        "credit_edge_rate_per_sec": n_edges as f64 / edge_secs,
        "dim_edge_secs": extra_secs,
        "dim_edge_rate_per_sec": n_extra as f64 / extra_secs,
        "edge_secs": all_edge_secs,
        "edge_rate_per_sec": total_edges as f64 / all_edge_secs,
        "total_secs": title_secs + person_secs + dim_secs + index_secs + all_edge_secs,
        "db_bytes": file_bytes,
    });
    // Outside every timed window: the counts are read back after the last measurement.
    let (verified_titles, verified_persons, verified_edges) =
        check_counts(&db, n_titles, n_persons, total_edges);
    let mut report = report;
    report["verified"] = serde_json::json!({
        "titles": verified_titles,
        "persons": verified_persons,
        "edges": verified_edges,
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

    /// The shared rich IMDB fixture, identical in both rich loaders' tests (`imdb-load-rich.rs` and
    /// the rich statement-path loader). Its first three files are the narrow loaders' fixture; the
    /// dimension files add every dimension label and all eight dimension relationship types, in an
    /// interleaved file order, with a comma-bearing `Character` key and a `Profession` node with no
    /// edge. At the tests' batch size of 2, the odd-sized phases (titles, credit and dimension edges)
    /// end on a partial batch; `one_transaction_per_phase_stores_the_same_graph` loads it again with
    /// every phase in one transaction.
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
    const FIXTURE_DIMS: &str = "kind\tkey\tname
TitleType\tmovie\tmovie
Genre\tDrama\tDrama
Year\t1994\t1994
TitleType\ttvSeries\ttvSeries
Genre\tAnimation\tAnimation
Genre\tComedy\tComedy
TitleType\tshort\tshort
Year\t2001\t2001
Year\t1960\t1960
Profession\tactor\tactor
Year\t1985\t1985
Year\t1990\t1990
Profession\tproducer\tproducer
Profession\tdirector\tdirector
Profession\twriter\twriter
Profession\tactress\tactress
Character\tRed, the Narrator\tRed, the Narrator
Character\tHimself\tHimself
";
    const FIXTURE_EDGES: &str = "tconst\tnconst\treltype\tcategory\tordering\tcharacters
tt001\tnm001\tACTED_IN\tactor\t1\t[\"Red, the Narrator\"]
tt001\tnm002\tDIRECTED\tdirector\t2\t\\\\N
tt002\tnm001\tPRODUCED\tproducer\t\t
tt002\tnm003\tWROTE\twriter\t3\t
tt003\tnm001\tACTED_IN\tself\t4\t[\"Himself\"]
";
    const FIXTURE_EDGES_EXTRA: &str = "src_kind\tsrc_key\tdst_kind\tdst_key\treltype
Title\ttt001\tTitleType\tmovie\tOF_TYPE
Title\ttt001\tGenre\tDrama\tIN_GENRE
Person\tnm001\tYear\t1960\tBORN_IN
Title\ttt002\tTitleType\ttvSeries\tOF_TYPE
Title\ttt001\tYear\t1994\tRELEASED_IN
Person\tnm001\tProfession\tactor\tHAS_PROFESSION
Title\ttt002\tGenre\tAnimation\tIN_GENRE
Title\ttt002\tGenre\tComedy\tIN_GENRE
Person\tnm001\tTitle\ttt001\tKNOWN_FOR
Title\ttt003\tTitleType\tshort\tOF_TYPE
Person\tnm001\tCharacter\tRed, the Narrator\tPLAYED
Title\ttt003\tYear\t2001\tRELEASED_IN
Character\tRed, the Narrator\tTitle\ttt001\tAPPEARS_IN
Person\tnm003\tYear\t1985\tBORN_IN
Person\tnm001\tProfession\tproducer\tHAS_PROFESSION
Person\tnm004\tYear\t1990\tBORN_IN
Person\tnm002\tProfession\tdirector\tHAS_PROFESSION
Character\tHimself\tTitle\ttt003\tAPPEARS_IN
Person\tnm004\tProfession\tactress\tHAS_PROFESSION
";
    /// Nodes per label and relationships per type the fixture must load to, in both rich loaders.
    const FIXTURE_LABEL_COUNTS: [(&str, u64); 7] = [
        ("Title", 3),
        ("Person", 4),
        ("TitleType", 3),
        ("Genre", 3),
        ("Year", 5),
        ("Profession", 5),
        ("Character", 2),
    ];
    const FIXTURE_TYPE_COUNTS: [(&str, u64); 12] = [
        ("ACTED_IN", 2),
        ("DIRECTED", 1),
        ("PRODUCED", 1),
        ("WROTE", 1),
        ("OF_TYPE", 3),
        ("IN_GENRE", 3),
        ("RELEASED_IN", 2),
        ("BORN_IN", 3),
        ("HAS_PROFESSION", 4),
        ("KNOWN_FOR", 1),
        ("PLAYED", 1),
        ("APPEARS_IN", 2),
    ];
    /// The canonical stored graph the fixture must load to, in both rich loaders: every node's
    /// sorted labels, sorted stored keys and every schema property; every relationship's type,
    /// endpoint labels and keys, sorted stored keys and properties.
    const FIXTURE_DIGEST: [&str; 49] = [
        "N|[Str(\"Character\")]|Str(\"Himself\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"Himself\")",
        "N|[Str(\"Character\")]|Str(\"Red, the Narrator\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"Red, the Narrator\")",
        "N|[Str(\"Genre\")]|Str(\"Animation\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"Animation\")",
        "N|[Str(\"Genre\")]|Str(\"Comedy\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"Comedy\")",
        "N|[Str(\"Genre\")]|Str(\"Drama\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"Drama\")",
        "N|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"birthYear\"),Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Null|Null|Null|Null|Null|Null|Null|Str(\"Ada One\")|Int(1960)|Str(\"actor,producer\")|Null",
        "N|[Str(\"Person\")]|Str(\"nm002\")|[Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Null|Null|Null|Null|Null|Null|Null|Str(\"Bo Two\")|Null|Str(\"director\")|Null",
        "N|[Str(\"Person\")]|Str(\"nm003\")|[Str(\"birthYear\"),Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Null|Null|Null|Null|Null|Null|Null|Str(\"Cy Three\")|Int(1985)|Str(\"writer\")|Null",
        "N|[Str(\"Person\")]|Str(\"nm004\")|[Str(\"birthYear\"),Str(\"nconst\"),Str(\"primaryName\"),Str(\"primaryProfession\")]|Null|Null|Null|Null|Null|Null|Null|Str(\"Di Four\")|Int(1990)|Str(\"actress\")|Null",
        "N|[Str(\"Profession\")]|Str(\"actor\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"actor\")",
        "N|[Str(\"Profession\")]|Str(\"actress\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"actress\")",
        "N|[Str(\"Profession\")]|Str(\"director\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"director\")",
        "N|[Str(\"Profession\")]|Str(\"producer\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"producer\")",
        "N|[Str(\"Profession\")]|Str(\"writer\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"writer\")",
        "N|[Str(\"Title\")]|Str(\"tt001\")|[Str(\"averageRating\"),Str(\"genres\"),Str(\"numVotes\"),Str(\"primaryTitle\"),Str(\"runtimeMinutes\"),Str(\"startYear\"),Str(\"tconst\"),Str(\"titleType\")]|Str(\"The First\")|Str(\"movie\")|Int(1994)|Int(142)|Str(\"Drama\")|Int(2900000)|Float(9.3)|Null|Null|Null|Null",
        "N|[Str(\"Title\")]|Str(\"tt002\")|[Str(\"averageRating\"),Str(\"genres\"),Str(\"numVotes\"),Str(\"primaryTitle\"),Str(\"tconst\"),Str(\"titleType\")]|Str(\"Tom\\\\\\\\Jerry\")|Str(\"tvSeries\")|Null|Null|Str(\"Animation,Comedy\")|Int(1200)|Float(7.5)|Null|Null|Null|Null",
        "N|[Str(\"Title\")]|Str(\"tt003\")|[Str(\"averageRating\"),Str(\"genres\"),Str(\"numVotes\"),Str(\"primaryTitle\"),Str(\"startYear\"),Str(\"tconst\"),Str(\"titleType\")]|Str(\"Third, \\\"Quoted\\\"\")|Str(\"short\")|Int(2001)|Null|Str(\"\\\\\\\\N\")|Int(15)|Float(6.0)|Null|Null|Null|Null",
        "N|[Str(\"TitleType\")]|Str(\"movie\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"movie\")",
        "N|[Str(\"TitleType\")]|Str(\"short\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"short\")",
        "N|[Str(\"TitleType\")]|Str(\"tvSeries\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"tvSeries\")",
        "N|[Str(\"Year\")]|Str(\"1960\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"1960\")",
        "N|[Str(\"Year\")]|Str(\"1985\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"1985\")",
        "N|[Str(\"Year\")]|Str(\"1990\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"1990\")",
        "N|[Str(\"Year\")]|Str(\"1994\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"1994\")",
        "N|[Str(\"Year\")]|Str(\"2001\")|[Str(\"name\")]|Null|Null|Null|Null|Null|Null|Null|Null|Null|Null|Str(\"2001\")",
        "R|Str(\"ACTED_IN\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Title\")]|Str(\"tt001\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"actor\")|Int(1)|Str(\"[\\\"Red, the Narrator\\\"]\")",
        "R|Str(\"ACTED_IN\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Title\")]|Str(\"tt003\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"self\")|Int(4)|Str(\"[\\\"Himself\\\"]\")",
        "R|Str(\"APPEARS_IN\")|[Str(\"Character\")]|Str(\"Himself\")|[Str(\"Title\")]|Str(\"tt003\")|[]|Null|Null|Null",
        "R|Str(\"APPEARS_IN\")|[Str(\"Character\")]|Str(\"Red, the Narrator\")|[Str(\"Title\")]|Str(\"tt001\")|[]|Null|Null|Null",
        "R|Str(\"BORN_IN\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Year\")]|Str(\"1960\")|[]|Null|Null|Null",
        "R|Str(\"BORN_IN\")|[Str(\"Person\")]|Str(\"nm003\")|[Str(\"Year\")]|Str(\"1985\")|[]|Null|Null|Null",
        "R|Str(\"BORN_IN\")|[Str(\"Person\")]|Str(\"nm004\")|[Str(\"Year\")]|Str(\"1990\")|[]|Null|Null|Null",
        "R|Str(\"DIRECTED\")|[Str(\"Person\")]|Str(\"nm002\")|[Str(\"Title\")]|Str(\"tt001\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"director\")|Int(2)|Str(\"\\\\\\\\N\")",
        "R|Str(\"HAS_PROFESSION\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Profession\")]|Str(\"actor\")|[]|Null|Null|Null",
        "R|Str(\"HAS_PROFESSION\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Profession\")]|Str(\"producer\")|[]|Null|Null|Null",
        "R|Str(\"HAS_PROFESSION\")|[Str(\"Person\")]|Str(\"nm002\")|[Str(\"Profession\")]|Str(\"director\")|[]|Null|Null|Null",
        "R|Str(\"HAS_PROFESSION\")|[Str(\"Person\")]|Str(\"nm004\")|[Str(\"Profession\")]|Str(\"actress\")|[]|Null|Null|Null",
        "R|Str(\"IN_GENRE\")|[Str(\"Title\")]|Str(\"tt001\")|[Str(\"Genre\")]|Str(\"Drama\")|[]|Null|Null|Null",
        "R|Str(\"IN_GENRE\")|[Str(\"Title\")]|Str(\"tt002\")|[Str(\"Genre\")]|Str(\"Animation\")|[]|Null|Null|Null",
        "R|Str(\"IN_GENRE\")|[Str(\"Title\")]|Str(\"tt002\")|[Str(\"Genre\")]|Str(\"Comedy\")|[]|Null|Null|Null",
        "R|Str(\"KNOWN_FOR\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Title\")]|Str(\"tt001\")|[]|Null|Null|Null",
        "R|Str(\"OF_TYPE\")|[Str(\"Title\")]|Str(\"tt001\")|[Str(\"TitleType\")]|Str(\"movie\")|[]|Null|Null|Null",
        "R|Str(\"OF_TYPE\")|[Str(\"Title\")]|Str(\"tt002\")|[Str(\"TitleType\")]|Str(\"tvSeries\")|[]|Null|Null|Null",
        "R|Str(\"OF_TYPE\")|[Str(\"Title\")]|Str(\"tt003\")|[Str(\"TitleType\")]|Str(\"short\")|[]|Null|Null|Null",
        "R|Str(\"PLAYED\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Character\")]|Str(\"Red, the Narrator\")|[]|Null|Null|Null",
        "R|Str(\"PRODUCED\")|[Str(\"Person\")]|Str(\"nm001\")|[Str(\"Title\")]|Str(\"tt002\")|[Str(\"category\"),Str(\"characters\")]|Str(\"producer\")|Null|Str(\"\")",
        "R|Str(\"RELEASED_IN\")|[Str(\"Title\")]|Str(\"tt001\")|[Str(\"Year\")]|Str(\"1994\")|[]|Null|Null|Null",
        "R|Str(\"RELEASED_IN\")|[Str(\"Title\")]|Str(\"tt003\")|[Str(\"Year\")]|Str(\"2001\")|[]|Null|Null|Null",
        "R|Str(\"WROTE\")|[Str(\"Person\")]|Str(\"nm003\")|[Str(\"Title\")]|Str(\"tt002\")|[Str(\"category\"),Str(\"characters\"),Str(\"ordering\")]|Str(\"writer\")|Int(3)|Str(\"\")",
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
                .join(format!("grax-imdb-rich-stmt-{tag}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("titles.tsv"), FIXTURE_TITLES).unwrap();
            std::fs::write(dir.join("persons.tsv"), FIXTURE_PERSONS).unwrap();
            std::fs::write(dir.join("dims.tsv"), FIXTURE_DIMS).unwrap();
            std::fs::write(dir.join("edges.tsv"), FIXTURE_EDGES).unwrap();
            std::fs::write(dir.join("edges_extra.tsv"), FIXTURE_EDGES_EXTRA).unwrap();
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("grax-imdb-rich-stmt-unit").unwrap(),
            );
            Fixture { dir, authority }
        }

        fn db(&self) -> String {
            self.authority.path().unwrap().to_str().unwrap().to_owned()
        }

        fn args(&self, extra: &[&str]) -> Args {
            let db = self.db();
            let paths = ["titles", "persons", "dims", "edges", "edges_extra"].map(|name| {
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
                "--dims",
                paths[2].as_str(),
                "--edges",
                paths[3].as_str(),
                "--edges-extra",
                paths[4].as_str(),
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
            "MATCH (n) RETURN labels(n), coalesce(n.tconst, n.nconst, n.name), keys(n), \
             n.primaryTitle, n.titleType, n.startYear, n.runtimeMinutes, n.genres, n.numVotes, \
             n.averageRating, n.primaryName, n.birthYear, n.primaryProfession, n.name",
        ) {
            lines.push(format!("N|{row}"));
        }
        for row in rows(
            "MATCH (a)-[r]->(b) RETURN type(r), labels(a), coalesce(a.tconst, a.nconst, a.name), \
             labels(b), coalesce(b.tconst, b.nconst, b.name), keys(r), r.category, r.ordering, \
             r.characters",
        ) {
            lines.push(format!("R|{row}"));
        }
        lines.sort();
        lines
    }

    fn count(db: &Database, statement: &str) -> u64 {
        match &db.session().run(statement, HashMap::new()).unwrap().rows[0][0] {
            ResultCell::Value(Value::Int(n)) => *n as u64,
            other => panic!("expected a count, got {other:?}"),
        }
    }

    /// Every phase of the fixture, as `run` performs them, into a fresh database at `args`; checks
    /// the stored counts against the rows read and returns the database with `(titles, persons,
    /// dims, credit edges, dimension edges, dimension types)`.
    fn load_all(args: &Args) -> (Database, [usize; 6]) {
        let db = create_db(&args.db, budget(), grax_storage::WriteLimits::default());
        let titles = load_titles(&db, &args.titles, args.batch);
        let persons = load_persons(&db, &args.persons, args.batch);
        let dims = load_dims(&db, &args.dims, args.batch);
        build_indexes(&db);
        let edges = load_credit_edges(&db, &args.edges, args.batch);
        let (extra, types) = load_dim_edges(&db, &args.edges_extra, args.batch);
        check_counts(&db, titles, persons, edges + extra);
        let read = [titles, persons, dims, edges, extra, types.len()];
        (db, read)
    }

    /// Asserts the per-label and per-type counts and the canonical digest the fixture must load to.
    fn assert_fixture_graph(db: &Database) {
        for (label, expected) in FIXTURE_LABEL_COUNTS {
            let statement = format!("MATCH (n:{label}) RETURN count(*)");
            assert_eq!(count(db, &statement), expected, "{label}");
        }
        for (reltype, expected) in FIXTURE_TYPE_COUNTS {
            let statement = format!("MATCH ()-[r:{reltype}]->() RETURN count(*)");
            assert_eq!(count(db, &statement), expected, "{reltype}");
        }
        assert_eq!(digest(db), FIXTURE_DIGEST);
    }

    #[test]
    fn phases_load_the_fixture_to_the_shared_digest_with_online_indexes() {
        let fixture = Fixture::new("phases");
        let args = fixture.args(&[]);
        let (db, read) = load_all(&args);
        assert_eq!(read, [3, 4, 18, 5, 19, 8]);
        assert_eq!(verify(&db), (3, 4, 24));
        drop(db);
        let reopened = graxbench::open_db(&args.db, budget());
        assert_fixture_graph(&reopened);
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
                ("Character", "name", IndexState::Online),
                ("Genre", "name", IndexState::Online),
                ("Person", "nconst", IndexState::Online),
                ("Profession", "name", IndexState::Online),
                ("Title", "tconst", IndexState::Online),
                ("TitleType", "name", IndexState::Online),
                ("Year", "name", IndexState::Online),
            ]
        );
        drop(reopened);
        fixture.finish();
    }

    /// At a batch larger than every file, every bucket runs as one statement, so a type's or kind's
    /// rows after the first reuse the label or type that statement interned for the first.
    #[test]
    fn one_transaction_per_phase_stores_the_same_graph() {
        let fixture = Fixture::new("single");
        let args = fixture.args(&["--batch", "1000"]);
        let (db, read) = load_all(&args);
        assert_eq!(read, [3, 4, 18, 5, 19, 8]);
        drop(db);
        let reopened = graxbench::open_db(&args.db, budget());
        assert_fixture_graph(&reopened);
        drop(reopened);
        fixture.finish();
    }

    /// Dimension-edge endpoints match a dimension node's stored `name`, not the file's `key` column,
    /// as in the Neo4j loader: with `key` differing from `name`, the name resolves.
    #[test]
    fn dimension_endpoints_resolve_by_name() {
        let header = "src_kind\tsrc_key\tdst_kind\tdst_key\treltype\n";
        let fixture = Fixture::new("by-name");
        std::fs::write(
            fixture.dir.join("dims.tsv"),
            "kind\tkey\tname\nGenre\tg-1\tDrama\n",
        )
        .unwrap();
        std::fs::write(
            fixture.dir.join("edges_extra.tsv"),
            format!("{header}Title\ttt001\tGenre\tDrama\tIN_GENRE\n"),
        )
        .unwrap();
        let args = fixture.args(&[]);
        let (db, read) = load_all(&args);
        assert_eq!(read, [3, 4, 1, 5, 1, 1]);
        assert_eq!(
            count(&db, "MATCH (:Title)-[:IN_GENRE]->(g:Genre) RETURN count(*)"),
            1
        );
        drop(db);
        fixture.finish();
    }

    /// Each malformed dimension input fails the load with a named defect: an unknown dimension kind;
    /// an unknown endpoint kind; a relationship type that is not a pattern token; a type whose
    /// endpoint kinds change between rows; a dimension type reusing a credit type. An endpoint that
    /// was never loaded (including a dimension referenced by its `key` column) creates nothing, and
    /// a dimension name two nodes share creates two relationships; the count check catches both.
    /// Header and row-width defects go through `tsv_rows`, which the narrow loaders' tests cover.
    #[test]
    fn malformed_dimension_inputs_fail_with_a_named_defect() {
        let header = "src_kind\tsrc_key\tdst_kind\tdst_key\treltype\n";
        let keyed_dims = "kind\tkey\tname\nGenre\tg-1\tDrama\n".to_owned();
        let cases = [
            (
                Some("kind\tkey\tname\nMood\tcalm\tcalm\n".to_owned()),
                header.to_owned(),
                "unknown dimension kind Mood",
            ),
            (
                None,
                format!("{header}Title\ttt001\tMood\tcalm\tIN_MOOD\n"),
                "unknown endpoint kind Mood",
            ),
            (
                None,
                format!("{header}Title\ttt001\tGenre\tDrama\tIN GENRE\n"),
                "malformed relationship type \"IN GENRE\"",
            ),
            (
                None,
                format!(
                    "{header}Title\ttt001\tGenre\tDrama\tIN_GENRE\n\
                     Person\tnm001\tGenre\tDrama\tIN_GENRE\n"
                ),
                "IN_GENRE has mixed endpoint kinds",
            ),
            (
                None,
                format!("{header}Person\tnm001\tTitle\ttt001\tACTED_IN\n"),
                "dimension edge reuses credit type ACTED_IN",
            ),
            (
                None,
                format!("{header}Title\ttt001\tGenre\tWestern\tIN_GENRE\n"),
                "verified relationships",
            ),
            (
                Some(keyed_dims),
                format!("{header}Title\ttt001\tGenre\tg-1\tIN_GENRE\n"),
                "verified relationships",
            ),
            (
                Some("kind\tkey\tname\nGenre\tDrama\tDrama\nGenre\tDrama\tDrama\n".to_owned()),
                format!("{header}Title\ttt001\tGenre\tDrama\tIN_GENRE\n"),
                "verified relationships",
            ),
        ];
        let mut failures = Vec::new();
        for (index, (dims, extra, needle)) in cases.iter().enumerate() {
            let fixture = Fixture::new(&format!("extra-{index}"));
            if let Some(dims) = dims {
                std::fs::write(fixture.dir.join("dims.tsv"), dims).unwrap();
            }
            std::fs::write(fixture.dir.join("edges_extra.tsv"), extra).unwrap();
            let args = fixture.args(&[]);
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| load_all(&args).1));
            let message = match outcome {
                Ok(result) => format!("must fail, got {result:?}"),
                Err(payload) => payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default(),
            };
            fixture.finish();
            if !message.contains(needle) {
                failures.push(format!("case {index}: {message}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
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

    /// The rich Neo4j loader's file flags, plus the Grax budget and output flags.
    #[test]
    fn rich_argument_shape_parses() {
        let args = parse_args(
            [
                "--db",
                "/root/data/rich.db",
                "--titles",
                "/c/titles.tsv",
                "--persons",
                "/c/persons.tsv",
                "--dims",
                "/c/dims.tsv",
                "--edges",
                "/c/edges.tsv",
                "--edges-extra",
                "/c/edges_extra.tsv",
                "--batch",
                "10000",
                "--ceiling-mib",
                "11264",
                "--cache-mib",
                "4096",
                "--device",
                "nvme0n1",
                "--out",
                "/r/rich.json",
            ]
            .map(str::to_owned),
        )
        .unwrap();
        assert_eq!(args.db, "/root/data/rich.db");
        assert_eq!(args.titles, PathBuf::from("/c/titles.tsv"));
        assert_eq!(args.persons, PathBuf::from("/c/persons.tsv"));
        assert_eq!(args.dims, PathBuf::from("/c/dims.tsv"));
        assert_eq!(args.edges, PathBuf::from("/c/edges.tsv"));
        assert_eq!(args.edges_extra, PathBuf::from("/c/edges_extra.tsv"));
        assert_eq!(args.batch, 10_000);
        assert_eq!((args.ceiling_mib, args.cache_mib), (11264, 4096));
        assert_eq!(args.device, "nvme0n1");
        assert_eq!(args.out, Some(PathBuf::from("/r/rich.json")));
        let defaults = parse_args(Vec::new()).unwrap();
        assert!(defaults.dims.ends_with("csv-rich/dims.tsv"));
        assert_eq!(defaults.device, "nvme1n1");
    }

    #[test]
    fn malformed_arguments_fail() {
        let cases: [(&[&str], &str); 4] = [
            (&["--bogus", "1"], "unknown argument \"--bogus\""),
            (&["--edges-extra"], "--edges-extra requires a value"),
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
    /// `imdb-load-rich.rs` and the Neo4j loader; an empty one is `Null`.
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
