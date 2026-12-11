//! Embedded (in-process) write workloads against an already-loaded benchmark database.
//!
//! Mirrors `bench/py/run_writes.py` leg for leg, so an embedded write number differs from an HTTP or
//! Bolt number only by transport:
//!
//! * `autocommit` — one `CREATE` per durable commit, the write latency comparison.
//! * `batch_txn` — `batch` `CREATE` statements inside one explicit transaction, the insert
//!   throughput comparison.
//! * `update` — `MATCH (n:Person {key: K}) SET n.age = V`, auto-committed: an indexed
//!   read-modify-write against the already-loaded dataset.
//! * `unwind` — `cap.a4.unwind.subset`'s own bounded row-list convenience `CREATE`, no
//!   correlated seek, tracked by `cell.write.unwind_embedded`/`unwind_http`.
//! * `update_unwind` — the R15 bulk update tracked by
//!   `cap.a4.write.indexed_update_throughput`.
#![forbid(unsafe_code)]

use grax::{params, Database, Value};
use graxbench::{query_keys, Budget, EmittedTuple, Spec, Stats};
use std::{
    borrow::Borrow,
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

/// Insert keys start here — above any dataset key, so writes never collide with read probes.
const KEY_BASE: u64 = 100_000_000;
const UPDATE_UNWIND_STATEMENT: &str =
    "UNWIND $rows AS r MATCH (n:Person {key: r.key}) SET n.age = r.age";
const UPDATE_UNWIND_ID: &str = "r15.update_unwind.v1";
/// `cap.a4.unwind.subset`'s own bounded row-list convenience shape (Phase 6b Slice 4, sub-slice
/// 4h, Story 4): a plain, non-correlated `UNWIND` create, matching `run_writes.py`'s
/// `bolt_backend`'s own `unwind` closure byte-for-byte so all three transports measure the
/// identical statement.
const UNWIND_CREATE_STATEMENT: &str =
    "UNWIND $rows AS r CREATE (:Bench {key: r.key, name: r.name})";
const UNWIND_CREATE_ID: &str = "a4.unwind_create.v1";
/// Disjoint from every other leg's own key range on both this binary and `run_writes.py` (embedded
/// and HTTP writes target the same persistent `$GRAXDB` file sequentially within one `run-all.sh`
/// invocation): `autocommit` = `KEY_BASE + i`, `batch_txn` = `KEY_BASE + 50_000_000 + i`,
/// `run_writes.py`'s own `autocommit`/`batch_txn`/`unwind` = `KEY_BASE +
/// {200,300,400}_000_000 + i`, R16 = `KEY_BASE + 1_000_000` through `+ 1_001_999`.
const UNWIND_CREATE_KEY_BASE: u64 = KEY_BASE + 500_000_000;
const BATCH_TXN_KEY_BASE: u64 = KEY_BASE + 50_000_000;
const LEGS: [&str; 5] = [
    "autocommit",
    "batch_txn",
    "update",
    "update_unwind",
    "unwind",
];
const UNWIND_CAPS: (u64, u64) = (1_000_000, 1_000_000);
const STRUCTURED_OPS: usize = 1000;
const STRUCTURED_BATCH: usize = 1000;
const MAX_COMMON_BYTES: u64 = 256 * 1024;
const MAX_RESOURCE_BYTES: u64 = 1024;

#[derive(Debug)]
struct Config {
    db: PathBuf,
    nodes: u64,
    ops: usize,
    batch: usize,
    ceiling_mib: usize,
    cache_mib: usize,
    legs: Vec<&'static str>,
    provenance: Option<PathBuf>,
    resource_facts: Option<PathBuf>,
    out: Option<PathBuf>,
}

fn parse_args(argv: &[String]) -> Result<Config, String> {
    const FLAGS: [&str; 10] = [
        "db",
        "nodes",
        "ops",
        "batch",
        "ceiling-mib",
        "cache-mib",
        "legs",
        "out",
        "provenance",
        "resource-facts",
    ];
    let mut values: BTreeMap<&str, &str> = BTreeMap::new();
    let mut it = argv.iter();
    while let Some(flag) = it.next() {
        let name = flag
            .strip_prefix("--")
            .ok_or_else(|| format!("unexpected argument {flag:?}"))?;
        let name = FLAGS
            .into_iter()
            .find(|known| *known == name)
            .ok_or_else(|| format!("unknown flag --{name}"))?;
        let value = it.next().ok_or_else(|| format!("--{name} needs a value"))?;
        if values.insert(name, value).is_some() {
            return Err(format!("--{name} given twice"));
        }
    }
    let number = |name: &str, default: Option<u64>| -> Result<u64, String> {
        match values.get(name) {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| format!("--{name} must be a non-negative integer, got {raw:?}")),
            None => default.ok_or_else(|| format!("--{name} is required")),
        }
    };
    let mut legs: Vec<&'static str> = Vec::new();
    for name in values
        .get("legs")
        .copied()
        .unwrap_or("autocommit,batch_txn,update")
        .split(',')
    {
        let leg = LEGS
            .into_iter()
            .find(|known| *known == name)
            .ok_or_else(|| format!("unknown leg {name:?}"))?;
        if legs.contains(&leg) {
            return Err(format!("leg {leg} given twice"));
        }
        legs.push(leg);
    }
    let batch = number("batch", Some(1000))? as usize;
    if batch == 0 {
        return Err("--batch must be positive".to_owned());
    }
    let ops = number("ops", Some(1000))? as usize;
    if ops == 0 {
        return Err("--ops must be positive".to_owned());
    }
    let nodes = number("nodes", Some(10_000_000))?;
    if nodes == 0 {
        return Err("--nodes must be positive".to_owned());
    }
    let path = |name: &str| values.get(name).map(PathBuf::from);
    Ok(Config {
        db: path("db").ok_or("--db is required")?,
        nodes,
        ops,
        batch,
        ceiling_mib: number("ceiling-mib", None)? as usize,
        cache_mib: number("cache-mib", None)? as usize,
        legs,
        provenance: path("provenance"),
        resource_facts: path("resource-facts"),
        out: path("out"),
    })
}

/// One single-row `CREATE` per durable commit, keys `KEY_BASE + i`.
fn autocommit(db: &Database, ops: usize) -> Result<Stats, String> {
    let session = db.session();
    let mut samples = Vec::with_capacity(ops);
    let t0 = Instant::now();
    for i in 0..ops as u64 {
        let key = KEY_BASE + i;
        let statement = format!("CREATE (:Bench {{key: {key}, name: 'w{key}'}})");
        let t = Instant::now();
        session
            .run(&statement, HashMap::new())
            .map_err(|e| format!("autocommit create failed: {e}"))?;
        samples.push(t.elapsed());
    }
    Ok(Stats::from_samples(samples, t0.elapsed(), ops as u64))
}

/// `batch` single-row `CREATE` statements in one explicit transaction, one timed sample per
/// transaction, keys `KEY_BASE + 50_000_000 + i`.
fn batch_txn(db: &Database, ops: usize, batch: usize) -> Result<Stats, String> {
    let transactions = (ops / batch).max(1);
    let mut samples = Vec::with_capacity(transactions);
    let t0 = Instant::now();
    for transaction in 0..transactions as u64 {
        let start = BATCH_TXN_KEY_BASE + transaction * batch as u64;
        let statements: Vec<String> = (start..start + batch as u64)
            .map(|key| format!("CREATE (:Bench {{key: {key}, name: 'b{key}'}})"))
            .collect();
        let t = Instant::now();
        let mut tx = db
            .begin_write()
            .map_err(|e| format!("batch_txn begin failed: {e}"))?;
        for statement in &statements {
            tx.run(statement, HashMap::new())
                .map_err(|e| format!("batch_txn create failed: {e}"))?;
        }
        tx.commit()
            .map_err(|e| format!("batch_txn commit failed: {e}"))?;
        samples.push(t.elapsed());
    }
    Ok(Stats::from_samples(
        samples,
        t0.elapsed(),
        (transactions * batch) as u64,
    ))
}

/// `cap.a4.unwind.subset`'s own bounded row-list convenience shape (`cell.write.unwind_embedded`,
/// Phase 6b Slice 4, sub-slice 4h, Story 4). One timed sample per statement, statements =
/// `(ops / batch).max(1)`, keys `KEY_BASE + 500_000_000 + i`.
fn unwind_create(
    db: &Database,
    ops: usize,
    batch: usize,
) -> Result<(Stats, serde_json::Value), String> {
    let statements = (ops / batch).max(1);
    let session = db.session();
    let mut samples = Vec::with_capacity(statements);
    let t0 = Instant::now();
    for statement_index in 0..statements as u64 {
        let start = UNWIND_CREATE_KEY_BASE + statement_index * batch as u64;
        let rows = (start..start + batch as u64)
            .map(|key| {
                Value::Map(BTreeMap::from([
                    ("key".to_owned(), Value::Int(key as i64)),
                    ("name".to_owned(), Value::Str(format!("u{key}"))),
                ]))
            })
            .collect();
        let t = Instant::now();
        session
            .run(
                UNWIND_CREATE_STATEMENT,
                params! { "rows" => Value::List(rows) },
            )
            .map_err(|e| format!("unwind create failed: {e}"))?;
        samples.push(t.elapsed());
    }
    let stats = Stats::from_samples(samples, t0.elapsed(), (statements * batch) as u64);
    let descriptor = serde_json::json!({
        "schema_version": 1,
        "statement_id": UNWIND_CREATE_ID,
        "rows_per_statement": batch,
        "statements": statements,
    });
    Ok((stats, descriptor))
}

/// `MATCH (n:Person {key: K}) SET n.age = V`, auto-committed, over `query_keys(spec, 3, ops)` with
/// `V = 20 + i % 60`; a repeated key keeps its last value.
fn update(db: &Database, spec: &Spec, ops: usize) -> Result<Stats, String> {
    let keys = query_keys(spec, 3, ops);
    let session = db.session();
    let mut samples = Vec::with_capacity(ops);
    let t0 = Instant::now();
    for (i, key) in keys.into_iter().enumerate() {
        let statement = format!(
            "MATCH (n:Person {{key: {key}}}) SET n.age = {}",
            20 + i % 60
        );
        let t = Instant::now();
        session
            .run(&statement, HashMap::new())
            .map_err(|e| format!("update failed: {e}"))?;
        samples.push(t.elapsed());
    }
    Ok(Stats::from_samples(samples, t0.elapsed(), ops as u64))
}

/// R15 parameterized indexed updates (`cap.a4.write.indexed_update_throughput`). One timed sample
/// per statement, statements = `(ops / batch).max(1)`, rows in `query_keys(spec, 3, n)` order with
/// `age = 20 + index % 60`.
fn update_unwind(
    db: &Database,
    spec: &Spec,
    ops: usize,
    batch: usize,
) -> Result<(Stats, serde_json::Value), String> {
    let statements = (ops / batch).max(1);
    let row_count = statements * batch;
    let keys = query_keys(spec, 3, row_count);
    let session = db.session();
    let mut samples = Vec::with_capacity(statements);
    let t0 = Instant::now();
    for statement_index in 0..statements {
        let start = statement_index * batch;
        let rows = (start..start + batch)
            .map(|index| {
                Value::Map(BTreeMap::from([
                    ("key".to_owned(), Value::Int(keys[index] as i64)),
                    ("age".to_owned(), Value::Int((20 + index % 60) as i64)),
                ]))
            })
            .collect();
        let t = Instant::now();
        session
            .run(
                UPDATE_UNWIND_STATEMENT,
                params! { "rows" => Value::List(rows) },
            )
            .map_err(|e| format!("update_unwind failed: {e}"))?;
        samples.push(t.elapsed());
    }
    let stats = Stats::from_samples(samples, t0.elapsed(), row_count as u64);
    let descriptor = serde_json::json!({
        "schema_version": 1,
        "statement_id": UPDATE_UNWIND_ID,
        "row_stream": 3,
        "age_base": 20,
        "age_modulus": 60,
        "rows_per_statement": batch,
        "statements": statements,
    });
    Ok((stats, descriptor))
}

fn unwind_caps() -> serde_json::Value {
    serde_json::json!({"max_unwind_list_len": UNWIND_CAPS.0, "max_rows": UNWIND_CAPS.1})
}

/// The declared embedded write cell for a leg, and the batch size its coordinate carries.
fn write_cell(leg: &str, batch: usize) -> (&'static str, Option<usize>) {
    match leg {
        "autocommit" => ("cell.write.autocommit_embedded", None),
        "batch_txn" => ("cell.write.batch_txn_embedded", Some(batch)),
        "update" => ("cell.write.update_embedded", None),
        "unwind" => ("cell.write.unwind_embedded", Some(batch)),
        other => unreachable!("leg {other} has no declared embedded write cell"),
    }
}

fn structured_admission(cfg: &Config) -> Result<(), String> {
    if cfg.ops != STRUCTURED_OPS {
        return Err("structured write request must use the canonical operation count".to_owned());
    }
    if cfg.batch != STRUCTURED_BATCH {
        return Err("structured write request must use the canonical batch size".to_owned());
    }
    if !cfg.legs.iter().all(|leg| {
        matches!(
            *leg,
            "autocommit" | "batch_txn" | "update" | "update_unwind" | "unwind"
        )
    }) {
        return Err("structured output cannot contain a non-ready report family".to_owned());
    }
    Ok(())
}

/// Read a regular file of at most `limit` bytes; the length is checked before and after reading.
fn read_bounded(path: &Path, limit: u64) -> Result<Vec<u8>, String> {
    let unreadable = |e: std::io::Error| format!("structured provenance input is unreadable: {e}");
    let file = std::fs::File::open(path).map_err(unreadable)?;
    let facts = file.metadata().map_err(unreadable)?;
    if !facts.is_file() || facts.len() == 0 || facts.len() > limit {
        return Err("structured provenance input is not a non-empty bounded file".to_owned());
    }
    let mut raw = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut raw)
        .map_err(unreadable)?;
    if raw.is_empty() || raw.len() as u64 > limit {
        return Err("structured provenance input is empty or oversized".to_owned());
    }
    Ok(raw)
}

fn bounded_json(path: &Path, limit: u64) -> Result<serde_json::Value, String> {
    serde_json::from_slice(&read_bounded(path, limit)?)
        .map_err(|_| "structured provenance input is not valid JSON".into())
}

/// Every `--out` value named on the command line, found before any other argument is judged, so a
/// request that fails validation still cannot leave an earlier report looking current.
fn named_outputs(argv: &[String]) -> Vec<PathBuf> {
    argv.windows(2)
        .filter(|pair| pair[0] == "--out")
        .map(|pair| PathBuf::from(&pair[1]))
        .collect()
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

/// Everything after argument parsing. `open` supplies the database only after structured inputs
/// pass validation, so an invalid request never touches it.
fn run_with<D, O>(cfg: &Config, open: O) -> Result<(), String>
where
    D: Borrow<Database>,
    O: FnOnce() -> Result<D, String>,
{
    if let Some(out) = &cfg.out {
        remove_stale_output(out)?;
    }
    let base_provenance = match (&cfg.provenance, &cfg.resource_facts) {
        (None, None) => None,
        (Some(common), Some(resource)) => {
            structured_admission(cfg)?;
            Some(serde_json::json!({
                "common": bounded_json(common, MAX_COMMON_BYTES)?,
                "resource_envelope": {
                    "os": bounded_json(resource, MAX_RESOURCE_BYTES)?,
                    "application": {"ceiling_mib": cfg.ceiling_mib, "cache_mib": cfg.cache_mib},
                },
                "write_caps": {"max_mutations": 1_000_000, "max_write_mib": 256},
            }))
        }
        _ => return Err("structured provenance inputs must be supplied together".to_owned()),
    };

    let database = open()?;
    let db = database.borrow();
    let spec = Spec::scaled(cfg.nodes);
    let mut results = serde_json::Map::new();
    let mut rows = Vec::new();
    for &leg in &cfg.legs {
        let (stats, producer) = match leg {
            "autocommit" => (autocommit(db, cfg.ops)?, None),
            "batch_txn" => (batch_txn(db, cfg.ops, cfg.batch)?, None),
            "update" => (update(db, &spec, cfg.ops)?, None),
            "update_unwind" => {
                let (stats, descriptor) = update_unwind(db, &spec, cfg.ops, cfg.batch)?;
                (stats, Some(descriptor))
            }
            "unwind" => {
                let (stats, descriptor) = unwind_create(db, cfg.ops, cfg.batch)?;
                (stats, Some(descriptor))
            }
            other => unreachable!("leg {other} was validated at parse time"),
        };
        eprintln!(
            "{leg:<12} ops={} {:.3} ms p50 / {:.3} p99 / {:.0} ops/s",
            stats.ops, stats.p50_ms, stats.p99_ms, stats.ops_per_sec
        );
        let mut measurement = serde_json::to_value(&stats).expect("Stats serialize");
        if let Some(producer) = producer {
            measurement["producer"] = producer;
        }
        if let Some(base) = base_provenance
            .as_ref()
            .filter(|_| matches!(leg, "update" | "update_unwind" | "unwind"))
        {
            let mut facts = base.clone();
            facts["sample_ops"] = serde_json::json!(stats.ops);
            if matches!(leg, "update_unwind" | "unwind") {
                facts["unwind_caps"] = unwind_caps();
            }
            measurement["provenance"] = facts;
        }
        if leg == "update_unwind" {
            // R15 remains a qualified diagnostic descriptor, not a numeric report row. P8 binds its
            // accepted evidence separately; emitting an unclaimed row here would be rejected.
            results.insert(leg.to_owned(), measurement);
            continue;
        }
        if let Some(base) = &base_provenance {
            let (cell_id, batch_size) = write_cell(leg, cfg.batch);
            let mut row_provenance = base.clone();
            if leg == "unwind" {
                row_provenance["unwind_caps"] = unwind_caps();
            }
            rows.extend(stats.emitted_rows(
                cell_id,
                EmittedTuple {
                    engine: "grax".to_owned(),
                    transport: "embedded".to_owned(),
                    leg: Some(leg.to_owned()),
                    workload: None,
                    dialect: None,
                    concurrency: None,
                    batch_size,
                },
                serde_json::json!({}),
                &row_provenance,
            )?);
        }
        results.insert(leg.to_owned(), measurement);
    }

    let mut report = serde_json::json!({
        "engine": "grax",
        "transport": "embedded",
        "phase": "write",
        "batch": cfg.batch,
        "legs": results,
    });
    if base_provenance.is_some() {
        report["rows"] = serde_json::to_value(&rows).expect("rows serialize");
    }
    let text = serde_json::to_string_pretty(&report).expect("report serializes");
    println!("{text}");
    if let Some(out) = &cfg.out {
        atomic_write(out, &text)?;
    }
    Ok(())
}

fn run(argv: &[String]) -> Result<(), String> {
    for out in named_outputs(argv) {
        remove_stale_output(&out)?;
    }
    let cfg = parse_args(argv)?;
    run_with(&cfg, || {
        if !cfg.db.exists() {
            return Err(format!("database does not exist: {}", cfg.db.display()));
        }
        Ok(graxbench::open_db(
            cfg.db.to_str().ok_or("database path is not UTF-8")?,
            Budget {
                ceiling_mib: cfg.ceiling_mib,
                cache_mib: cfg.cache_mib,
            },
        ))
    })
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if let Err(error) = run(&argv) {
        eprintln!("grax-write: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use graxbench::{build_index, create_db, intern, load_bulk, load_limits, EdgeOrder};
    use std::process::{Command, Stdio};

    const BUDGET: Budget = Budget {
        ceiling_mib: 1024,
        cache_mib: 256,
    };

    fn fixture() -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("grax-write-unit").expect("reserve fixture"),
        );
        let database = OwnedTemporaryDatabase::create(&authority, |path| {
            Ok::<_, std::convert::Infallible>(create_db(
                path.to_str().expect("UTF-8 path"),
                BUDGET,
                load_limits(1_000_000, 256),
            ))
        })
        .expect("create fixture");
        intern(database.handle());
        (authority, database)
    }

    fn config(ops: usize, out: Option<PathBuf>) -> Config {
        Config {
            db: PathBuf::from("/unused"),
            nodes: 1000,
            ops,
            batch: 1000,
            ceiling_mib: BUDGET.ceiling_mib,
            cache_mib: BUDGET.cache_mib,
            legs: vec!["autocommit"],
            provenance: None,
            resource_facts: None,
            out,
        }
    }

    /// A fixture carrying `nodes` indexed `Person` nodes (one edge each), as the update legs need.
    fn indexed_fixture(
        nodes: u64,
    ) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
        let (authority, database) = fixture();
        let db = database.handle();
        let dict = intern(db);
        load_bulk(
            db,
            &dict,
            &Spec::new(nodes, 1),
            nodes,
            nodes,
            false,
            EdgeOrder::AsWritten,
        );
        build_index(db, &dict);
        (authority, database)
    }

    /// The age each key must hold after the update stream: the last write wins for a repeated key.
    fn expected_ages(nodes: u64, count: usize) -> BTreeMap<u64, i64> {
        query_keys(&Spec::new(nodes, 1), 3, count)
            .into_iter()
            .enumerate()
            .map(|(index, key)| (key, (20 + index % 60) as i64))
            .collect()
    }

    fn assert_reopened_ages(authority: &TemporaryCleanupAuthority, expected: &BTreeMap<u64, i64>) {
        let path = authority.path().expect("fixture path");
        let reopened = graxbench::open_db(path.to_str().unwrap(), BUDGET);
        let session = reopened.session();
        for (key, age) in expected {
            let found = session
                .run(
                    &format!("MATCH (n:Person {{key: {key}}}) RETURN n.age AS age"),
                    HashMap::new(),
                )
                .unwrap();
            assert_eq!(found.rows.len(), 1, "key {key}");
            assert!(
                matches!(&found.rows[0][0], grax::ResultCell::Value(Value::Int(a)) if a == age),
                "key {key}: expected age {age}, found {:?}",
                found.rows[0][0]
            );
        }
    }

    fn run_python(source: &str, args: &[&Path]) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let output = Command::new("python3")
            .arg("-c")
            .arg(source)
            .arg(&root)
            .args(args)
            .output()
            .expect("run python3");
        assert!(
            output.status.success(),
            "python consumer rejected the report: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn update_sets_the_streamed_ages_and_the_last_write_wins_after_reopen() {
        const NODES: u64 = 100;
        const OPS: usize = 200;
        let expected = expected_ages(NODES, OPS);
        assert!(expected.len() < OPS, "the stream must repeat a key");
        let (authority, database) = indexed_fixture(NODES);
        let scratch = Scratch::new();
        let out = scratch.0.join("report.json");
        let cfg = Config {
            nodes: NODES,
            ..leg_config("update", OPS, 1000, &out)
        };
        run_with(&cfg, || Ok(database.handle())).unwrap();
        let leg = &report(&out)["legs"]["update"];
        assert_eq!(
            (leg["ops"].as_u64(), leg["rows_total"].as_u64()),
            (Some(200), Some(200))
        );
        assert!(leg.get("provenance").is_none(), "unstructured run");
        drop(database);
        assert_reopened_ages(&authority, &expected);
    }

    #[test]
    fn update_unwind_runs_one_frozen_statement_that_merges_and_persists() {
        const NODES: u64 = 2000;
        let (authority, database) = indexed_fixture(NODES);
        let scratch = Scratch::new();
        let canonical = scratch.0.join("canonical.json");
        let isolated = scratch.0.join("isolated.json");
        run_with(
            &config(3, Some(canonical.clone())),
            || Ok(database.handle()),
        )
        .unwrap();
        let cfg = Config {
            nodes: NODES,
            ..leg_config("update_unwind", 1000, 1000, &isolated)
        };
        run_with(&cfg, || Ok(database.handle())).unwrap();
        let published = report(&isolated);
        let leg = &published["legs"]["update_unwind"];
        assert_eq!(
            (leg["ops"].as_u64(), leg["rows_total"].as_u64()),
            (Some(1), Some(1000))
        );
        assert_eq!(
            leg["producer"],
            serde_json::json!({
                "schema_version": 1, "statement_id": "r15.update_unwind.v1", "row_stream": 3,
                "age_base": 20, "age_modulus": 60, "rows_per_statement": 1000, "statements": 1,
            })
        );
        assert!(published.get("rows").is_none());
        assert!(!std::fs::read_to_string(&isolated)
            .unwrap()
            .contains("UNWIND $rows"));
        run_python(
            "import os,sys; sys.path.insert(0, os.path.join(sys.argv[1], 'bench/py')); \
             import merge_write_report as m; sys.exit(m._main(sys.argv[2:] + ['update_unwind']))",
            &[&canonical, &isolated],
        );
        let merged = report(&canonical);
        assert_eq!(merged["legs"]["update_unwind"], *leg);
        assert_eq!(merged["legs"]["autocommit"]["ops"], 3);
        drop(database);
        assert_reopened_ages(&authority, &expected_ages(NODES, 1000));
    }

    /// `run-all.sh`'s two structured R15 embedded runs, consumed by the live R15 cell validator.
    #[test]
    fn structured_r15_runs_carry_exact_per_leg_provenance_for_the_r15_validator() {
        const NODES: u64 = 2000;
        let (_authority, database) = indexed_fixture(NODES);
        let scratch = Scratch::new();
        let (common, os) = write_provenance_for(&scratch.0, "r15-0123456789abcdef0123456789abcdef");
        for (leg, bulk) in [("update", "False"), ("update_unwind", "True")] {
            let out = scratch.0.join(format!("{leg}.json"));
            let cfg = Config {
                nodes: NODES,
                ceiling_mib: 11264,
                cache_mib: 4096,
                provenance: Some(common.clone()),
                resource_facts: Some(os.clone()),
                ..leg_config(leg, 1000, 1000, &out)
            };
            run_with(&cfg, || Ok(database.handle())).unwrap();
            let published = report(&out);
            let rows = published["rows"].as_array().expect("structured rows");
            assert_eq!(rows.len(), if leg == "update" { 8 } else { 0 }, "{leg}");
            if leg == "update" {
                assert_live_validator_accepts(&published["rows"]);
            }
            run_python(
                &format!(
                    "import os,sys; sys.path.insert(0, os.path.join(sys.argv[1], 'bench/py')); \
                     import json, r15_evidence as r; \
                     r.validate_cell(json.load(open(sys.argv[2])), \
                     'cell.write.{leg}_embedded', 'embedded', '{leg}', {bulk})"
                ),
                &[&out],
            );
        }
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir()
                .join(format!("grax-write-unit-{}-{nanos}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Scratch(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// The frozen Grax common identity and OS facts that `phase6b_report_producers` binds.
    fn write_provenance(dir: &Path) -> (PathBuf, PathBuf) {
        write_provenance_for(dir, "rep-0123456789abcdef0123456789abcdef")
    }

    /// The same identity under another run-id namespace (`r15-...` for the R15 validator).
    fn write_provenance_for(dir: &Path, run_id: &str) -> (PathBuf, PathBuf) {
        let common = serde_json::json!({
            "schema_version": 1, "run_id": run_id,
            "commit_id": "0123456789abcdef0123456789abcdef01234567", "hostname": "bench-host",
            "cpu_ram_spec": {"architecture": "x86_64", "cpu_model": "fixture_cpu",
                             "logical_cpus": 16, "ram_bytes": 68_719_476_736u64},
            "toolchain": {"rustc": "rustc_1.90.0", "cargo": "cargo_1.90.0", "python": "3.13.5"},
            "storage_medium": "nvme", "dedicated_host_ack": true, "storage_medium_verified": true,
            "host_equivalence": {"instance_type": "c7i.4xlarge", "kernel_version": "6.8.0",
                                 "mount_options": "rw,noatime"},
            "durability": {"grax_mode": "Immediate"},
            "dataset_config": {"nodes": 10_000_000, "edges_per_node": 4,
                               "seed": 6_840_143_425_043_995_324u64},
            "grax_artifact": {"commit_id": "0123456789abcdef0123456789abcdef01234567",
                              "binaries": {"grax_write_sha256": "a".repeat(64),
                                           "grax_serve_sha256": "b".repeat(64)}},
        });
        let os = serde_json::json!({
            "schema_version": 1, "platform": "linux", "architecture": "x86_64",
            "memory_max_bytes": 12_884_901_888u64, "memory_swap_max_bytes": 0,
            "memory_accounting": true, "cpu_quota_micros_per_sec": 16_000_000,
            "cpu_quota_cores": 16, "cpu_accounting": true,
        });
        let common_path = dir.join("common.json");
        let os_path = dir.join("resource.json");
        std::fs::write(&common_path, common.to_string()).unwrap();
        std::fs::write(&os_path, os.to_string()).unwrap();
        (common_path, os_path)
    }

    fn report(path: &Path) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(path).expect("read report")).expect("report JSON")
    }

    #[test]
    fn autocommit_leg_reports_its_samples_and_its_keys_survive_reopen() {
        let (authority, database) = fixture();
        let scratch = Scratch::new();
        let out = scratch.0.join("report.json");
        run_with(&config(25, Some(out.clone())), || Ok(database.handle())).unwrap();
        let published = report(&out);
        assert_eq!(published["engine"], "grax");
        assert_eq!(published["transport"], "embedded");
        assert_eq!(published["phase"], "write");
        assert_eq!(published["batch"], 1000);
        assert_eq!(published["legs"]["autocommit"]["ops"], 25);
        assert_eq!(published["legs"]["autocommit"]["rows_total"], 25);
        assert!(published.get("rows").is_none());

        drop(database);
        assert_eq!(
            reopened_bench_rows(&authority),
            expected_rows(KEY_BASE, 25, 'w')
        );
    }

    /// Every `Bench` node's `(key, name)` after closing and reopening the fixture, sorted.
    fn reopened_bench_rows(authority: &TemporaryCleanupAuthority) -> Vec<(i64, String)> {
        let path = authority.path().expect("fixture path");
        let reopened = graxbench::open_db(path.to_str().unwrap(), BUDGET);
        let found = reopened
            .session()
            .run(
                "MATCH (n:Bench) RETURN n.key AS key, n.name AS name",
                HashMap::new(),
            )
            .unwrap();
        let mut found: Vec<(i64, String)> = found
            .rows
            .iter()
            .map(|row| match (&row[0], &row[1]) {
                (
                    grax::ResultCell::Value(Value::Int(key)),
                    grax::ResultCell::Value(Value::Str(name)),
                ) => (*key, name.clone()),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        found.sort();
        found
    }

    fn expected_rows(start: u64, count: u64, prefix: char) -> Vec<(i64, String)> {
        (start..start + count)
            .map(|key| (key as i64, format!("{prefix}{key}")))
            .collect()
    }

    fn leg_config(leg: &'static str, ops: usize, batch: usize, out: &Path) -> Config {
        Config {
            batch,
            legs: vec![leg],
            ..config(ops, Some(out.to_path_buf()))
        }
    }

    #[test]
    fn batch_txn_commits_one_sample_per_transaction_and_its_keys_survive_reopen() {
        let (authority, database) = fixture();
        let scratch = Scratch::new();
        let out = scratch.0.join("report.json");
        run_with(&leg_config("batch_txn", 7, 3, &out), || {
            Ok(database.handle())
        })
        .unwrap();
        let leg = &report(&out)["legs"]["batch_txn"];
        assert_eq!(leg["ops"], 2, "one sample per transaction");
        assert_eq!(leg["rows_total"], 6);
        drop(database);
        assert_eq!(
            reopened_bench_rows(&authority),
            expected_rows(BATCH_TXN_KEY_BASE, 6, 'b')
        );
    }

    #[test]
    fn unwind_runs_one_sample_per_statement_with_its_descriptor_and_keys() {
        let (authority, database) = fixture();
        let scratch = Scratch::new();
        let out = scratch.0.join("report.json");
        run_with(&leg_config("unwind", 8, 4, &out), || Ok(database.handle())).unwrap();
        let leg = &report(&out)["legs"]["unwind"];
        assert_eq!(leg["ops"], 2, "one sample per statement");
        assert_eq!(leg["rows_total"], 8);
        assert_eq!(
            leg["producer"],
            serde_json::json!({
                "schema_version": 1,
                "statement_id": "a4.unwind_create.v1",
                "rows_per_statement": 4,
                "statements": 2,
            })
        );
        assert!(leg.get("provenance").is_none(), "unstructured run");
        drop(database);
        assert_eq!(
            reopened_bench_rows(&authority),
            expected_rows(UNWIND_CREATE_KEY_BASE, 8, 'u')
        );
    }

    #[test]
    fn canonical_structured_autocommit_publishes_eight_validator_accepted_rows() {
        let (_authority, database) = fixture();
        let scratch = Scratch::new();
        let (common, os) = write_provenance(&scratch.0);
        let out = scratch.0.join("report.json");
        let cfg = Config {
            // The frozen application envelope the validator binds; the fixture keeps its own budget.
            ceiling_mib: 11264,
            cache_mib: 4096,
            provenance: Some(common),
            resource_facts: Some(os),
            ..config(STRUCTURED_OPS, Some(out.clone()))
        };
        run_with(&cfg, || Ok(database.handle())).unwrap();
        let published = report(&out);
        assert_eq!(published["legs"]["autocommit"]["ops"], 1000);
        let rows = published["rows"].as_array().expect("structured rows");
        assert_eq!(rows.len(), 8);
        assert!(rows
            .iter()
            .all(|row| row["cell_id"] == "cell.write.autocommit_embedded"));

        assert_live_validator_accepts(&published["rows"]);
    }

    fn assert_live_validator_accepts(rows: &serde_json::Value) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut child = Command::new("python3")
            .args([
                "-c",
                "import json,os,sys; sys.path.insert(0, os.path.join(sys.argv[1], 'bench/py')); \
                 import report_artifact; report_artifact.validate_rows(json.load(sys.stdin))",
            ])
            .arg(root)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run the live report validator");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(rows.to_string().as_bytes())
            .unwrap();
        let validated = child.wait_with_output().unwrap();
        assert!(
            validated.status.success(),
            "live report validator rejected grax-write rows: {}",
            String::from_utf8_lossy(&validated.stderr)
        );
    }

    /// `run-all.sh`'s structured embedded write coordinate: three legs, 24 accepted rows.
    #[test]
    fn run_all_structured_write_coordinate_publishes_three_cells_of_accepted_rows() {
        let (_authority, database) = fixture();
        let scratch = Scratch::new();
        let (common, os) = write_provenance(&scratch.0);
        let out = scratch.0.join("report.json");
        let cfg = Config {
            ceiling_mib: 11264,
            cache_mib: 4096,
            legs: vec!["autocommit", "batch_txn", "unwind"],
            provenance: Some(common),
            resource_facts: Some(os),
            ..config(STRUCTURED_OPS, Some(out.clone()))
        };
        run_with(&cfg, || Ok(database.handle())).unwrap();
        let published = report(&out);
        let rows = published["rows"].as_array().expect("structured rows");
        assert_eq!(rows.len(), 24);
        for (cell, count) in [
            ("cell.write.autocommit_embedded", 8),
            ("cell.write.batch_txn_embedded", 8),
            ("cell.write.unwind_embedded", 8),
        ] {
            assert_eq!(
                rows.iter().filter(|row| row["cell_id"] == cell).count(),
                count,
                "{cell}"
            );
        }
        let unwind = &published["legs"]["unwind"];
        assert_eq!(unwind["provenance"]["sample_ops"], 1);
        assert_eq!(
            unwind["provenance"]["unwind_caps"],
            serde_json::json!({"max_unwind_list_len": 1_000_000, "max_rows": 1_000_000})
        );
        assert!(published["legs"]["batch_txn"].get("provenance").is_none());
        assert_live_validator_accepts(&published["rows"]);
    }

    #[test]
    fn rejected_structured_requests_remove_the_stale_output_before_opening() {
        let scratch = Scratch::new();
        let (common, os) = write_provenance(&scratch.0);
        let malformed = scratch.0.join("malformed.json");
        std::fs::write(&malformed, "{").unwrap();
        let out = scratch.0.join("report.json");
        for (ops, common, case) in [
            ("999", &common, "non-canonical operation count"),
            ("1000", &malformed, "malformed provenance"),
        ] {
            std::fs::write(&out, "stale").unwrap();
            let argv: Vec<String> = [
                "--db",
                "/unused",
                "--ops",
                ops,
                "--batch",
                "1000",
                "--ceiling-mib",
                "11264",
                "--cache-mib",
                "4096",
                "--legs",
                "autocommit",
                "--provenance",
                common.to_str().unwrap(),
                "--resource-facts",
                os.to_str().unwrap(),
                "--out",
                out.to_str().unwrap(),
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            let error = run(&argv).expect_err(case);
            assert!(
                !error.contains("database does not exist"),
                "{case}: {error}"
            );
            assert!(!out.exists(), "{case} left a stale report behind");
        }
    }
}
