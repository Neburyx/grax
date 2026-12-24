//! Embedded (in-process) read workloads over an already-loaded benchmark database.
//!
//! Mirrors `bench/py/runner.py` for the embedded transport: the same key streams, statement text,
//! untimed warm-up, shared-cursor worker pool, scan-workload cap, and nearest-rank statistics, so an
//! embedded number differs from an HTTP or Bolt number only by transport.
//!
//! Two dialects are measured for the key-seeded workloads: `literal` — `cap.a3.index_seek.inline_literal_equality`; it also pays a full parse/bind/plan per operation.
//! `param` — `cap.a3.index_seek.parameterized`; it is measured at a reduced operation count rather than quietly omitted.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::Value;
use graxbench::{query_keys, Budget, EmittedTuple, Spec, Stats, COUNTRIES};
use std::{
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
    time::{Duration, Instant},
};

type Params = HashMap<String, Value>;

const WORKLOADS: [&str; 7] = [
    "point_lookup",
    "one_hop",
    "two_hop",
    "var_len_1_3",
    "degree",
    "country_count",
    "range_scan",
];
const SCAN_WORKLOADS: [&str; 2] = ["country_count", "range_scan"];
const SCAN_OPS: usize = 20;
const WARMUP: usize = 20;
const MAX_COMMON_BYTES: u64 = 256 * 1024;
const MAX_RESOURCE_BYTES: u64 = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dialect {
    Literal,
    Param,
}

impl Dialect {
    fn as_str(self) -> &'static str {
        match self {
            Dialect::Literal => "literal",
            Dialect::Param => "param",
        }
    }
}

#[derive(Debug)]
struct Config {
    db: PathBuf,
    nodes: u64,
    ops: usize,
    threads: usize,
    ceiling_mib: usize,
    cache_mib: usize,
    dialect: Dialect,
    dialect_explicit: bool,
    workloads: Vec<&'static str>,
    cache_state: Option<String>,
    provenance: Option<PathBuf>,
    resource_facts: Option<PathBuf>,
    out: Option<PathBuf>,
}

fn parse_args(argv: &[String]) -> Result<Config, String> {
    let mut values: BTreeMap<&str, &str> = BTreeMap::new();
    let mut it = argv.iter();
    while let Some(flag) = it.next() {
        let key = flag
            .strip_prefix("--")
            .ok_or_else(|| format!("unexpected argument {flag:?}"))?;
        let known = [
            "db",
            "nodes",
            "ops",
            "threads",
            "ceiling-mib",
            "cache-mib",
            "dialect",
            "workloads",
            "cache-state",
            "provenance",
            "resource-facts",
            "out",
        ];
        let key = known
            .into_iter()
            .find(|k| *k == key)
            .ok_or_else(|| format!("unknown flag --{key}"))?;
        let value = it.next().ok_or_else(|| format!("--{key} needs a value"))?;
        if values.insert(key, value).is_some() {
            return Err(format!("--{key} given twice"));
        }
    }
    let number = |key: &str, default: Option<u64>| -> Result<u64, String> {
        match values.get(key) {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| format!("--{key} must be a non-negative integer, got {raw:?}")),
            None => default.ok_or_else(|| format!("--{key} is required")),
        }
    };
    let dialect = match values.get("dialect").copied() {
        None | Some("literal") => Dialect::Literal,
        Some("param") => Dialect::Param,
        Some(other) => return Err(format!("unknown dialect {other:?}")),
    };
    let workloads = values
        .get("workloads")
        .copied()
        .unwrap_or("point_lookup,one_hop,two_hop,var_len_1_3,degree")
        .split(',')
        .map(|name| {
            WORKLOADS
                .into_iter()
                .find(|w| *w == name)
                .ok_or_else(|| format!("unknown workload {name:?}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let threads = number("threads", Some(1))? as usize;
    if threads == 0 {
        return Err("--threads must be positive".to_owned());
    }
    let path = |key: &str| values.get(key).map(PathBuf::from);
    Ok(Config {
        db: path("db").ok_or("--db is required")?,
        nodes: number("nodes", Some(10_000_000))?,
        ops: number("ops", Some(2000))? as usize,
        threads,
        ceiling_mib: number("ceiling-mib", None)? as usize,
        cache_mib: number("cache-mib", None)? as usize,
        dialect,
        dialect_explicit: values.contains_key("dialect"),
        workloads,
        cache_state: values.get("cache-state").map(|s| s.to_string()),
        provenance: path("provenance"),
        resource_facts: path("resource-facts"),
        out: path("out"),
    })
}

/// One statement in `bench/py/graxbench_spec.py`'s exact text for this dialect: `literal` is its
/// `grax_literal` form and `param` its `grax_param` form.
fn statement(workload: &str, dialect: Dialect, k: u64) -> (String, Params) {
    let key = |name: &str, value: u64| Params::from([(name.to_owned(), Value::Int(value as i64))]);
    let literal = dialect == Dialect::Literal;
    match workload {
        "point_lookup" if literal => (
            format!("MATCH (n:Person {{key: {k}}}) RETURN n.name AS name, n.age AS age"),
            Params::new(),
        ),
        "point_lookup" => (
            "MATCH (n:Person) WHERE n.key = $k RETURN n.name AS name, n.age AS age".to_owned(),
            key("k", k),
        ),
        "one_hop" if literal => (
            format!("MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN b.key AS key"),
            Params::new(),
        ),
        "one_hop" => (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.key = $k RETURN b.key AS key".to_owned(),
            key("k", k),
        ),
        "two_hop" if literal => (
            format!(
                "MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) \
                 RETURN count(*) AS n"
            ),
            Params::new(),
        ),
        "two_hop" => (
            "MATCH (a:Person {key: $k})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) \
             RETURN count(*) AS n"
                .to_owned(),
            key("k", k),
        ),
        "var_len_1_3" if literal => (
            format!("MATCH (a:Person {{key: {k}}})-[:KNOWS*1..3]->(b:Person) RETURN count(*) AS n"),
            Params::new(),
        ),
        "var_len_1_3" => (
            "MATCH (a:Person {key: $k})-[:KNOWS*1..3]->(b:Person) RETURN count(*) AS n".to_owned(),
            key("k", k),
        ),
        "degree" if literal => (
            format!("MATCH (a:Person {{key: {k}}})-[:KNOWS]->(b:Person) RETURN count(*) AS n"),
            Params::new(),
        ),
        "degree" => (
            "MATCH (a:Person {key: $k})-[:KNOWS]->(b:Person) RETURN count(*) AS n".to_owned(),
            key("k", k),
        ),
        "country_count" => {
            let country = COUNTRIES[(k % COUNTRIES.len() as u64) as usize];
            if literal {
                (
                    format!("MATCH (n:Person) WHERE n.country = '{country}' RETURN count(*) AS n"),
                    Params::new(),
                )
            } else {
                (
                    "MATCH (n:Person) WHERE n.country = $c RETURN count(*) AS n".to_owned(),
                    Params::from([("c".to_owned(), Value::Str(country.to_owned()))]),
                )
            }
        }
        "range_scan" => {
            let (lo, hi) = (k, k + 1000);
            if literal {
                (
                    format!(
                        "MATCH (n:Person) WHERE n.key >= {lo} AND n.key < {hi} RETURN count(*) AS n"
                    ),
                    Params::new(),
                )
            } else {
                (
                    "MATCH (n:Person) WHERE n.key >= $lo AND n.key < $hi RETURN count(*) AS n"
                        .to_owned(),
                    Params::from([
                        ("lo".to_owned(), Value::Int(lo as i64)),
                        ("hi".to_owned(), Value::Int(hi as i64)),
                    ]),
                )
            }
        }
        other => unreachable!("workload {other} was validated at parse time"),
    }
}

fn workload_ops(workload: &str, ops: usize) -> usize {
    if SCAN_WORKLOADS.contains(&workload) {
        ops.min(SCAN_OPS)
    } else {
        ops
    }
}

/// Time one workload over `keys` with `threads` workers sharing one cursor. Any failed statement is
/// fatal: no partial sample is ever summarized.
fn run_workload<E>(
    execute: &E,
    workload: &str,
    dialect: Dialect,
    keys: &[u64],
    threads: usize,
) -> Result<Stats, String>
where
    E: Fn(&str, &Params) -> Result<u64, String> + Sync,
{
    if keys.is_empty() {
        return Err(format!("{workload}: no operations to measure"));
    }
    for &k in &keys[..keys.len().min(WARMUP)] {
        let (stmt, params) = statement(workload, dialect, k);
        execute(&stmt, &params).map_err(|e| format!("{workload} warm-up failed: {e}"))?;
    }

    let cursor = Mutex::new(0usize);
    let failed = AtomicBool::new(false);
    let samples: Mutex<Vec<Duration>> = Mutex::new(Vec::with_capacity(keys.len()));
    let rows_total = Mutex::new(0u64);
    let failure: Mutex<Option<String>> = Mutex::new(None);

    let t0 = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut local = Vec::new();
                let mut local_rows = 0u64;
                while !failed.load(Ordering::SeqCst) {
                    let i = {
                        let mut next = cursor.lock().expect("cursor lock");
                        let i = *next;
                        *next += 1;
                        i
                    };
                    let Some(&k) = keys.get(i) else { break };
                    let (stmt, params) = statement(workload, dialect, k);
                    let t = Instant::now();
                    match execute(&stmt, &params) {
                        Ok(rows) => {
                            local.push(t.elapsed());
                            local_rows += rows;
                        }
                        Err(e) => {
                            failed.store(true, Ordering::SeqCst);
                            failure.lock().expect("failure lock").get_or_insert(format!(
                                "{workload} measured statement failed: {e}"
                            ));
                            break;
                        }
                    }
                }
                samples.lock().expect("samples lock").extend(local);
                *rows_total.lock().expect("rows lock") += local_rows;
            });
        }
    });
    let wall = t0.elapsed();
    if let Some(error) = failure.into_inner().expect("failure lock") {
        return Err(error);
    }
    Ok(Stats::from_samples(
        samples.into_inner().expect("samples lock"),
        wall,
        rows_total.into_inner().expect("rows lock"),
    ))
}

/// The structured report coordinate this run publishes rows for: the producer-ready embedded read
/// families of `bench/py/report_surface.py` and their canonical sample sizes.
fn structured_cell(cfg: &Config) -> Result<&'static str, String> {
    if !cfg.dialect_explicit {
        return Err("structured read output requires explicit --dialect".to_owned());
    }
    let (cell, workloads, threads, ops): (&str, &[&str], &[usize], usize) =
        match (cfg.dialect, cfg.cache_state.as_deref()) {
            (Dialect::Literal, Some("warm")) => (
                "cell.read.grax_embedded_literal",
                &WORKLOADS,
                &[1, 4, 16],
                2000,
            ),
            (Dialect::Param, Some("warm")) => (
                "cell.read.grax_embedded_param_pair",
                &["point_lookup", "one_hop"],
                &[1],
                20,
            ),
            (Dialect::Literal, Some("cold")) => (
                "cell.read.grax_embedded_literal",
                &["point_lookup", "one_hop", "two_hop"],
                &[1],
                200,
            ),
            (Dialect::Param, Some("cold")) => {
                return Err("structured read coordinate is not producer-ready".to_owned())
            }
            _ => return Err("structured read output requires an exact --cache-state".to_owned()),
        };
    if !threads.contains(&cfg.threads) {
        return Err("structured read coordinate has a non-canonical concurrency".to_owned());
    }
    for workload in &cfg.workloads {
        let expected = if SCAN_WORKLOADS.contains(workload) {
            SCAN_OPS
        } else {
            ops
        };
        if !workloads.contains(workload) || workload_ops(workload, cfg.ops) != expected {
            return Err(format!(
                "structured read request for {workload} is not a canonical sample coordinate"
            ));
        }
    }
    Ok(cell)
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

/// Everything after argument parsing. `open` supplies the executor only after structured inputs
/// pass validation, so an invalid request never touches the database.
fn run_with<E, O>(cfg: &Config, open: O) -> Result<(), String>
where
    E: Fn(&str, &Params) -> Result<u64, String> + Sync,
    O: FnOnce() -> Result<E, String>,
{
    if let Some(out) = &cfg.out {
        remove_stale_output(out)?;
    }
    let structured = match (&cfg.provenance, &cfg.resource_facts) {
        (None, None) => None,
        (Some(common), Some(resource)) => {
            let cell = structured_cell(cfg)?;
            let provenance = serde_json::json!({
                "common": bounded_json(common, MAX_COMMON_BYTES)?,
                "resource_envelope": {
                    "os": bounded_json(resource, MAX_RESOURCE_BYTES)?,
                    "application": {"ceiling_mib": cfg.ceiling_mib, "cache_mib": cfg.cache_mib},
                },
            });
            Some((cell, provenance))
        }
        _ => return Err("structured read provenance inputs must be supplied together".to_owned()),
    };

    let execute = open()?;
    let spec = Spec::scaled(cfg.nodes);
    let mut results = serde_json::Map::new();
    let mut rows = Vec::new();
    for &workload in &cfg.workloads {
        let keys = query_keys(&spec, 1, workload_ops(workload, cfg.ops));
        let stats = run_workload(&execute, workload, cfg.dialect, &keys, cfg.threads)?;
        eprintln!(
            "{workload:<14} {:<13} t={} ops={} {:.3} ms p50 / {:.3} p99 / {:.0} ops/s",
            cfg.dialect.as_str(),
            cfg.threads,
            stats.ops,
            stats.p50_ms,
            stats.p99_ms,
            stats.ops_per_sec
        );
        if let Some((cell, provenance)) = &structured {
            rows.extend(stats.emitted_rows(
                cell,
                EmittedTuple {
                    engine: "grax".to_owned(),
                    transport: "embedded".to_owned(),
                    leg: None,
                    workload: Some(workload.to_owned()),
                    dialect: Some(cfg.dialect.as_str().to_owned()),
                    concurrency: Some(cfg.threads),
                    batch_size: None,
                },
                serde_json::json!({"cache_state": cfg.cache_state}),
                provenance,
            )?);
        }
        results.insert(
            workload.to_owned(),
            serde_json::to_value(&stats).expect("Stats serialize"),
        );
    }

    let (ceiling_mib, cache_mib) = (cfg.ceiling_mib, cfg.cache_mib);
    let mut report = serde_json::json!({
        "engine": "grax",
        "transport": "embedded",
        "dialect": cfg.dialect.as_str(),
        "threads": cfg.threads,
        "spec": {"nodes": cfg.nodes},
        "memory": {"ceiling_mib": ceiling_mib, "store_cache_mib": cache_mib, "redb_cache_mib": cache_mib},
        "workloads": results,
    });
    if structured.is_some() {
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
        let db = graxbench::open_db(
            cfg.db.to_str().ok_or("database path is not UTF-8")?,
            Budget {
                ceiling_mib: cfg.ceiling_mib,
                cache_mib: cfg.cache_mib,
            },
        );
        Ok(move |stmt: &str, params: &Params| {
            db.session()
                .run(stmt, params.clone())
                .map(|result| result.rows.len() as u64)
                .map_err(|e| e.to_string())
        })
    })
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if let Err(error) = run(&argv) {
        eprintln!("grax-read: {error}");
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
    use std::sync::atomic::AtomicUsize;

    const NODES: u64 = 300;
    const EPN: u64 = 2;

    fn fixture() -> (
        TemporaryCleanupAuthority,
        OwnedTemporaryDatabase<grax::Database>,
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("grax-read-unit").expect("reserve fixture"),
        );
        let database = OwnedTemporaryDatabase::create(&authority, |path| {
            Ok::<_, std::convert::Infallible>(create_db(
                path.to_str().expect("UTF-8 path"),
                Budget {
                    ceiling_mib: 1024,
                    cache_mib: 256,
                },
                load_limits(1_000_000, 256),
            ))
        })
        .expect("create fixture");
        let db = database.handle();
        let dict = intern(db);
        load_bulk(
            db,
            &dict,
            &Spec::new(NODES, EPN),
            NODES,
            NODES * EPN,
            false,
            EdgeOrder::AsWritten,
        );
        build_index(db, &dict);
        (authority, database)
    }

    fn executor(db: &grax::Database) -> impl Fn(&str, &Params) -> Result<u64, String> + Sync + '_ {
        move |stmt, params| {
            db.session()
                .run(stmt, params.clone())
                .map(|result| result.rows.len() as u64)
                .map_err(|e| e.to_string())
        }
    }

    fn config(out: Option<PathBuf>) -> Config {
        Config {
            db: PathBuf::from("/unused"),
            nodes: NODES,
            ops: 30,
            threads: 4,
            ceiling_mib: 1024,
            cache_mib: 256,
            dialect: Dialect::Literal,
            dialect_explicit: true,
            workloads: vec!["point_lookup"],
            cache_state: None,
            provenance: None,
            resource_facts: None,
            out,
        }
    }

    #[test]
    fn every_workload_runs_in_both_forms_with_exact_samples_and_rows() {
        let (_authority, database) = fixture();
        let execute = executor(database.handle());
        let ops = 30;
        let spec = Spec::scaled(NODES);
        for workload in WORKLOADS {
            let n = workload_ops(workload, ops);
            assert_eq!(
                n,
                if SCAN_WORKLOADS.contains(&workload) {
                    20
                } else {
                    30
                }
            );
            let keys = query_keys(&spec, 1, n);
            let literal = run_workload(&execute, workload, Dialect::Literal, &keys, 1).unwrap();
            let param = run_workload(&execute, workload, Dialect::Param, &keys, 1).unwrap();
            let expected_rows = match workload {
                "one_hop" => (n as u64) * EPN,
                _ => n as u64,
            };
            for stats in [&literal, &param] {
                assert_eq!(stats.ops, n, "{workload} sample count");
                assert_eq!(stats.rows_total, expected_rows, "{workload} rows");
            }
        }
    }

    #[test]
    fn worker_count_changes_concurrency_not_the_probe_set() {
        let (_authority, database) = fixture();
        let execute = executor(database.handle());
        let keys = query_keys(&Spec::scaled(NODES), 1, 200);
        let one = run_workload(&execute, "point_lookup", Dialect::Literal, &keys, 1).unwrap();
        let four = run_workload(&execute, "point_lookup", Dialect::Literal, &keys, 4).unwrap();
        assert_eq!((one.ops, one.rows_total), (200, 200));
        assert_eq!((four.ops, four.rows_total), (one.ops, one.rows_total));
    }

    #[test]
    fn a_failed_measured_statement_fails_the_run_and_publishes_nothing() {
        let calls = AtomicUsize::new(0);
        let failing = |_: &str, _: &Params| {
            if calls.fetch_add(1, Ordering::SeqCst) == 25 {
                Err("synthetic measured failure".to_owned())
            } else {
                Ok(1)
            }
        };
        let keys = query_keys(&Spec::scaled(NODES), 1, 100);
        let error = run_workload(&failing, "point_lookup", Dialect::Literal, &keys, 4)
            .expect_err("a measured failure must be fatal");
        assert!(error.contains("synthetic measured failure"), "{error}");

        let scratch = Scratch::new();
        let out = scratch.0.join("report.json");
        std::fs::write(&out, "stale").unwrap();
        calls.store(0, Ordering::SeqCst);
        let error =
            run_with(&config(Some(out.clone())), || Ok(failing)).expect_err("the run must fail");
        assert!(error.contains("synthetic measured failure"), "{error}");
        assert!(!out.exists(), "a failed run left a report behind");
    }

    #[test]
    fn a_request_that_fails_validation_still_removes_the_named_stale_output() {
        let scratch = Scratch::new();
        let out = scratch.0.join("report.json");
        let out_arg = out.to_str().unwrap().to_owned();
        for bad in [
            vec!["--workloads", "no_such_workload"],
            vec!["--dialect", "grax_literal"],
            vec!["--threads", "0"],
        ] {
            std::fs::write(&out, "stale").unwrap();
            let mut argv = vec![
                "--db",
                "/unused",
                "--ceiling-mib",
                "1024",
                "--cache-mib",
                "256",
            ];
            argv.extend(bad.iter().copied());
            argv.extend(["--out", out_arg.as_str()]);
            let argv: Vec<String> = argv.into_iter().map(str::to_owned).collect();
            run(&argv).expect_err("an invalid request must fail");
            assert!(!out.exists(), "{bad:?} left a stale report behind");
        }
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("grax-read-unit-{}-{nanos}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Scratch(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}
