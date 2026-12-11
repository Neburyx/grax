//! Embedded (in-process) write workloads against an already-loaded benchmark database.
//!
//! Mirrors `bench/py/run_writes.py` leg for leg, so an embedded write number differs from an HTTP or
//! Bolt number only by transport:
//!
//! * `autocommit` — one `CREATE` per durable commit, the write latency comparison.
#![forbid(unsafe_code)]

use grax::Database;
use graxbench::{Budget, EmittedTuple, Stats};
use std::{
    borrow::Borrow,
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

/// Insert keys start here — above any dataset key, so writes never collide with read probes.
const KEY_BASE: u64 = 100_000_000;
const LEGS: [&str; 1] = ["autocommit"];
const STRUCTURED_OPS: usize = 1000;
const STRUCTURED_BATCH: usize = 1000;
const MAX_COMMON_BYTES: u64 = 256 * 1024;
const MAX_RESOURCE_BYTES: u64 = 1024;

#[derive(Debug)]
struct Config {
    db: PathBuf,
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
    // Accepted and validated now; the indexed update legs consume it.
    number("nodes", Some(10_000_000))?;
    let path = |name: &str| values.get(name).map(PathBuf::from);
    Ok(Config {
        db: path("db").ok_or("--db is required")?,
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

/// The declared embedded write cell for a leg, and the batch size its coordinate carries.
fn write_cell(leg: &str) -> (&'static str, Option<usize>) {
    match leg {
        "autocommit" => ("cell.write.autocommit_embedded", None),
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
    if !cfg.legs.iter().all(|leg| matches!(*leg, "autocommit")) {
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
    let mut results = serde_json::Map::new();
    let mut rows = Vec::new();
    for &leg in &cfg.legs {
        let stats = match leg {
            "autocommit" => autocommit(db, cfg.ops)?,
            other => unreachable!("leg {other} was validated at parse time"),
        };
        eprintln!(
            "{leg:<12} ops={} {:.3} ms p50 / {:.3} p99 / {:.0} ops/s",
            stats.ops, stats.p50_ms, stats.p99_ms, stats.ops_per_sec
        );
        if let Some(base) = &base_provenance {
            let (cell_id, batch_size) = write_cell(leg);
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
                base,
            )?);
        }
        results.insert(
            leg.to_owned(),
            serde_json::to_value(&stats).expect("Stats serialize"),
        );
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
    use grax::Value;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use graxbench::{create_db, intern, load_limits};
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
        let common = serde_json::json!({
            "schema_version": 1, "run_id": "rep-0123456789abcdef0123456789abcdef",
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
        let expected: Vec<(i64, String)> = (0..25)
            .map(|i| {
                let key = (KEY_BASE + i) as i64;
                (key, format!("w{key}"))
            })
            .collect();
        assert_eq!(found, expected);
        drop(reopened);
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
            .write_all(published["rows"].to_string().as_bytes())
            .unwrap();
        let validated = child.wait_with_output().unwrap();
        assert!(
            validated.status.success(),
            "live report validator rejected grax-write rows: {}",
            String::from_utf8_lossy(&validated.stderr)
        );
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
