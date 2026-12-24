//! The synthetic-dataset loader: generates the shared spec's node tuples and edge triples in process
//! and loads them into a fresh Grax database, phase by phase, for the load legs of `run-all.sh`.
//!
//! Node paths (`--node-mode`):
//! * `--node-mode stmt` — one single-row `CREATE` per node, `--batch` statements per explicit
//!   transaction. Statement parity with a Bolt client issuing individual `CREATE`s in a
//!   transaction; goes through lex/parse/bind/plan/execute per node.
//! * `--node-mode batch` — one `WriteTxn::ingest` call per transaction carrying `--batch` nodes.
//!   Transaction parity with Neo4j's `UNWIND $rows AS r CREATE (...)`: one call, one transaction,
//!   `batch` elements.
//!
//! Edge-phase query concepts are identified by `cap.a1.relationship_create.two_anchor` and
//! `cap.a2.create.fresh_slot_semantics`; this historical loader uses `ingest` batches.
//!
//! The index is built BETWEEN the node and edge phases and timed until it is online, as the Neo4j
//! loader does. The statement path never sees a `NodeId`, so before its edge phase it recovers the
//! key-to-id mapping by reading it back, timed separately as `id_recovery_secs`. `--phases nodes`
//! stops after the node phase (the statement-parity leg). The edge order defaults to `AsWritten`;
//! `--edge-order sorted-by-dst` opts into the separately labeled locality order.
//!
//! The report goes to stdout and, with `--out`, to that file. Progress goes to stderr.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax_storage::MeasurementAvailability;
use graxbench::{
    build_index, create_db, intern, load_edges_batch, load_limits, load_nodes_batch,
    load_nodes_stmt, node_ids_by_key, Budget, EdgeOrder, Spec,
};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeMode {
    Stmt,
    Batch,
}

impl NodeMode {
    fn as_str(self) -> &'static str {
        match self {
            NodeMode::Stmt => "stmt",
            NodeMode::Batch => "batch",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phases {
    All,
    Nodes,
}

impl Phases {
    fn as_str(self) -> &'static str {
        match self {
            Phases::All => "all",
            Phases::Nodes => "nodes",
        }
    }
}

#[derive(Debug)]
struct Args {
    db: PathBuf,
    nodes: u64,
    epn: u64,
    batch: u64,
    edge_batch: u64,
    node_mode: NodeMode,
    phases: Phases,
    edge_order: EdgeOrder,
    max_mutations: u64,
    max_write_mib: u64,
    ceiling_mib: usize,
    cache_mib: usize,
    out: Option<PathBuf>,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let defaults = grax_storage::WriteLimits::default();
    let mut db = None;
    let mut nodes = Spec::FULL.nodes;
    let mut epn = Spec::FULL.edges_per_node;
    let mut batch = 10_000u64;
    let mut edge_batch = 10_000u64;
    let mut node_mode = NodeMode::Batch;
    let mut phases = Phases::All;
    let mut edge_order = EdgeOrder::AsWritten;
    let mut max_mutations = defaults.max_write_mutations;
    let mut max_write_mib = defaults.max_write_bytes >> 20;
    let mut ceiling_mib = 11 * 1024usize;
    let mut cache_mib = 4 * 1024usize;
    let mut out = None;

    fn positive<T: std::str::FromStr + PartialEq + Default>(
        flag: &str,
        value: &str,
    ) -> Result<T, String>
    where
        T::Err: std::fmt::Display,
    {
        let parsed: T = value
            .parse()
            .map_err(|e| format!("{flag} {value:?}: {e}"))?;
        if parsed == T::default() {
            return Err(format!("{flag} must be positive"));
        }
        Ok(parsed)
    }

    let mut it = args.into_iter();
    while let Some(flag) = it.next() {
        let value = it
            .next()
            .ok_or_else(|| format!("{flag} requires a value"))?;
        match flag.as_str() {
            "--db" => db = Some(PathBuf::from(value)),
            "--nodes" => nodes = positive(&flag, &value)?,
            "--epn" => epn = positive(&flag, &value)?,
            "--batch" => batch = positive(&flag, &value)?,
            "--edge-batch" => edge_batch = positive(&flag, &value)?,
            "--node-mode" => {
                node_mode = match value.as_str() {
                    "stmt" => NodeMode::Stmt,
                    "batch" => NodeMode::Batch,
                    other => return Err(format!("--node-mode {other:?}: expected stmt or batch")),
                }
            }
            "--phases" => {
                phases = match value.as_str() {
                    "all" => Phases::All,
                    "nodes" => Phases::Nodes,
                    other => return Err(format!("--phases {other:?}: expected all or nodes")),
                }
            }
            "--edge-order" => {
                edge_order = match value.as_str() {
                    "as-written" => EdgeOrder::AsWritten,
                    "sorted-by-dst" => EdgeOrder::SortedByDst,
                    other => {
                        return Err(format!(
                            "--edge-order {other:?}: expected as-written or sorted-by-dst"
                        ))
                    }
                }
            }
            "--max-mutations" => max_mutations = positive(&flag, &value)?,
            "--max-write-mib" => max_write_mib = positive(&flag, &value)?,
            "--ceiling-mib" => ceiling_mib = positive(&flag, &value)?,
            "--cache-mib" => cache_mib = positive(&flag, &value)?,
            "--out" => out = Some(PathBuf::from(value)),
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(Args {
        db: db.ok_or("--db is required")?,
        nodes,
        epn,
        batch,
        edge_batch,
        node_mode,
        phases,
        edge_order,
        max_mutations,
        max_write_mib,
        ceiling_mib,
        cache_mib,
        out,
    })
}

/// Load the dataset into a fresh database at `args.db` and return the report. Any load, verification
/// or measurement failure panics, so a failed run publishes nothing.
fn run(args: &Args) -> serde_json::Value {
    let spec = Spec::new(args.nodes, args.epn);
    let budget = Budget {
        ceiling_mib: args.ceiling_mib,
        cache_mib: args.cache_mib,
    };
    let (batch, edge_batch) = (args.batch, args.edge_batch);
    let (max_mutations, max_write_mib) = (args.max_mutations, args.max_write_mib);
    let node_mode = args.node_mode.as_str();
    let phases = args.phases.as_str();
    let edge_order = args.edge_order;
    let db_path = args.db.to_str().expect("database path must be UTF-8");

    let db = create_db(db_path, budget, load_limits(max_mutations, max_write_mib));
    let dict = intern(&db);

    let (node_secs, batch_ids) = match args.node_mode {
        NodeMode::Batch => {
            let (secs, ids) = load_nodes_batch(&db, &dict, &spec, batch, true);
            (secs, Some(ids))
        }
        NodeMode::Stmt => (load_nodes_stmt(&db, &spec, batch, true), None),
    };
    let (index_secs, id_recovery_secs, edge_secs) = match args.phases {
        Phases::Nodes => (0.0, 0.0, 0.0),
        Phases::All => {
            let index_secs = build_index(&db, &dict);
            let (id_recovery_secs, ids) = match batch_ids {
                Some(ids) => (0.0, ids),
                None => {
                    let started = Instant::now();
                    let ids = node_ids_by_key(&db, &spec);
                    (started.elapsed().as_secs_f64(), ids)
                }
            };
            let edge_secs = load_edges_batch(&db, &dict, &spec, &ids, edge_batch, true, edge_order);
            (index_secs, id_recovery_secs, edge_secs)
        }
    };
    let total = node_secs + index_secs + id_recovery_secs + edge_secs;

    let (verified_nodes, verified_edges) = {
        let view = db.storage().snapshot_read().expect("snapshot read");
        (
            view.node_count().expect("node count"),
            view.edge_count().expect("edge count"),
        )
    };
    let expected_edges = match args.phases {
        Phases::All => spec.edges(),
        Phases::Nodes => 0,
    };
    assert_eq!(
        verified_nodes, spec.nodes,
        "every node must have been created"
    );
    assert_eq!(
        verified_edges, expected_edges,
        "every edge must have been created"
    );

    let measurements = db
        .storage()
        .lifecycle_measurements()
        .expect("lifecycle measurements");
    let file_bytes = measurements.physical_bytes;
    let stored = match measurements.backend_stored_bytes {
        MeasurementAvailability::Available(bytes) => bytes,
        MeasurementAvailability::Unavailable => {
            panic!("stored-byte measurement unavailable for selected backend")
        }
    };

    let report = serde_json::json!({
        "engine": "grax",
        "phase": "load",
        "node_mode": node_mode,
        "phases": phases,
        "edge_mode": "ingest-batch",
        "edge_order": edge_order.as_report_str(),
        "spec": {"nodes": spec.nodes, "edges": spec.edges(), "edges_per_node": spec.edges_per_node,
                 "seed": format!("{:#x}", spec.seed)},
        "batch": batch,
        "edge_batch": edge_batch,
        "write_caps": {"max_mutations": max_mutations, "max_write_mib": max_write_mib},
        "memory": {"ceiling_mib": budget.ceiling_mib, "store_cache_mib": budget.cache_mib, "redb_cache_mib": budget.cache_mib},
        "node_secs": node_secs,
        "index_secs": index_secs,
        "edge_secs": edge_secs,
        "id_recovery_secs": id_recovery_secs,
        "total_secs": total,
        "node_rate_per_sec": spec.nodes as f64 / node_secs,
        "edge_rate_per_sec": spec.edges() as f64 / edge_secs,
        "store_physical_bytes": file_bytes,
        "store_logical_bytes": stored,
        "redb_stored_bytes": stored,
        "stored_bytes_per_element": stored as f64 / (spec.nodes + spec.edges()) as f64,
        "verified": {"nodes": verified_nodes, "edges": verified_edges},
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

fn main() {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("grax-load: {e}");
            std::process::exit(2);
        }
    };
    if let Some(out) = &args.out {
        if let Err(e) = remove_stale_output(out) {
            eprintln!("grax-load: {e}");
            std::process::exit(1);
        }
    }
    let report = run(&args);
    let text = serde_json::to_string_pretty(&report).expect("serialize report");
    if let Some(out) = &args.out {
        if let Err(e) = atomic_write(out, &text) {
            eprintln!("grax-load: {e}");
            std::process::exit(1);
        }
    }
    println!("{text}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax::{ResultCell, Value};
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::collections::BTreeMap;

    /// Sorted `(key, name, age, country)` nodes and `(src key, dst key, weight)` edges.
    type Graph = (Vec<(i64, String, i64, String)>, Vec<(i64, i64, i64)>);

    /// The 22 neutral top-level report keys. The Slice 7c report has 23: the remaining one is the
    /// governed one-release compatibility alias of `store_logical_bytes`.
    const NEUTRAL_KEYS: [&str; 22] = [
        "batch",
        "edge_batch",
        "edge_mode",
        "edge_order",
        "edge_rate_per_sec",
        "edge_secs",
        "engine",
        "id_recovery_secs",
        "index_secs",
        "memory",
        "node_mode",
        "node_rate_per_sec",
        "node_secs",
        "phase",
        "phases",
        "spec",
        "store_logical_bytes",
        "store_physical_bytes",
        "stored_bytes_per_element",
        "total_secs",
        "verified",
        "write_caps",
    ];

    fn reserve(tag: &str) -> TemporaryCleanupAuthority {
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).expect("reserve"))
    }

    fn cleanup(authority: TemporaryCleanupAuthority) {
        let path = authority.path().unwrap();
        grax_storage::destroy_database(&path).unwrap();
        authority.checked_cleanup().unwrap();
    }

    fn parse(values: &[&str]) -> Result<Args, String> {
        parse_args(values.iter().map(|value| value.to_string()))
    }

    /// The Slice 7c tiny shape.
    fn tiny(db: &Path, extra: &[&str]) -> Args {
        let db = db.to_str().unwrap();
        let mut values = vec![
            "--db",
            db,
            "--nodes",
            "4",
            "--epn",
            "1",
            "--batch",
            "2",
            "--edge-batch",
            "4",
            "--max-mutations",
            "1024",
            "--max-write-mib",
            "32",
            "--ceiling-mib",
            "128",
            "--cache-mib",
            "32",
        ];
        values.extend_from_slice(extra);
        parse(&values).unwrap()
    }

    /// The key that is not neutral, checked without spelling it.
    fn alias_of(object: &serde_json::Map<String, serde_json::Value>, neutral: &[&str]) -> String {
        let extra: Vec<&String> = object
            .keys()
            .filter(|key| !neutral.contains(&key.as_str()))
            .collect();
        assert_eq!(extra.len(), 1, "exactly one compatibility alias: {extra:?}");
        extra[0].clone()
    }

    /// Every `(key, name, age, country)` and every `(src key, dst key, weight)` in a closed database.
    fn stored_graph(path: &Path) -> Graph {
        let db = graxbench::open_db(
            path.to_str().unwrap(),
            Budget {
                // open_db uses the 256 MiB default lane: 256 + 32 + 1 needs more than 128 MiB.
                ceiling_mib: 384,
                cache_mib: 32,
            },
        );
        let session = db.session();
        let value = |cell: &ResultCell| match cell {
            ResultCell::Value(value) => value.clone(),
            other => panic!("expected a value, got {other:?}"),
        };
        let int = |cell: &ResultCell| match value(cell) {
            Value::Int(value) => value,
            other => panic!("expected an integer, got {other:?}"),
        };
        let text = |cell: &ResultCell| match value(cell) {
            Value::Str(value) => value,
            other => panic!("expected a string, got {other:?}"),
        };
        let mut nodes: Vec<_> = session
            .run(
                "MATCH (n:Person) RETURN n.key, n.name, n.age, n.country",
                Default::default(),
            )
            .unwrap()
            .rows
            .iter()
            .map(|row| (int(&row[0]), text(&row[1]), int(&row[2]), text(&row[3])))
            .collect();
        nodes.sort();
        let mut edges: Vec<_> = session
            .run(
                "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.key, b.key, r.weight",
                Default::default(),
            )
            .unwrap()
            .rows
            .iter()
            .map(|row| (int(&row[0]), int(&row[1]), int(&row[2])))
            .collect();
        edges.sort();
        (nodes, edges)
    }

    fn expected_graph(spec: &Spec) -> Graph {
        let nodes = (0..spec.nodes)
            .map(|k| {
                (
                    k as i64,
                    graxbench::node_name(k),
                    graxbench::node_age(spec.seed, k),
                    graxbench::node_country(spec.seed, k).to_owned(),
                )
            })
            .collect();
        let mut edges: Vec<_> = (0..spec.nodes)
            .flat_map(|k| (0..spec.edges_per_node).map(move |j| (k, j)))
            .map(|(k, j)| {
                (
                    k as i64,
                    graxbench::edge_dst(spec, k, j) as i64,
                    graxbench::edge_weight(spec.seed, k, j),
                )
            })
            .collect();
        edges.sort();
        (nodes, edges)
    }

    #[test]
    fn tiny_batch_load_reports_the_pinned_shape_and_verified_counts() {
        let authority = reserve("grax-load-unit-batch");
        let path = authority.path().unwrap();
        let report = run(&tiny(&path, &[]));
        let object = report.as_object().unwrap();

        assert_eq!(object.len(), 23);
        for key in NEUTRAL_KEYS {
            assert!(object.contains_key(key), "missing {key}");
        }
        let alias = alias_of(object, &NEUTRAL_KEYS);
        assert_eq!(report[&alias], report["store_logical_bytes"]);
        assert!(report["store_logical_bytes"].as_u64().unwrap() > 0);
        assert!(report["store_physical_bytes"].as_u64().unwrap() > 0);

        let memory = report["memory"].as_object().unwrap();
        assert_eq!(memory.len(), 3);
        assert_eq!(report["memory"]["ceiling_mib"], 128);
        assert_eq!(report["memory"]["store_cache_mib"], 32);
        let memory_alias = alias_of(memory, &["ceiling_mib", "store_cache_mib"]);
        assert_eq!(report["memory"][&memory_alias], 32);

        assert_eq!(report["engine"], "grax");
        assert_eq!(report["phase"], "load");
        assert_eq!(report["node_mode"], "batch");
        assert_eq!(report["phases"], "all");
        assert_eq!(report["edge_mode"], "ingest-batch");
        assert_eq!(report["edge_order"], "as_written");
        assert_eq!(
            report["write_caps"],
            serde_json::json!({"max_mutations": 1024, "max_write_mib": 32})
        );
        assert_eq!(report["spec"]["nodes"], 4);
        assert_eq!(report["spec"]["edges"], 4);
        assert_eq!(report["spec"]["seed"], format!("{:#x}", Spec::FULL.seed));
        assert_eq!(
            report["verified"],
            serde_json::json!({"nodes": 4, "edges": 4})
        );
        assert_eq!(report["id_recovery_secs"], 0.0);

        let spec = Spec::new(4, 1);
        assert_eq!(stored_graph(&path), expected_graph(&spec));
        cleanup(authority);
    }

    /// The statement node path and the batch path store the same graph.
    #[test]
    fn statement_and_batch_node_paths_store_the_same_graph() {
        let spec = Spec::new(12, 3);
        let mut graphs = BTreeMap::new();
        for mode in ["stmt", "batch"] {
            let authority = reserve("grax-load-unit-parity");
            let path = authority.path().unwrap();
            let mut args = tiny(&path, &["--node-mode", mode, "--edge-batch", "6"]);
            args.nodes = spec.nodes;
            args.epn = spec.edges_per_node;
            let report = run(&args);
            assert_eq!(report["node_mode"], mode);
            assert_eq!(
                report["verified"],
                serde_json::json!({"nodes": 12, "edges": 36})
            );
            if mode == "stmt" {
                assert!(report["id_recovery_secs"].as_f64().unwrap() > 0.0);
            }
            graphs.insert(mode, stored_graph(&path));
            cleanup(authority);
        }
        assert_eq!(graphs["stmt"], graphs["batch"]);
        assert_eq!(graphs["batch"], expected_graph(&spec));
    }

    /// `--phases nodes` keeps the pinned key set and loads no edges (the run-all L1 leg).
    #[test]
    fn node_only_phase_keeps_the_report_shape_and_loads_no_edges() {
        let authority = reserve("grax-load-unit-nodes");
        let path = authority.path().unwrap();
        let report = run(&tiny(&path, &["--node-mode", "stmt", "--phases", "nodes"]));
        let object = report.as_object().unwrap();
        assert_eq!(object.len(), 23);
        for key in NEUTRAL_KEYS {
            assert!(object.contains_key(key), "missing {key}");
        }
        assert_eq!(report["phases"], "nodes");
        assert_eq!(
            report["verified"],
            serde_json::json!({"nodes": 4, "edges": 0})
        );
        assert_eq!(report["index_secs"], 0.0);
        assert_eq!(report["edge_secs"], 0.0);
        assert!(report["edge_rate_per_sec"].is_null());
        assert!(report["node_rate_per_sec"].as_f64().unwrap() > 0.0);
        let (nodes, edges) = stored_graph(&path);
        assert_eq!(nodes, expected_graph(&Spec::new(4, 1)).0);
        assert!(edges.is_empty());
        cleanup(authority);
    }

    #[test]
    fn sorted_edge_order_is_reported_and_stores_the_same_graph() {
        let authority = reserve("grax-load-unit-sorted");
        let path = authority.path().unwrap();
        let mut args = tiny(&path, &["--edge-order", "sorted-by-dst"]);
        args.nodes = 10;
        args.epn = 2;
        let report = run(&args);
        assert_eq!(report["edge_order"], "sorted_by_dst");
        assert_eq!(stored_graph(&path), expected_graph(&Spec::new(10, 2)));
        cleanup(authority);
    }

    /// Every caller's argument shape parses; `--out` is optional.
    #[test]
    fn caller_argument_shapes_parse() {
        // A full load with no --out.
        let no_out = parse(&[
            "--db",
            "/data/grax.db",
            "--nodes",
            "10000000",
            "--epn",
            "4",
            "--node-mode",
            "batch",
            "--batch",
            "10000",
            "--edge-batch",
            "1000000",
            "--ceiling-mib",
            "11264",
            "--cache-mib",
            "4096",
        ])
        .unwrap();
        assert_eq!(no_out.out, None);
        assert_eq!(no_out.edge_batch, 1_000_000);
        assert_eq!(no_out.node_mode, NodeMode::Batch);
        assert_eq!(no_out.edge_order, EdgeOrder::AsWritten);
        let defaults = grax_storage::WriteLimits::default();
        assert_eq!(no_out.max_mutations, defaults.max_write_mutations);
        assert_eq!(no_out.max_write_mib, defaults.max_write_bytes >> 20);

        // run-all.sh grax_load prefix, then L1, L2 and L6.
        let prefix = [
            "--db",
            "/d/grax.db",
            "--nodes",
            "10000000",
            "--epn",
            "4",
            "--ceiling-mib",
            "11264",
            "--cache-mib",
            "4096",
        ];
        let with = |extra: &[&str]| {
            let mut values = prefix.to_vec();
            values.extend_from_slice(extra);
            parse(&values).unwrap()
        };
        let l1 = with(&[
            "--node-mode",
            "stmt",
            "--batch",
            "10000",
            "--phases",
            "nodes",
            "--out",
            "/r/l1.json",
        ]);
        assert_eq!(l1.node_mode, NodeMode::Stmt);
        assert_eq!(l1.phases, Phases::Nodes);
        assert_eq!(l1.out, Some(PathBuf::from("/r/l1.json")));
        let l2 = with(&[
            "--node-mode",
            "batch",
            "--batch",
            "10000",
            "--edge-batch",
            "10000",
            "--out",
            "/r/l2.json",
        ]);
        assert_eq!((l2.batch, l2.edge_batch), (10_000, 10_000));
        assert_eq!(l2.phases, Phases::All);
        let l6 = with(&[
            "--node-mode",
            "batch",
            "--batch",
            "500000",
            "--edge-batch",
            "4000000",
            "--max-mutations",
            "24000000",
            "--max-write-mib",
            "3072",
            "--out",
            "/r/l6.json",
        ]);
        assert_eq!((l6.max_mutations, l6.max_write_mib), (24_000_000, 3072));
        assert_eq!((l6.ceiling_mib, l6.cache_mib), (11264, 4096));
    }

    #[test]
    fn malformed_arguments_are_rejected() {
        let cases: [(&[&str], &str); 8] = [
            (&["--nodes", "4"], "--db is required"),
            (
                &["--db", "/d", "--bogus", "1"],
                "unknown argument \"--bogus\"",
            ),
            (&["--db", "/d", "--nodes"], "--nodes requires a value"),
            (&["--db", "/d", "--nodes", "0"], "--nodes must be positive"),
            (&["--db", "/d", "--epn", "x"], "--epn \"x\""),
            (
                &["--db", "/d", "--node-mode", "row"],
                "expected stmt or batch",
            ),
            (
                &["--db", "/d", "--phases", "edges"],
                "expected all or nodes",
            ),
            (
                &["--db", "/d", "--edge-order", "random"],
                "expected as-written or sorted-by-dst",
            ),
        ];
        for (values, needle) in cases {
            let error = parse(values).expect_err("must fail");
            assert!(error.contains(needle), "{values:?}: {error}");
        }
    }

    #[test]
    fn stale_output_removal_tolerates_absence() {
        let path = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("grax-load-unit-stale-{}.json", std::process::id()));
        std::fs::write(&path, b"{}").unwrap();
        remove_stale_output(&path).unwrap();
        assert!(!path.exists());
        remove_stale_output(&path).unwrap();
    }
}
