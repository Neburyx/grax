//! Write the shared synthetic dataset as the two CSV files `neo4j-admin database import full`
//! reads (`bench/neo4j/neo4j-import.sh`, `--id-type=integer`).
//!
//! Every value comes from the `graxbench` spec functions, so the CSVs hold exactly the tuples
//! `grax-load` generates in process. `nodes.csv` has one `Person` row per key, in key order, with
//! the integer `key` as the import ID. `edges.csv` has one `KNOWS` row per edge, sources ascending and
//! each source's edges in `j` order, which is the order the loader's default `AsWritten` window
//! applies them in.
//!
//! Usage: `gen-csv <import-dir> <nodes> <edges-per-node>`. A JSON summary goes to stdout and
//! nothing goes to stderr on success, because `run-all.sh` captures both streams into one JSON file.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use graxbench::{edge_dst, edge_weight, node_age, node_country, node_name, Spec};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

const NODES_HEADER: &str = "key:ID,name,age:long,country,:LABEL";
const EDGES_HEADER: &str = ":START_ID,:END_ID,weight:long,:TYPE";

struct Args {
    dir: PathBuf,
    spec: Spec,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let args: Vec<String> = args.into_iter().collect();
    let [dir, nodes, epn] = args.as_slice() else {
        return Err(format!(
            "usage: gen-csv <import-dir> <nodes> <edges-per-node> (got {} arguments)",
            args.len()
        ));
    };
    let positive = |name: &str, value: &str| -> Result<u64, String> {
        match value.parse::<u64>() {
            Ok(0) => Err(format!("{name} must be positive")),
            Ok(parsed) => Ok(parsed),
            Err(e) => Err(format!("{name} {value:?}: {e}")),
        }
    };
    Ok(Args {
        dir: PathBuf::from(dir),
        spec: Spec::new(positive("nodes", nodes)?, positive("edges-per-node", epn)?),
    })
}

/// Write `nodes.csv` and `edges.csv` under `dir`, returning their paths.
fn write_csvs(dir: &Path, spec: &Spec) -> std::io::Result<(PathBuf, PathBuf)> {
    std::fs::create_dir_all(dir)?;
    let nodes_path = dir.join("nodes.csv");
    let edges_path = dir.join("edges.csv");

    let mut nodes = BufWriter::new(std::fs::File::create(&nodes_path)?);
    writeln!(nodes, "{NODES_HEADER}")?;
    for k in 0..spec.nodes {
        writeln!(
            nodes,
            "{k},{},{},{},Person",
            node_name(k),
            node_age(spec.seed, k),
            node_country(spec.seed, k)
        )?;
    }
    nodes.into_inner().map_err(|e| e.into_error())?.sync_all()?;

    let mut edges = BufWriter::new(std::fs::File::create(&edges_path)?);
    writeln!(edges, "{EDGES_HEADER}")?;
    for k in 0..spec.nodes {
        for j in 0..spec.edges_per_node {
            writeln!(
                edges,
                "{k},{},{},KNOWS",
                edge_dst(spec, k, j),
                edge_weight(spec.seed, k, j)
            )?;
        }
    }
    edges.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    Ok((nodes_path, edges_path))
}

fn main() {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("gen-csv: {e}");
            std::process::exit(2);
        }
    };
    let spec = args.spec;
    let started = Instant::now();
    let (nodes_path, edges_path) = match write_csvs(&args.dir, &spec) {
        Ok(paths) => paths,
        Err(e) => {
            eprintln!("gen-csv: cannot write {}: {e}", args.dir.display());
            std::process::exit(1);
        }
    };
    let secs = started.elapsed().as_secs_f64();
    let size = |path: &Path, bytes: std::io::Result<std::fs::Metadata>| match bytes {
        Ok(metadata) => metadata.len(),
        Err(e) => {
            eprintln!("gen-csv: cannot measure {}: {e}", path.display());
            std::process::exit(1);
        }
    };
    let nodes_bytes = size(&nodes_path, std::fs::metadata(&nodes_path));
    let edges_bytes = size(&edges_path, std::fs::metadata(&edges_path));
    let report = serde_json::json!({
        "nodes": spec.nodes,
        "edges": spec.edges(),
        "edges_per_node": spec.edges_per_node,
        "seed": format!("{:#x}", spec.seed),
        "nodes_csv": nodes_path.display().to_string(),
        "edges_csv": edges_path.display().to_string(),
        "nodes_csv_bytes": nodes_bytes,
        "edges_csv_bytes": edges_bytes,
        "secs": secs,
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).expect("serialize summary")
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn scratch(tag: &str) -> PathBuf {
        std::env::temp_dir().canonicalize().unwrap().join(format!(
            "grax-gen-csv-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn args(values: &[&str]) -> Result<Args, String> {
        parse_args(values.iter().map(|value| value.to_string()))
    }

    #[test]
    fn rows_match_the_spec_functions_in_loader_order() {
        let dir = scratch("rows");
        let spec = Spec::new(50, 3);
        let (nodes_path, edges_path) = write_csvs(&dir, &spec).unwrap();

        let nodes = std::fs::read_to_string(&nodes_path).unwrap();
        let mut lines = nodes.lines();
        assert_eq!(lines.next(), Some(NODES_HEADER));
        let rows: Vec<&str> = lines.collect();
        assert_eq!(rows.len() as u64, spec.nodes);
        for (k, row) in rows.iter().enumerate() {
            let k = k as u64;
            let expected = format!(
                "{k},{},{},{},Person",
                node_name(k),
                node_age(spec.seed, k),
                node_country(spec.seed, k)
            );
            assert_eq!(*row, expected);
        }

        let edges = std::fs::read_to_string(&edges_path).unwrap();
        let mut lines = edges.lines();
        assert_eq!(lines.next(), Some(EDGES_HEADER));
        let rows: Vec<&str> = lines.collect();
        assert_eq!(rows.len() as u64, spec.edges());
        let mut index = 0;
        for k in 0..spec.nodes {
            for j in 0..spec.edges_per_node {
                let expected = format!(
                    "{k},{},{},KNOWS",
                    edge_dst(&spec, k, j),
                    edge_weight(spec.seed, k, j)
                );
                assert_eq!(rows[index], expected, "edge ({k}, {j})");
                index += 1;
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The Python spec mirror re-derives both files byte for byte, so the Neo4j bulk import and
    /// the Python network clients hold the same dataset as the in-process loader.
    #[test]
    fn python_spec_mirror_reproduces_both_files_byte_for_byte() {
        let dir = scratch("python");
        let spec = Spec::new(64, 4);
        let (nodes_path, edges_path) = write_csvs(&dir, &spec).unwrap();
        let script = r#"
import sys
sys.path.insert(0, sys.argv[1])
import graxbench_spec as s
nodes, epn = int(sys.argv[2]), int(sys.argv[3])
out = ["key:ID,name,age:long,country,:LABEL"]
for k in range(nodes):
    out.append(f"{k},p{k},{s.node_age(k)},{s.node_country(k)},Person")
sys.stdout.write("\n".join(out) + "\n")
sys.stdout.write("\x00")
out = [":START_ID,:END_ID,weight:long,:TYPE"]
for k in range(nodes):
    for j in range(epn):
        out.append(f"{k},{s.edge_dst(k, j, nodes=nodes, epn=epn)},{s.edge_weight(k, j)},KNOWS")
sys.stdout.write("\n".join(out) + "\n")
"#;
        let py = concat!(env!("CARGO_MANIFEST_DIR"), "/../py");
        let output = Command::new("python3")
            .args(["-I", "-c", script, py, "64", "4"])
            .stdin(Stdio::null())
            .output()
            .expect("run python3");
        assert!(
            output.status.success(),
            "python3: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        let (python_nodes, python_edges) = text.split_once('\0').unwrap();
        assert_eq!(std::fs::read_to_string(nodes_path).unwrap(), python_nodes);
        assert_eq!(std::fs::read_to_string(edges_path).unwrap(), python_edges);
        assert_eq!(spec.edges(), 256);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// `run-all.sh` L7 passes `<import-dir> <nodes> <epn>` positionally.
    #[test]
    fn caller_shape_parses_and_bad_arguments_are_rejected() {
        let parsed = args(&["/data/neo4j/import", "10000000", "4"]).unwrap();
        assert_eq!(parsed.dir, PathBuf::from("/data/neo4j/import"));
        assert_eq!(parsed.spec.nodes, 10_000_000);
        assert_eq!(parsed.spec.edges_per_node, 4);
        assert_eq!(parsed.spec.seed, Spec::FULL.seed);

        for (values, needle) in [
            (&["/d", "10"][..], "usage"),
            (&["/d", "10", "4", "extra"][..], "usage"),
            (&["/d", "0", "4"][..], "nodes must be positive"),
            (&["/d", "10", "0"][..], "edges-per-node must be positive"),
            (&["/d", "ten", "4"][..], "nodes \"ten\""),
        ] {
            let error = args(values).err().expect("must fail");
            assert!(error.contains(needle), "{values:?}: {error}");
        }
    }
}
