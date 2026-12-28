//! One exercise of the storage API, the same source in both builds of the paired comparison: create,
//! both write paths, `maintain`, close, reopen, and a dump of every logical row.

use std::{error::Error, fmt::Write as _, fs, path::Path};

use grax_core::{EdgeId, NodeId, PropMap, Value};
use grax_storage::Database;

use crate::arm;

mod chain;
mod chain_input;
mod compaction;
mod denominators;
mod disk;
mod drive;
mod engine_log;
mod engine_records;
mod fixture;
mod fixture_run;
mod fixture_store;
mod gate;
mod identity;
mod latency;
mod lookup;
pub mod memory;
mod memory_series;
mod observe;
mod parity;
mod prepared;
// The shared replay source, the same the storage tests replay, used here for the remapped prefix.
#[path = "../../../frozen-replay/mapping.rs"]
#[allow(dead_code, reason = "the driver uses a part of the shared replay")]
mod mapping;
mod prefix;
#[path = "../../../frozen-replay/projection.rs"]
#[allow(dead_code, reason = "the driver uses a part of the shared replay")]
mod projection;
pub mod quiesce;
mod read_phase;
mod reads;
pub mod record;
mod scenario;
mod second;
pub mod settings;
mod space;
#[cfg(all(test, feature = "edge-id-skip"))]
#[path = "../../../paired-arms/survivor_arm.rs"]
mod survivor_arm;

pub use chain::{chain_prepare, chain_restore, chain_run, Program};
pub use compaction::{compact, conclude, Process};
pub use denominators::denominators;
#[cfg(test)]
pub use drive::expect;
pub use drive::{drive, exchange, load, verify, Context, Expected};
pub use engine_log::reopened_clean;
pub use fixture_run::{expect_cell, prepare, restore};
#[cfg(test)]
use gate::Cell;
pub use gate::{authorise, covered, filter_state, Mode, Run};
pub use identity::{identify, pair, Host};
pub use observe::Sources;
pub use parity::{parity, Files};
pub use read_phase::PLANTED;
pub use record::publish;
#[cfg(test)]
pub use record::{Reached, Record};
use settings::Requested;

type Outcome<T> = Result<T, Box<dyn Error>>;

#[derive(Clone, Copy, Debug)]
pub struct Workload {
    pub store_cache: usize,
    /// Each group is one ordinary commit and one ingest commit.
    pub groups: u64,
    /// Nodes, and as many edges, created by each commit.
    pub per_group: u64,
    pub payload_bytes: usize,
}

struct Names {
    label: grax_core::LabelId,
    edge_type: grax_core::RelTypeId,
    body: grax_core::PropKeyId,
    weight: grax_core::PropKeyId,
}

impl Names {
    fn node(&self, id: u64, payload_bytes: usize) -> PropMap {
        // Differs by node and by position, so that the engine cannot compress it to nothing.
        let body = (0..payload_bytes as u64)
            .map(|at| char::from(b'a' + ((id.wrapping_mul(31) + at * at) % 26) as u8))
            .collect();
        PropMap::from([(self.body, Value::Str(body))])
    }

    fn edge(&self, id: u64) -> PropMap {
        PropMap::from([(self.weight, Value::Int(id as i64))])
    }
}

/// Runs the workload against a new store at `path` and returns the rows read after reopening it.
/// `observe` is called after the writes, after `maintain` and after the reopen.
pub fn exercise(path: &Path, workload: Workload, mut observe: impl FnMut(&str)) -> Outcome<String> {
    let mut rows = format!("store_cache {}\n", workload.store_cache);
    let settings = Requested::defaults(workload.store_cache);
    let mut database = arm::create(path, &settings)?;
    let names = {
        let write = database.begin_write()?;
        let names = Names {
            label: write.intern_label("Person")?,
            edge_type: write.intern_reltype("KNOWS")?,
            body: write.intern_propkey("body")?,
            weight: write.intern_propkey("weight")?,
        };
        writeln!(rows, "commit names {}", write.commit()?)?;
        names
    };

    let mut next = 0;
    for _ in 0..workload.groups {
        let write = database.begin_write()?;
        for id in next..next + workload.per_group {
            write.create_node(vec![names.label], names.node(id, workload.payload_bytes))?;
            write.create_edge(NodeId(id), NodeId(id / 2), names.edge_type, names.edge(id))?;
        }
        writeln!(rows, "commit ordinary {}", write.commit()?)?;
        next += workload.per_group;

        let write = database.begin_write()?;
        write.ingest(|batch| {
            for id in next..next + workload.per_group {
                batch.create_node(vec![names.label], names.node(id, workload.payload_bytes))?;
                batch.create_edge(NodeId(id), NodeId(id / 2), names.edge_type, names.edge(id))?;
            }
            Ok(())
        })?;
        writeln!(rows, "commit ingest {}", write.commit()?)?;
        next += workload.per_group;
    }
    observe("written");

    arm::maintain(&mut database)?;
    observe("maintained");

    drop(database);
    let database = arm::open(path, &settings)?;
    // Fails on a store that has other settings than those asked for.
    arm::effective(&database, path, &settings)?;
    observe("reopened");
    dump(&database, &names, next, &mut rows)?;
    Ok(rows)
}

/// Every node and edge below `created`, which is also how many of each there must be.
fn dump(database: &Database, names: &Names, created: u64, rows: &mut String) -> Outcome<()> {
    writeln!(
        rows,
        "counts nodes {} edges {}",
        database.node_count()?,
        database.edge_count()?
    )?;
    for id in 0..created {
        let node = database
            .node(NodeId(id))?
            .ok_or_else(|| format!("node {id} is missing"))?;
        writeln!(
            rows,
            "node {id} labels {:?} props {:?}",
            node.labels, node.props
        )?;
        let out: Vec<_> = database
            .out_neighbors(NodeId(id))?
            .into_iter()
            .map(|(edge, other, ty)| (edge.0, other.0, ty.0))
            .collect();
        writeln!(
            rows,
            "adjacency {id} out {out:?} in-degree {}",
            database.degree(NodeId(id), 1, names.edge_type)?
        )?;
    }
    for id in 0..created {
        let edge = database
            .edge(EdgeId(id))?
            .ok_or_else(|| format!("edge {id} is missing"))?;
        writeln!(
            rows,
            "edge {id} {}->{} type {} props {:?}",
            edge.src.0, edge.dst.0, edge.ty.0, edge.props
        )?;
    }
    Ok(())
}

/// How many threads this process has and how many of them a seccomp filter binds.
pub fn filtered_threads() -> Option<(usize, usize)> {
    let (mut threads, mut filtered) = (0, 0);
    for task in fs::read_dir("/proc/self/task").ok()? {
        // A thread may end between being listed and being read.
        let Ok(status) = fs::read_to_string(task.ok()?.path().join("status")) else {
            continue;
        };
        threads += 1;
        filtered += usize::from(
            status
                .lines()
                .any(|line| line.split_whitespace().eq(["Seccomp:", "2"])),
        );
    }
    Some((threads, filtered))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    const WORKLOAD: Workload = Workload {
        store_cache: 16 << 20,
        groups: 1,
        per_group: 2,
        payload_bytes: 3,
    };

    /// Written out by hand: it is the statement that both builds store the same rows.
    const EXPECTED: &str = r#"store_cache 16777216
commit names 1
commit ordinary 2
commit ingest 3
counts nodes 4 edges 4
node 0 labels [LabelId(0)] props {PropKeyId(0): Str("abe")}
adjacency 0 out [(0, 0, 0)] in-degree 2
node 1 labels [LabelId(0)] props {PropKeyId(0): Str("fgj")}
adjacency 1 out [(1, 0, 0)] in-degree 2
node 2 labels [LabelId(0)] props {PropKeyId(0): Str("klo")}
adjacency 2 out [(2, 1, 0)] in-degree 0
node 3 labels [LabelId(0)] props {PropKeyId(0): Str("pqt")}
adjacency 3 out [(3, 1, 0)] in-degree 0
edge 0 0->0 type 0 props {PropKeyId(1): Int(0)}
edge 1 1->0 type 0 props {PropKeyId(1): Int(1)}
edge 2 2->1 type 0 props {PropKeyId(1): Int(2)}
edge 3 3->1 type 0 props {PropKeyId(1): Int(3)}
"#;

    /// For a wait for a quiet engine: readings a millisecond apart, not a second.
    pub(super) fn pause(_: std::time::Duration) {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }

    pub(super) struct Scratch(pub(super) PathBuf);

    impl Scratch {
        pub(super) fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("paired-{name}-{}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Scratch(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn the_exercise_stores_the_written_out_rows_through_maintain_and_reopen() {
        let scratch = Scratch::new("rows");
        let mut points = Vec::new();
        let rows = exercise(&scratch.0.join("store"), WORKLOAD, |point| {
            points.push(point.to_owned());
        })
        .unwrap();
        assert_eq!(rows, EXPECTED);
        assert_eq!(points, ["written", "maintained", "reopened"]);
    }

    #[test]
    fn an_existing_store_is_refused() {
        let scratch = Scratch::new("existing");
        let store = scratch.0.join("store");
        exercise(&store, WORKLOAD, |_| {}).unwrap();
        assert!(exercise(&store, WORKLOAD, |_| {}).is_err());
    }
}
