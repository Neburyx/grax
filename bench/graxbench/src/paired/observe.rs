//! A fresh open of an existing store: its settings, what opening cost when measuring, and the
//! read-only warm-up.

use std::{
    io,
    path::Path,
    time::{Duration, SystemTime},
};

use grax_core::NodeId;
use grax_storage::Database;

use super::{
    gate::Mode,
    memory_series::Read as Reader,
    prepared::Proof,
    read_phase::{self, Planned},
    reads::Read,
    record::{Agreed, Figure, Figures, WarmUp},
    second::mix::mix,
    settings::{Requested, Setting, SettingRecord},
    Outcome,
};
use crate::arm;

pub(super) const WARM_UP_SEED: u64 = 0x5741_524D_5550_0003;
const WARM_UP_READS: u64 = 10_000;

/// The node each warm-up read starts from, the same in both builds. Node ids are dense.
pub(super) fn warm_up_nodes(nodes: u64) -> impl Iterator<Item = u64> {
    (0..WARM_UP_READS).map(move |read| mix(WARM_UP_SEED.wrapping_add(read)) % nodes)
}

/// Where a run's readings come from, and how it waits between them. An open reads neither clock nor
/// file in checking mode; a wait for a quiet engine uses the clock and the pause in both.
pub struct Sources<'a> {
    /// Time since any fixed point.
    pub clock: &'a mut dyn FnMut() -> Duration,
    /// The wall clock, read on either side of a measured close.
    pub wall: &'a mut dyn FnMut() -> SystemTime,
    pub read: &'a Reader<'a>,
    pub pause: &'a mut dyn FnMut(Duration),
}

#[derive(Debug, PartialEq, Eq)]
struct Opening {
    open: Duration,
    /// Read before the clock starts.
    cgroup_file_before: Result<u64, String>,
    /// What stayed resident after the open, each a figure or why it is missing.
    resident: [(&'static str, Result<u64, String>); 3],
}

/// A store just opened, before anything has been written to it. The warm-up is offered on this value
/// only. Nothing here hands the database over for writing: whatever does so must take this value, so
/// that no warm-up can follow a commit.
pub struct Opened {
    database: Database,
    settings: Vec<Setting>,
    /// What was agreed, when measuring.
    agreed: Option<Agreed>,
    opening: Option<Opening>,
    warmed: bool,
}

pub fn open_observed(
    path: &Path,
    requested: &Requested,
    mode: &Mode,
    sources: Sources<'_>,
) -> Outcome<Opened> {
    let (database, opening) = match mode {
        Mode::Check => (arm::open(path, requested)?, None),
        Mode::Measure(_) => {
            let cgroup_file_before = cgroup_file(sources.read);
            let before = (sources.clock)();
            let database = arm::open(path, requested)?;
            let open = (sources.clock)()
                .checked_sub(before)
                .ok_or("the clock went backwards")?;
            let resident = resident(sources.read);
            (
                database,
                Some(Opening {
                    open,
                    cgroup_file_before,
                    resident,
                }),
            )
        }
    };
    Ok(Opened {
        settings: arm::effective(&database, path, requested)?,
        database,
        agreed: match mode {
            Mode::Check => None,
            Mode::Measure(authorised) => Some(Agreed {
                repetitions: authorised.repetitions,
                expected_minutes: authorised.expected_minutes,
                disk_bytes: authorised.disk_bytes,
                stop_conditions: authorised.stop_conditions.clone(),
            }),
        },
        opening,
        warmed: false,
    })
}

impl Opened {
    /// The sequence number of the last commit, which reads no row. No handle is lent out: a store
    /// still fresh is written only by taking this value.
    pub(super) fn commit_seq(&self) -> Outcome<u64> {
        Ok(self.database.commit_seq()?)
    }

    /// Refuses a copy that does not hold what its proof says, or in which an index job is due:
    /// its reads would run beside the job.
    pub(super) fn require_base(&self, proof: &Proof) -> Outcome<()> {
        proof.compare_counts(&self.database)?;
        if !self.database.due_index_jobs()?.is_empty() {
            return Err("an index job is due".into());
        }
        Ok(())
    }

    /// The warm-up reads of one cell.
    pub(super) fn warm_cell(&mut self, read: Read, planned: &Planned) -> Outcome<()> {
        read_phase::warm(&self.database, read, planned)
    }

    /// Ends the fresh-open state: whoever writes holds the database, and no warm-up is offered on
    /// it.
    pub(super) fn hand_over(self) -> Database {
        self.database
    }

    /// Reads the out-adjacency of a fixed sample of nodes and returns how many edges it saw.
    pub fn warm_up(&mut self) -> Outcome<u64> {
        let nodes = self.database.node_count()?;
        if nodes == 0 {
            return Err("a store with no node cannot be warmed".into());
        }
        let mut seen = 0;
        for node in warm_up_nodes(nodes) {
            seen += self.database.out_neighbors(NodeId(node))?.len() as u64;
        }
        self.warmed = true;
        Ok(seen)
    }

    pub(super) fn settings(&self) -> Vec<SettingRecord> {
        self.settings.iter().map(SettingRecord::from).collect()
    }

    pub(super) fn agreed(&self) -> Option<Agreed> {
        self.agreed.clone()
    }

    pub(super) fn warmed(&self) -> Option<WarmUp> {
        self.warmed.then(|| WarmUp {
            seed: WARM_UP_SEED,
            count: WARM_UP_READS,
            distribution: "uniform-nodes".into(),
        })
    }

    /// What opening cost; nothing when checking.
    pub(super) fn figures(&self) -> Figures {
        let Some(opening) = &self.opening else {
            return Figures::new();
        };
        let open = u64::try_from(opening.open.as_nanos())
            .map_err(|_| "longer than 64 bits of nanoseconds".to_owned());
        let before = (
            "cgroup_file_bytes_before_open",
            opening.cgroup_file_before.clone(),
        );
        [("open_nanos", open), before]
            .into_iter()
            .chain(opening.resident.iter().cloned())
            .map(|(name, read)| (name.to_owned(), Figure::from(read)))
            .collect()
    }
}

/// The value of the line `name`, in bytes: `/proc` status files state kibibytes.
pub(super) fn field(text: &str, name: &str) -> Option<u64> {
    let mut words = text
        .lines()
        .map(str::split_whitespace)
        .find_map(|mut words| (words.next() == Some(name)).then_some(words))?;
    let value: u64 = words.next()?.parse().ok()?;
    match words.next() {
        Some("kB") => value.checked_mul(1024),
        None => Some(value),
        Some(_) => None,
    }
}

pub(super) fn figure(
    read: &dyn Fn(&str) -> io::Result<String>,
    path: &str,
    name: &str,
) -> Result<u64, String> {
    let text = read(path).map_err(|error| format!("{path}: {error}"))?;
    field(&text, name).ok_or_else(|| format!("{path} has no {name}"))
}

/// The page cache charged to this process's cgroup. It tells what an open left cached only when the
/// cgroup is fresh and the database's pages were dropped before: a page already cached stays charged
/// to whoever first read it.
fn cgroup_file(read: &dyn Fn(&str) -> io::Result<String>) -> Result<u64, String> {
    figure(read, &format!("{}/memory.stat", cgroup(read)?), "file")
}

/// Where this process's cgroup states its figures.
pub(super) fn cgroup(read: &dyn Fn(&str) -> io::Result<String>) -> Result<String, String> {
    let text = read("/proc/self/cgroup").map_err(|error| format!("/proc/self/cgroup: {error}"))?;
    let group = text
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .ok_or("no cgroup 2")?
        .trim_end_matches('/');
    Ok(format!("/sys/fs/cgroup{group}"))
}

fn resident(read: &dyn Fn(&str) -> io::Result<String>) -> [(&'static str, Result<u64, String>); 3] {
    let status = |name| figure(read, "/proc/self/status", name);
    [
        ("resident_bytes", status("VmRSS:")),
        ("resident_file_bytes", status("RssFile:")),
        ("cgroup_file_bytes", cgroup_file(read)),
    ]
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            authorise, dump, record::Filter, settings::tests::written_out, tests::Scratch, Cell,
            Names, Run,
        },
        *,
    };

    /// A store of `nodes` nodes, each with one edge leaving it.
    fn store(path: &Path, nodes: u64) -> Names {
        let database = arm::create(path, &Requested::defaults(32 << 20)).unwrap();
        let write = database.begin_write().unwrap();
        let names = Names {
            label: write.intern_label("Person").unwrap(),
            edge_type: write.intern_reltype("KNOWS").unwrap(),
            body: write.intern_propkey("body").unwrap(),
            weight: write.intern_propkey("weight").unwrap(),
        };
        for id in 0..nodes {
            write
                .create_node(vec![names.label], names.node(id, 1))
                .unwrap();
            write
                .create_edge(NodeId(id), NodeId(id / 2), names.edge_type, names.edge(id))
                .unwrap();
        }
        write.commit().unwrap();
        names
    }

    fn measuring() -> Mode {
        let run = Run {
            scope: "test".into(),
            cell: Cell {
                name: "c".into(),
                warm: false,
                disk_waits: true,
                settings: Requested::defaults(32 << 20),
                input: crate::paired::drive::tests::input().into(),
                phases: Vec::new(),
                chain: None,
            },
            repetition: 0,
            runs: 1,
            session: "s".into(),
            binary_sha256: "0".repeat(64),
            supplied: Default::default(),
        };
        let go = serde_json::json!({
            "scope": "test", "repetitions": 1,
            "cells": [{"name": "c", "warm": false, "disk_waits": true, "settings": {
                "store_cache_bytes": 33554432, "total_ceiling_bytes": 1073741824,
                "write_buffer_percent": 25, "log_flush_trigger_bytes": 536870912
            }, "input": crate::paired::drive::tests::input(), "phases": []}],
            "binary_sha256": {"arm": "0".repeat(64)},
            "expected_minutes": 1, "disk_bytes": 1, "stop_conditions": ["any"]
        });
        let filter = Filter {
            installed: false,
            launcher_sha256: None,
        };
        Mode::Measure(authorise(&go.to_string(), &run, "arm", &filter, "m", None).unwrap())
    }

    fn settings(opened: &Opened) -> String {
        let lines = opened.settings.iter();
        lines.map(|setting| format!("{setting}\n")).collect()
    }

    #[test]
    fn checking_holds_the_settings_and_takes_no_figure() {
        let scratch = Scratch::new("check");
        let path = scratch.0.join("store");
        store(&path, 4);
        let sources = Sources {
            clock: &mut || panic!("checking read the clock"),
            wall: &mut || panic!("an open reads no wall clock"),
            pause: &mut |_| panic!("an open waits for nothing"),
            read: &|path| panic!("checking read {path}"),
        };
        let requested = Requested::defaults(32 << 20);
        let mut opened = open_observed(&path, &requested, &Mode::Check, sources).unwrap();
        assert_eq!(settings(&opened), written_out());
        assert_eq!(opened.settings().len(), written_out().lines().count());
        assert_eq!((opened.warmed(), opened.agreed()), (None, None));
        assert!(opened.figures().is_empty());
        opened.warm_up().unwrap();
        let warm_up = opened.warmed().unwrap();
        assert_eq!(
            (warm_up.seed, warm_up.count, &*warm_up.distribution),
            (6_287_397_046_883_188_739, 10_000, "uniform-nodes")
        );
    }

    #[test]
    fn measuring_takes_the_figures_from_its_sources() {
        let scratch = Scratch::new("measure");
        let path = scratch.0.join("store");
        store(&path, 4);
        let mut ticks = [7, 12].into_iter().map(Duration::from_nanos);
        let sources = Sources {
            clock: &mut || ticks.next().unwrap(),
            wall: &mut SystemTime::now,
            pause: &mut |_| panic!("an open waits for nothing"),
            read: &|path| match path {
                "/proc/self/status" => Ok("Name:\tx\nVmRSS:\t  3 kB\nRssFile:\t2 kB\n".into()),
                "/proc/self/cgroup" => Ok("0::/a/b\n".into()),
                "/sys/fs/cgroup/a/b/memory.stat" => Ok("anon 5\nfile 4096\n".into()),
                other => panic!("read {other}"),
            },
        };
        let requested = Requested::defaults(32 << 20);
        let opened = open_observed(&path, &requested, &measuring(), sources).unwrap();
        let figures: Vec<_> = opened.figures().into_iter().collect();
        let written = [
            ("cgroup_file_bytes", 4096),
            ("cgroup_file_bytes_before_open", 4096),
            ("open_nanos", 5),
            ("resident_bytes", 3072),
            ("resident_file_bytes", 2048),
        ]
        .map(|(name, value)| (name.to_owned(), Figure::Measured { value }));
        assert_eq!(figures, written);
        assert_eq!(
            opened.agreed().unwrap(),
            Agreed {
                repetitions: 1,
                expected_minutes: 1,
                disk_bytes: 1,
                stop_conditions: vec!["any".into()],
            }
        );
    }

    #[test]
    fn a_figure_that_cannot_be_read_says_why_and_is_never_zero() {
        let missing = resident(&|_| Err(io::ErrorKind::NotFound.into()));
        assert!(missing.iter().all(|(_, figure)| figure.is_err()));
        let partial = resident(&|path| match path {
            "/proc/self/status" => Ok("VmRSS: 1 MB\n".into()),
            "/proc/self/cgroup" => Ok("1:memory:/old\n".into()),
            other => panic!("read {other}"),
        });
        assert!(
            partial.iter().all(|(_, figure)| figure.is_err()),
            "{partial:?}"
        );
    }

    /// The first draws, from a separate computation of the written rule.
    #[test]
    fn the_warm_up_reads_its_fixed_sample_and_changes_nothing() {
        assert_eq!(
            warm_up_nodes(1000).take(5).collect::<Vec<_>>(),
            [803, 742, 988, 872, 352]
        );
        assert_eq!(warm_up_nodes(1000).count(), 10_000);

        let scratch = Scratch::new("warm");
        let path = scratch.0.join("store");
        let names = store(&path, 4);
        let sources = Sources {
            clock: &mut || Duration::ZERO,
            wall: &mut SystemTime::now,
            pause: &mut |_| panic!("an open waits for nothing"),
            read: &|_| Ok(String::new()),
        };
        let requested = Requested::defaults(32 << 20);
        let mut opened = open_observed(&path, &requested, &Mode::Check, sources).unwrap();
        let rows = |database: &Database| {
            let mut rows = String::new();
            dump(database, &names, 4, &mut rows).unwrap();
            rows
        };
        let before = rows(&opened.database);
        // Every node has one edge leaving it.
        assert_eq!(opened.warm_up().unwrap(), 10_000);
        assert_eq!(rows(&opened.database), before);
    }
}
