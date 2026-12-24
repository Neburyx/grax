//! The memory a run used, read before the store is reopened: the process's and its cgroup's figures
//! from the host, the governor's and the engine's from the arm. The peaks and the cgroup's counts
//! are read after the close, the rest after the last phase.

use std::io;

use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    observe::{cgroup, field, figure},
    record::{Figure, Figures},
    Outcome,
};
use crate::arm;

/// What the process's status gives, each under the name the record holds it by.
const STATUS: [(&str, &str); 4] = [
    ("peak_resident_bytes", "VmHWM:"),
    ("end_resident_bytes", "VmRSS:"),
    ("end_resident_anonymous_bytes", "RssAnon:"),
    ("end_resident_file_bytes", "RssFile:"),
];
const EVENTS: [(&str, &str); 5] = [
    ("cgroup_events_low", "low"),
    ("cgroup_events_high", "high"),
    ("cgroup_events_max", "max"),
    ("cgroup_events_oom", "oom"),
    ("cgroup_events_oom_kill", "oom_kill"),
];
/// The engine's own figures and its accounting rows, which an engine that has none states as
/// inapplicable.
pub const ENGINE_FIGURES: [&str; 12] = [
    "engine_cache_bytes",
    "engine_cache_pinned_bytes",
    "engine_write_buffer_bytes",
    "engine_memtable_unflushed_bytes",
    "engine_table_reader_bytes",
    "accounting_shared_cache_bytes",
    "accounting_write_buffers_bytes",
    "accounting_foreground_write_batches_bytes",
    "accounting_pinned_cache_bytes",
    "accounting_governed_read_reservations_bytes",
    "accounting_compaction_work_bytes",
    "accounting_native_overhead_bytes",
];

/// What the cgroup had counted before the store was opened, so that the end's counts can be read
/// as this run's or not.
const START: [&str; 6] = [
    "start_cgroup_peak_bytes",
    "start_cgroup_events_low",
    "start_cgroup_events_high",
    "start_cgroup_events_max",
    "start_cgroup_events_oom",
    "start_cgroup_events_oom_kill",
];

/// The names of everything a measuring run must hold of its memory.
pub fn names() -> impl Iterator<Item = &'static str> {
    let host = STATUS.iter().chain(&EVENTS).map(|(name, _)| *name);
    host.chain([
        "cgroup_peak_bytes",
        "governor_cap_bytes",
        "governor_in_use_bytes",
    ])
    .chain(ENGINE_FIGURES)
    .chain(START)
}

/// The engine's memory pressure, which is a word and not a number.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Pressure {
    Read {
        state: String,
        /// The bounds that are raised.
        signals: Vec<String>,
        /// The figures that could not be read, so that their signals are not known.
        unverified: Vec<String>,
    },
    Inapplicable(String),
}

/// The host's part. It needs no store, so it can be tried before a run starts.
pub fn host(read: &dyn Fn(&str) -> io::Result<String>) -> Figures {
    let mut figures: Vec<(&str, Result<u64, String>)> = STATUS
        .iter()
        .map(|&(name, line)| (name, figure(read, "/proc/self/status", line)))
        .collect();
    let group = cgroup(read);
    let file = |file: &str| {
        let path = format!("{}/{file}", group.as_ref().map_err(String::clone)?);
        let text = read(&path).map_err(|error| format!("{path}: {error}"))?;
        Ok::<_, String>((path, text))
    };
    let peak = file("memory.peak").and_then(|(path, text)| {
        let value = text.trim().parse();
        value.map_err(|_| format!("{path} holds no number"))
    });
    figures.push(("cgroup_peak_bytes", peak));
    let events = file("memory.events");
    for (name, event) in EVENTS {
        let count = events.as_ref().map_err(String::clone);
        let count = count.and_then(|(path, text)| {
            field(text, event).ok_or_else(|| format!("{path} has no {event}"))
        });
        figures.push((name, count));
    }
    figures
        .into_iter()
        .map(|(name, read)| (name.to_owned(), Figure::from(read)))
        .collect()
}

/// The peaks and the cgroup's counts, read again once the store is closed, so that what the close
/// used and what it ran into are in them.
pub fn after_close(read: &dyn Fn(&str) -> io::Result<String>) -> Result<Figures, String> {
    let mut figures = host(read);
    figures.retain(|name, _| name == "peak_resident_bytes" || name.starts_with("cgroup_"));
    require_read(&figures)?;
    Ok(figures)
}

/// Refuses a figure that could not be read.
fn require_read(figures: &Figures) -> Result<(), String> {
    match figures
        .iter()
        .find(|(_, figure)| matches!(figure, Figure::Failed { .. }))
    {
        Some((name, figure)) => Err(format!("the figure {name} is required: {figure:?}")),
        None => Ok(()),
    }
}

/// Refuses, before a store is opened, a host that does not give one of its figures, and returns
/// the cgroup's as they stand then; the process's own are read again at the end.
pub fn start(read: &dyn Fn(&str) -> io::Result<String>) -> Result<Figures, String> {
    let figures = host(read);
    require_read(&figures)?;
    Ok(figures
        .into_iter()
        .filter(|(name, _)| name.starts_with("cgroup_"))
        .map(|(name, figure)| (format!("start_{name}"), figure))
        .collect())
}

/// Refuses, before anything is written, a store that does not give what is read of it later.
pub fn require_engine(database: &Database) -> Outcome<()> {
    let (figures, pressure) = arm::engine_memory(database)?;
    require_read(&figures)?;
    match pressure {
        Pressure::Read { unverified, .. } if !unverified.is_empty() => {
            Err(format!("memory pressure figures are unread: {unverified:?}").into())
        }
        _ => Ok(()),
    }
}

/// Everything, from a store that is still open.
pub fn read(
    database: &Database,
    source: &dyn Fn(&str) -> io::Result<String>,
) -> Outcome<(Figures, Pressure)> {
    let mut figures = host(source);
    let governor = database.governor();
    for (name, value) in [
        ("governor_cap_bytes", governor.cap()),
        ("governor_in_use_bytes", governor.in_use()),
    ] {
        let value = value as u64;
        figures.insert(name.into(), Figure::Measured { value });
    }
    let (engine, pressure) = arm::engine_memory(database)?;
    figures.extend(engine);
    Ok((figures, pressure))
}

#[cfg(test)]
pub(in crate::paired) mod tests {
    use super::{
        super::{disk, settings::Requested, tests::Scratch},
        *,
    };
    use grax_core::{NodeId, PropMap};

    /// Counters that grow by the same at each reading, so that a run's two differ by one step.
    fn grown(file: &str) -> io::Result<String> {
        thread_local!(static READINGS: std::cell::Cell<[u64; 2]> = const { std::cell::Cell::new([0; 2]) });
        let at = usize::from(file == "/proc/diskstats");
        let mut readings = READINGS.get();
        readings[at] += 1;
        READINGS.set(readings);
        let n = readings[at];
        Ok(if at == 0 {
            let step = n << 30;
            format!(
                "rchar: 1\nwchar: {}\nread_bytes: {step}\nwrite_bytes: {}\ncancelled_write_bytes: {}\n",
                4 * step,
                2 * step,
                3 * step
            )
        } else {
            // The device of the directory the tests' stores are made in.
            let (major, minor) = disk::device(&std::env::temp_dir())?;
            format!(
                "0 0 other 1 1 1 1 1 1 1\n {major} {minor} d 1 0 {} 0 1 0 {} 0\n",
                2048 * n,
                4096 * n
            )
        })
    }

    pub(in crate::paired) fn host_answers(path: &str) -> io::Result<String> {
        Ok(match path {
            "/proc/self/io" | "/proc/diskstats" => return grown(path),
            "/proc/self/status" => {
                "VmHWM:\t 9 kB\nVmRSS:\t 3 kB\nRssAnon:\t 1 kB\nRssFile:\t 2 kB\n"
            }
            "/proc/self/cgroup" => "0::/a\n",
            "/sys/fs/cgroup/a/memory.stat" => "file 4096\n",
            "/sys/fs/cgroup/a/memory.peak" => "8192\n",
            "/sys/fs/cgroup/a/memory.events" => "low 1\nhigh 2\nmax 3\noom 4\noom_kill 5\n",
            "/proc/sys/kernel/osrelease" => "6.0\n",
            other => return Err(io::Error::other(other.to_owned())),
        }
        .into())
    }

    #[test]
    fn the_host_s_figures_are_the_written_out_ones() {
        let figures: Vec<_> = host(&host_answers).into_iter().collect();
        let written = [
            ("cgroup_events_high", 2),
            ("cgroup_events_low", 1),
            ("cgroup_events_max", 3),
            ("cgroup_events_oom", 4),
            ("cgroup_events_oom_kill", 5),
            ("cgroup_peak_bytes", 8192),
            ("end_resident_anonymous_bytes", 1024),
            ("end_resident_bytes", 3072),
            ("end_resident_file_bytes", 2048),
            ("peak_resident_bytes", 9216),
        ]
        .map(|(name, value)| (name.to_owned(), Figure::Measured { value }));
        assert_eq!(figures, written);
    }

    #[test]
    fn a_source_that_cannot_be_read_fails_its_figures_only() {
        let failed = |missing: &str| {
            let figures = host(&|path| match path.ends_with(missing) {
                true => Err(io::ErrorKind::NotFound.into()),
                false => host_answers(path),
            });
            let failed = figures.values();
            failed
                .filter(|figure| matches!(figure, Figure::Failed { .. }))
                .count()
        };
        assert_eq!(failed("status"), 4);
        assert_eq!(failed("self/cgroup"), 6);
        assert_eq!(failed("memory.peak"), 1);
        assert_eq!(failed("memory.events"), 5);
        let unreadable = host(&|path| match path {
            "/sys/fs/cgroup/a/memory.peak" => Ok("max\n".into()),
            "/sys/fs/cgroup/a/memory.events" => Ok("low 1\n".into()),
            other => host_answers(other),
        });
        let measured = unreadable.values();
        let failed = measured.filter(|figure| matches!(figure, Figure::Failed { .. }));
        assert_eq!(failed.count(), 5);
    }

    #[test]
    fn a_store_gives_every_name_from_this_arm() {
        let scratch = Scratch::new("memory");
        let path = scratch.0.join("store");
        let mut database = arm::create(&path, &Requested::defaults(32 << 20)).unwrap();
        // Rows written out and read back leave blocks in the cache that nothing holds there.
        let write = database.begin_write().unwrap();
        for _ in 0..200 {
            write.create_node(Vec::new(), PropMap::new()).unwrap();
        }
        write.commit().unwrap();
        arm::maintain(&mut database).unwrap();
        assert!(database.node(NodeId(7)).unwrap().is_some());
        let (figures, pressure) = read(&database, &host_answers).unwrap();
        let mut wanted: Vec<_> = names().filter(|name| !name.starts_with("start_")).collect();
        wanted.sort_unstable();
        assert_eq!(figures.keys().collect::<Vec<_>>(), wanted);
        let measured = |name: &str| match figures[name] {
            Figure::Measured { value } | Figure::Partial { value, .. } => Some(value),
            _ => None,
        };
        assert_eq!(measured("governor_cap_bytes"), Some(1 << 30));
        assert!(measured("governor_in_use_bytes") >= Some(32 << 20));
        assert!(figures
            .values()
            .all(|figure| !matches!(figure, Figure::Failed { .. })));
        if arm::ARM == "redb" {
            for name in ENGINE_FIGURES {
                assert!(
                    matches!(figures[name], Figure::Inapplicable { .. }),
                    "{name}"
                );
            }
            assert!(matches!(pressure, Pressure::Inapplicable(_)));
        } else {
            assert!(measured("engine_cache_bytes").is_some());
            // Two rows say that they cover only part of their class, and what is missing.
            for name in [
                "accounting_pinned_cache_bytes",
                "accounting_native_overhead_bytes",
            ] {
                assert!(
                    matches!(&figures[name], Figure::Partial { reason, .. } if !reason.is_empty()),
                    "{name}: {:?}",
                    figures[name]
                );
            }
            // Apart, so that the two are not taken for one another.
            assert!(measured("engine_cache_pinned_bytes") < measured("engine_cache_bytes"));
            // Each accounting row is read from the same observation as the figure it repeats.
            for (row, figure) in [
                ("accounting_shared_cache_bytes", "engine_cache_bytes"),
                (
                    "accounting_write_buffers_bytes",
                    "engine_write_buffer_bytes",
                ),
                ("accounting_pinned_cache_bytes", "engine_cache_pinned_bytes"),
            ] {
                assert_eq!(measured(row), measured(figure), "{row}");
            }
            assert!(matches!(
                pressure,
                Pressure::Read { unverified, .. } if unverified.is_empty()
            ));
        }
    }
}
