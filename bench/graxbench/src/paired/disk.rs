//! The bytes a run took and wrote: the store's allocated blocks, the process's and the device's
//! counters, sampled before the store is opened and after it is closed, and what follows from them.

use std::{fs, io, os::unix::fs::MetadataExt, path::Path};

use super::{
    engine_log,
    observe::field,
    record::{Figure, Figures},
};
use crate::arm;

/// The counters that only grow, in the order they are sampled in.
const COUNTERS: [&str; 6] = [
    "process_read_bytes",
    "process_written_bytes",
    "process_cancelled_write_bytes",
    "device_read_bytes",
    "device_written_bytes",
    // What the process passed to its write calls, wherever it went. Runs are compared on this;
    // the written bytes above are pages dirtied, which depend on whether writes wait.
    "process_wchar_bytes",
];
/// What an engine with a log says it wrote to tables, and what is left of the bytes the process
/// passed to its write calls. Both count what was handed over, whether or not writes wait.
pub const ENGINE: [&str; 4] = [
    "engine_flushed_bytes",
    // Of the tables written at the open from what the write-ahead log held: bytes of the run
    // before this one.
    "engine_recovery_flushed_bytes",
    "engine_compacted_bytes",
    "log_and_everything_else_by_subtraction_bytes",
];
const OTHERS: [&str; 8] = [
    "store_allocated_start_bytes",
    "store_allocated_end_bytes",
    "store_grown_bytes",
    "store_shrunk_bytes",
    "applied_edges",
    "process_written_bytes_per_edge_thousandths",
    "store_grown_bytes_per_edge_thousandths",
    "process_written_bytes_per_grown_byte_thousandths",
];

pub fn names() -> impl Iterator<Item = &'static str> {
    COUNTERS.into_iter().chain(ENGINE).chain(OTHERS)
}

pub struct Sample {
    allocated: u64,
    counters: [u64; 6],
    log: Option<engine_log::Files>,
}

/// The blocks held by everything under a path, in bytes.
fn allocated(path: &Path) -> io::Result<u64> {
    let held = fs::symlink_metadata(path)?;
    let mut bytes = held.blocks() * 512;
    if held.is_dir() {
        for entry in fs::read_dir(path)? {
            bytes += allocated(&entry?.path())?;
        }
    }
    Ok(bytes)
}

/// The store's device as `/proc/diskstats` numbers it.
pub(super) fn device(path: &Path) -> io::Result<(u64, u64)> {
    let dev = fs::metadata(path)?.dev();
    let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
    let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
    Ok((major, minor))
}

fn counters(path: &Path, read: &dyn Fn(&str) -> io::Result<String>) -> Result<[u64; 6], String> {
    let source = |file: &str| read(file).map_err(|error| format!("{file}: {error}"));
    let process = source("/proc/self/io")?;
    let own = |key: &str, name: &str| {
        field(&process, key).ok_or_else(|| format!("{name}: /proc/self/io has no {key}"))
    };
    let devices = source("/proc/diskstats")?;
    let (major, minor) = device(path).map_err(|error| error.to_string())?;
    let line = devices
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .find(|words| {
            words.len() > 9 && words[0] == major.to_string() && words[1] == minor.to_string()
        })
        .ok_or_else(|| format!("no line of /proc/diskstats for device {major}:{minor}"))?;
    // Sectors of 512 bytes, whatever the device's own are.
    let sectors = |at: usize| {
        let sectors = line[at].parse::<u64>().ok();
        sectors
            .and_then(|sectors| sectors.checked_mul(512))
            .ok_or_else(|| format!("/proc/diskstats holds no number: {}", line[at]))
    };
    Ok([
        own("read_bytes:", COUNTERS[0])?,
        own("write_bytes:", COUNTERS[1])?,
        own("cancelled_write_bytes:", COUNTERS[2])?,
        sectors(5)?,
        sectors(9)?,
        own("wchar:", COUNTERS[5])?,
    ])
}

/// The blocks of a store, followed to where it is if its path is a link. A link inside it is
/// counted as itself.
fn held_by(store: &Path) -> io::Result<u64> {
    allocated(&fs::canonicalize(store)?)
}

/// One sample of a closed store.
pub fn sample(path: &Path, read: &dyn Fn(&str) -> io::Result<String>) -> Result<Sample, String> {
    let log = arm::HAS_ENGINE_LOG.then(|| engine_log::files(path));
    Ok(Sample {
        allocated: held_by(path).map_err(|error| format!("{}: {error}", path.display()))?,
        counters: counters(path, read)?,
        log: log.transpose().map_err(|error| error.to_string())?,
    })
}

/// A quotient in thousandths, inapplicable where there is nothing to divide by.
fn per(bytes: u64, of: u64, nothing: &str) -> Figure {
    if of == 0 {
        return Figure::Inapplicable {
            reason: nothing.into(),
        };
    }
    let thousandths = u128::from(bytes) * 1000 / u128::from(of);
    Figure::from(u64::try_from(thousandths).map_err(|_| "more than 64 bits".to_owned()))
}

/// The figures of a run from its two samples. `store` is read for the engine's log, so it must
/// still be as the end sample saw it.
pub fn figures(store: &Path, start: &Sample, end: &Sample, edges: u64) -> Result<Figures, String> {
    let mut deltas = [0; 6];
    for (at, delta) in deltas.iter_mut().enumerate() {
        *delta = end.counters[at]
            .checked_sub(start.counters[at])
            .ok_or_else(|| format!("the counter {} decreased", COUNTERS[at]))?;
    }
    let (written, passed) = (deltas[1], deltas[5]);
    let grown = end.allocated.saturating_sub(start.allocated);
    let measured = |value| Figure::Measured { value };
    let others = [
        measured(start.allocated),
        measured(end.allocated),
        measured(grown),
        measured(start.allocated.saturating_sub(end.allocated)),
        measured(edges),
        per(written, edges, "no edge was applied"),
        per(grown, edges, "no edge was applied"),
        per(written, grown, "the store did not grow"),
    ];
    let engine = match &start.log {
        None => ENGINE.map(|_| Figure::Inapplicable {
            reason: "the engine keeps no log of what it writes".into(),
        }),
        Some(before) => {
            let [flushed, recovered, compacted] = engine_log::written(store, before)?;
            let rest = passed
                .checked_sub(flushed)
                .and_then(|rest| rest.checked_sub(recovered))
                .and_then(|rest| rest.checked_sub(compacted));
            let rest = rest.ok_or_else(|| {
                format!(
                    "the engine's log holds {flushed} flushed, {recovered} flushed at the open and \
                     {compacted} compacted bytes, more than the {passed} the process passed to \
                     write calls"
                )
            })?;
            [flushed, recovered, compacted, rest].map(measured)
        }
    };
    let named = COUNTERS.into_iter().zip(deltas.map(measured));
    let named = named.chain(ENGINE.into_iter().zip(engine));
    let named = named.chain(OTHERS.into_iter().zip(others));
    Ok(named
        .map(|(name, figure)| (name.to_owned(), figure))
        .collect())
}

/// Whether the engine's figures are one split of the bytes passed to write calls.
pub fn adds_up(figures: &Figures) -> bool {
    let value = |name: &str| match figures.get(name) {
        Some(Figure::Measured { value }) => Some(*value),
        _ => None,
    };
    let parts = ENGINE
        .iter()
        .try_fold(0u64, |sum, name| sum.checked_add(value(name)?));
    parts.is_some() && parts == value("process_wchar_bytes")
}

#[cfg(test)]
mod tests {
    use super::{
        super::{memory::tests::host_answers, tests::Scratch},
        *,
    };

    fn sampled(allocated: u64, counters: [u64; 6]) -> Sample {
        Sample {
            allocated,
            counters,
            log: None,
        }
    }

    #[test]
    fn the_figures_of_two_samples_are_the_written_out_ones() {
        let start = sampled(8192, [1, 100, 0, 5, 7, 10]);
        let end = sampled(12288, [3, 1100, 4, 5, 9, 17]);
        let figures = figures(Path::new("."), &start, &end, 3).unwrap();
        for (name, value) in [
            ("process_read_bytes", 2),
            ("process_written_bytes", 1000),
            ("process_cancelled_write_bytes", 4),
            ("device_read_bytes", 0),
            ("device_written_bytes", 2),
            ("process_wchar_bytes", 7),
            ("store_allocated_start_bytes", 8192),
            ("store_allocated_end_bytes", 12288),
            ("store_grown_bytes", 4096),
            ("store_shrunk_bytes", 0),
            ("applied_edges", 3),
            ("process_written_bytes_per_edge_thousandths", 333_333),
            ("store_grown_bytes_per_edge_thousandths", 1_365_333),
            ("process_written_bytes_per_grown_byte_thousandths", 244),
        ] {
            assert_eq!(figures[name], Figure::Measured { value }, "{name}");
        }
        assert_eq!(figures.len(), names().count());
    }

    #[test]
    fn a_store_that_shrank_is_said_to_and_nothing_divides_by_nothing() {
        let start = sampled(12288, [0; 6]);
        let figures = figures(Path::new("."), &start, &sampled(8192, [0; 6]), 0).unwrap();
        assert_eq!(
            figures["store_shrunk_bytes"],
            Figure::Measured { value: 4096 }
        );
        assert_eq!(figures["store_grown_bytes"], Figure::Measured { value: 0 });
        for name in names().filter(|name| name.ends_with("thousandths")) {
            assert!(
                matches!(figures[name], Figure::Inapplicable { .. }),
                "{name}"
            );
        }
    }

    #[test]
    fn the_rest_is_what_the_tables_leave_and_never_less_than_nothing() {
        let scratch = Scratch::new("remainder");
        let store = &scratch.0;
        // No log before, so the one written here is the run's.
        let none = || engine_log::files(store).unwrap();
        let mut start = sampled(0, [0; 6]);
        start.log = Some(none());
        fs::write(store.join("LOG"), engine_log::tests::LOG).unwrap();
        let tables = 14877 + 1500 + 1493;
        let of = |passed| {
            let end = sampled(0, [0, 1, 0, 0, 0, passed]);
            figures(store, &start, &end, 1)
        };
        let whole = of(tables + 7).unwrap();
        assert_eq!(whole[ENGINE[3]], Figure::Measured { value: 7 });
        assert!(adds_up(&whole));
        assert!(of(tables).is_ok());
        assert!(of(tables - 1).unwrap_err().contains("passed to"));
    }

    #[test]
    fn a_counter_that_decreased_is_refused() {
        for at in 0..COUNTERS.len() {
            let (start, mut end) = (sampled(0, [2; 6]), sampled(0, [2; 6]));
            end.counters[at] = 1;
            let refused = figures(Path::new("."), &start, &end, 1).unwrap_err();
            assert!(refused.contains(COUNTERS[at]), "{refused}");
        }
    }

    #[test]
    fn a_counter_that_cannot_be_read_is_refused() {
        let scratch = Scratch::new("counters");
        for (file, text) in [
            ("/proc/self/io", "read_bytes: 1\nwrite_bytes: 1\n"),
            (
                "/proc/self/io",
                "read_bytes: 1\nwrite_bytes: 1\ncancelled_write_bytes: 1\n",
            ),
            ("/proc/diskstats", "0 0 other 1 1 1 1 1 1 1\n"),
        ] {
            let read = |path: &str| match path == file {
                true => Ok(text.into()),
                false => host_answers(path),
            };
            assert!(counters(&scratch.0, &read).is_err(), "{file}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_real_device_is_numbered_and_read_as_the_kernel_gives_it() {
        let root = Path::new("/");
        let (major, minor) = device(root).unwrap();
        let number = format!("{major}:{minor}");
        let mounts = fs::read_to_string("/proc/self/mountinfo").unwrap();
        assert!(mounts.lines().any(|line| {
            let words: Vec<_> = line.split_whitespace().collect();
            words[2] == number && words[4] == "/"
        }));
        let real = |file: &str| fs::read_to_string(file);
        let listed = real("/proc/diskstats").unwrap().lines().any(|line| {
            let mut words = line.split_whitespace();
            words.next() == Some(&major.to_string()) && words.next() == Some(&minor.to_string())
        });
        // A root on no block device, a container's, has no line to read.
        if listed {
            counters(root, &real).unwrap();
        }
    }

    #[test]
    fn the_blocks_of_everything_under_a_path_are_counted() {
        let scratch = Scratch::new("blocks");
        let empty = allocated(&scratch.0).unwrap();
        let below = scratch.0.join("below");
        fs::create_dir(&below).unwrap();
        fs::write(below.join("file"), vec![1; 1 << 16]).unwrap();
        assert!(allocated(&scratch.0).unwrap() >= empty + (1 << 16));
        // A store reached by a link is the store, and a link inside one is not followed.
        let link = scratch.0.join("link");
        std::os::unix::fs::symlink(&below, &link).unwrap();
        assert_eq!(held_by(&link).unwrap(), held_by(&below).unwrap());
        let whole = held_by(&scratch.0).unwrap();
        assert!(whole < held_by(&below).unwrap() + (1 << 16));
    }
}
