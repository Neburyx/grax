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

/// The close's own share of the figures above, so that each can be shown with it and without.
pub const CLOSE: [&str; 10] = [
    "close_process_read_bytes",
    "close_process_written_bytes",
    "close_process_cancelled_write_bytes",
    "close_device_read_bytes",
    "close_device_written_bytes",
    "close_process_wchar_bytes",
    "close_store_grown_bytes",
    "close_store_shrunk_bytes",
    "close_engine_flushed_bytes",
    "close_engine_compacted_bytes",
];

pub fn names() -> impl Iterator<Item = &'static str> {
    COUNTERS
        .into_iter()
        .chain(ENGINE)
        .chain(OTHERS)
        .chain(CLOSE)
}

/// The device's figures, which a run without disk waits leaves to its runner.
pub const DEVICE: [&str; 4] = [
    "device_read_bytes",
    "device_written_bytes",
    "close_device_read_bytes",
    "close_device_written_bytes",
];

pub fn leave_device_to_runner(figures: &mut Figures) {
    for name in DEVICE {
        let reason = "read by the runner after its drain".into();
        figures.insert(name.into(), Figure::Inapplicable { reason });
    }
}

pub struct Sample {
    allocated: u64,
    counters: [u64; 6],
    log: Option<engine_log::Files>,
}

/// The blocks held by everything under a path, in bytes.
fn allocated(path: &Path, open: bool) -> io::Result<u64> {
    let held = fs::symlink_metadata(path)?;
    let mut bytes = held.blocks() * 512;
    if held.is_dir() {
        for entry in fs::read_dir(path)? {
            // In an open store a running compaction may remove a file between the listing and
            // the look at it.
            match allocated(&entry?.path(), open) {
                Ok(held) => bytes += held,
                Err(error) if open && error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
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
fn held_by(store: &Path, open: bool) -> io::Result<u64> {
    allocated(&fs::canonicalize(store)?, open)
}

/// One sample of a closed store.
pub fn sample(path: &Path, read: &dyn Fn(&str) -> io::Result<String>) -> Result<Sample, String> {
    taken(path, read, false)
}

/// One sample of a store that is still open. Its allocated size is approximate while a compaction
/// runs.
pub fn sample_open(
    path: &Path,
    read: &dyn Fn(&str) -> io::Result<String>,
) -> Result<Sample, String> {
    taken(path, read, true)
}

fn taken(
    path: &Path,
    read: &dyn Fn(&str) -> io::Result<String>,
    open: bool,
) -> Result<Sample, String> {
    let log = arm::HAS_ENGINE_LOG.then(|| engine_log::files(path));
    Ok(Sample {
        allocated: held_by(path, open).map_err(|error| format!("{}: {error}", path.display()))?,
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
    let deltas = deltas(start, end)?;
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
            let ([flushed, recovered, compacted], _) = engine_log::written(store, before, 0)?;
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

/// The close's own figures: `before` was sampled just before it and `end` just after, `mark` is
/// the time it began and `start` the run's first sample.
pub fn close_figures(
    store: &Path,
    start: &Sample,
    before: &Sample,
    end: &Sample,
    mark: u64,
) -> Result<Figures, String> {
    let measured = |value| Figure::Measured { value };
    let deltas = deltas(before, end)?;
    let grown = end.allocated.saturating_sub(before.allocated);
    let shrunk = before.allocated.saturating_sub(end.allocated);
    let tables = match &start.log {
        None => [(); 2].map(|()| Figure::Inapplicable {
            reason: "the engine keeps no log of what it writes".into(),
        }),
        Some(files) => {
            let (_, [flushed, _, compacted]) = engine_log::written(store, files, mark)?;
            [flushed, compacted].map(measured)
        }
    };
    let figures = deltas
        .map(measured)
        .into_iter()
        .chain([measured(grown), measured(shrunk)])
        .chain(tables);
    Ok(CLOSE
        .into_iter()
        .zip(figures)
        .map(|(name, figure)| (name.to_owned(), figure))
        .collect())
}

fn deltas(start: &Sample, end: &Sample) -> Result<[u64; 6], String> {
    let mut deltas = [0; 6];
    for (at, delta) in deltas.iter_mut().enumerate() {
        *delta = end.counters[at]
            .checked_sub(start.counters[at])
            .ok_or_else(|| format!("the counter {} decreased", COUNTERS[at]))?;
    }
    Ok(deltas)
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
        assert_eq!(figures.len(), names().count() - CLOSE.len());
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
    fn the_close_s_figures_are_what_lies_between_its_two_samples() {
        let scratch = Scratch::new("closing");
        let store = &scratch.0;
        let none = engine_log::files(store).unwrap();
        let mut start = sampled(0, [0; 6]);
        start.log = Some(none);
        fs::write(store.join("LOG"), engine_log::tests::LOG).unwrap();
        let before = sampled(8192, [1, 10, 0, 1, 1, 100]);
        let end = sampled(4096, [2, 30, 5, 4, 8, 180]);
        // The sample log's tables end at 1, 2 and 3 microseconds: the close began at 3.
        let close = close_figures(store, &start, &before, &end, 3).unwrap();
        let values = CLOSE.map(|name| close[name].clone());
        let written = [1, 20, 5, 3, 7, 80, 0, 4096, 0, 1493];
        assert_eq!(values, written.map(|value| Figure::Measured { value }));
    }

    #[test]
    fn the_engine_s_log_is_kept_once_with_its_hash() {
        let scratch = Scratch::new("keeping");
        let store = &scratch.0;
        fs::write(store.join("LOG"), "abc").unwrap();
        let elsewhere = Scratch::new("kept");
        let to = elsewhere.0.join("kept");
        let inside = engine_log::target(store, &store.join("kept")).unwrap_err();
        assert!(inside.contains("inside the store"), "{inside}");
        assert!(!store.join("kept").exists());
        let kept = engine_log::target(store, &to).unwrap();
        let hash = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(engine_log::keep(store, kept).unwrap(), hash);
        fs::write(store.join("LOG"), "abcd").unwrap();
        assert!(engine_log::target(store, &to).is_err());
        assert_eq!(fs::read_to_string(to).unwrap(), "abc");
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
        let empty = allocated(&scratch.0, false).unwrap();
        let below = scratch.0.join("below");
        fs::create_dir(&below).unwrap();
        fs::write(below.join("file"), vec![1; 1 << 16]).unwrap();
        assert!(allocated(&scratch.0, false).unwrap() >= empty + (1 << 16));
        // A store reached by a link is the store, and a link inside one is not followed.
        let link = scratch.0.join("link");
        std::os::unix::fs::symlink(&below, &link).unwrap();
        assert_eq!(
            held_by(&link, false).unwrap(),
            held_by(&below, false).unwrap()
        );
        let whole = held_by(&scratch.0, false).unwrap();
        assert!(whole < held_by(&below, false).unwrap() + (1 << 16));
    }
}
