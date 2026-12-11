//! Report a loaded database's **structural** footprint, not its file size.
//!
//! `imdb-load`'s `db_bytes` is `fs::metadata().len()`, which redb grows in coarse region tiers —
//! two loads whose real footprints differ by a few hundred MiB can report byte-identical 2.00 GiB
//! or 4.00 GiB file sizes, and a load that crosses a tier boundary appears to double. That makes
//! file size useless for attributing space to a specific table.
//!
//! This sums redb's own unadjusted per-table `stored_bytes + metadata_bytes` over the eleven
//! record, adjacency, index, and counter families Grax measures (so free/fragmented pages, region
//! slack, and the dictionary/catalog/job families are all excluded) alongside the logical
//! per-component breakdown, so a layout change's space effect can be measured directly.
#![forbid(unsafe_code)]

use grax_storage::{copy_database, destroy_database, MeasurementAvailability};
use graxbench::Budget;
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::process::ExitCode;

/// `db-space --db <PATH> [--ceiling-mib <N>] [--cache-mib <N>]` measures a closed database;
/// `db-space copy --source <PATH> --destination <PATH>` copies one closed database to a new path;
/// `db-space destroy --db <PATH>` destroys one closed database and succeeds on a missing path.
///
/// Only a first argument exactly equal to `copy` or `destroy` selects a lifecycle command; every
/// other argument stream reaches the measurement parser unchanged.
fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let outcome = match args.first().and_then(|first| first.to_str()) {
        Some("copy") => parse_lifecycle(Command::Copy, &args[1..]).and_then(run_lifecycle),
        Some("destroy") => parse_lifecycle(Command::Destroy, &args[1..]).and_then(run_lifecycle),
        _ => parse_measurement(&args).map(measure),
    };
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{}: {message}", env!("CARGO_BIN_NAME"));
            ExitCode::FAILURE
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Command {
    Copy,
    Destroy,
}

impl Command {
    fn name(self) -> &'static str {
        match self {
            Command::Copy => "copy",
            Command::Destroy => "destroy",
        }
    }

    /// The flags this command needs, each exactly once and in any order.
    fn flags(self) -> &'static [&'static str] {
        match self {
            Command::Copy => &["--source", "--destination"],
            Command::Destroy => &["--db"],
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Lifecycle {
    Copy {
        source: PathBuf,
        destination: PathBuf,
    },
    Destroy {
        db: PathBuf,
    },
}

/// Strict lifecycle grammar: every flag of the command exactly once, each followed by an OS-native
/// path operand that is not itself a flag. Missing values, repeated or unknown flags, extra
/// operands, and measurement-only flags all fail here, before any lifecycle operation runs.
fn parse_lifecycle(command: Command, args: &[OsString]) -> Result<Lifecycle, String> {
    let name = command.name();
    let wanted = command.flags();
    let mut values: Vec<Option<PathBuf>> = vec![None; wanted.len()];
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let text = arg.to_string_lossy();
        let Some(slot) = wanted
            .iter()
            .position(|flag| OsStr::new(flag) == arg.as_os_str())
        else {
            return Err(match text.as_ref() {
                "--ceiling-mib" | "--cache-mib" => format!("{name}: {text} is a measurement flag"),
                flag if flag.starts_with("--") => format!("{name}: unknown flag {flag}"),
                operand => format!("{name}: unexpected operand {operand:?}"),
            });
        };
        if values[slot].is_some() {
            return Err(format!("{name}: {text} given more than once"));
        }
        let value = match rest.next() {
            Some(value) if !value.to_string_lossy().starts_with("--") => value,
            _ => return Err(format!("{name}: {text} needs a path value")),
        };
        values[slot] = Some(PathBuf::from(value));
    }
    let mut paths = Vec::with_capacity(wanted.len());
    for (flag, value) in wanted.iter().zip(values) {
        paths.push(value.ok_or_else(|| format!("{name}: missing {flag}"))?);
    }
    let mut paths = paths.into_iter();
    let mut next = || paths.next().expect("one path per flag");
    Ok(match command {
        Command::Copy => Lifecycle::Copy {
            source: next(),
            destination: next(),
        },
        Command::Destroy => Lifecycle::Destroy { db: next() },
    })
}

/// Dispatch one parsed lifecycle command exactly once to the storage operation that owns it. The
/// binary opens neither database and performs no fallback copy or unlink of its own.
fn run_lifecycle(command: Lifecycle) -> Result<(), String> {
    match command {
        Lifecycle::Copy {
            source,
            destination,
        } => copy_database(&source, &destination).map_err(|e| {
            format!(
                "copy {} to {}: {e}",
                source.display(),
                destination.display()
            )
        }),
        Lifecycle::Destroy { db } => {
            destroy_database(&db).map_err(|e| format!("destroy {}: {e}", db.display()))
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Measurement {
    path: String,
    budget_mib: (usize, usize),
}

/// The measurement grammar keeps its string contract: `--db` once, and the two memory flags
/// optionally, defaulting to the sibling drivers' 11 GiB ceiling and 4 GiB cache.
fn parse_measurement(args: &[OsString]) -> Result<Measurement, String> {
    let mut path = None;
    let (mut ceiling_mib, mut cache_mib) = (11 * 1024, 4 * 1024);
    let mut rest = args.iter().map(|arg| arg.to_string_lossy().into_owned());
    while let Some(flag) = rest.next() {
        let value = match flag.as_str() {
            "--db" | "--ceiling-mib" | "--cache-mib" => {
                rest.next().ok_or_else(|| format!("{flag} needs a value"))?
            }
            other => return Err(format!("unknown argument {other:?}")),
        };
        let mib = || match value.parse::<usize>() {
            Ok(n) if n > 0 => Ok(n),
            _ => Err(format!("{flag} must be a positive integer, got {value:?}")),
        };
        match flag.as_str() {
            "--db" => path = Some(value.clone()),
            "--ceiling-mib" => ceiling_mib = mib()?,
            _ => cache_mib = mib()?,
        }
    }
    Ok(Measurement {
        path: path.ok_or("missing --db")?,
        budget_mib: (ceiling_mib, cache_mib),
    })
}

fn measure(args: Measurement) {
    let Measurement { path, budget_mib } = args;
    let (ceiling_mib, cache_mib) = budget_mib;
    let db = graxbench::open_db(
        &path,
        Budget {
            ceiling_mib,
            cache_mib,
        },
    );
    let storage = db.storage();
    let measurements = storage
        .lifecycle_measurements()
        .expect("lifecycle measurements");
    let file_bytes = measurements.physical_bytes;
    let stored = require_available("backend stored bytes", measurements.backend_stored_bytes);
    let store_live_bytes = optional_measurement(measurements.backend_live_bytes);
    let store_wal_bytes = optional_measurement(measurements.wal_bytes);
    let store_file_count = optional_measurement(measurements.store_file_count);
    let rep = measurements.logical;
    let (nodes, edges) = {
        let v = storage.snapshot_read().expect("snapshot read");
        (
            v.node_count().expect("node count"),
            v.edge_count().expect("edge count"),
        )
    };

    let stored_per_edge = stored as f64 / edges as f64;
    let report = serde_json::json!({
        "db": path,
        "nodes": nodes,
        "edges": edges,
        "store_physical_bytes": file_bytes,
        "store_logical_bytes": stored,
        "redb_stored_bytes": stored,
        "store_live_bytes": store_live_bytes,
        "store_wal_bytes": store_wal_bytes,
        "store_file_count": store_file_count,
        "logical": {
            "node_records": rep.node_records,
            "edge_records": rep.edge_records,
            "b_adjacency": rep.b_adjacency,
            "e_pair_index": rep.e_pair_index,
            "degree_counters": rep.degree_counters,
            "label_index": rep.label_index,
        },
        "per_edge": {
            "store_physical_bytes": file_bytes as f64 / edges as f64,
            "store_logical_bytes": stored_per_edge,
            "redb_stored_bytes": stored_per_edge,
        },
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    eprintln!(
        "{path}: {nodes} nodes, {edges} edges | file {:.2} GiB | backend stored {:.2} GiB \
         ({:.0} B/edge) | E pair logical {:.0} MiB",
        file_bytes as f64 / (1u64 << 30) as f64,
        stored as f64 / (1u64 << 30) as f64,
        stored as f64 / edges as f64,
        rep.e_pair_index as f64 / (1u64 << 20) as f64,
    );
}

fn require_available(name: &str, value: MeasurementAvailability<u64>) -> u64 {
    match value {
        MeasurementAvailability::Available(value) => value,
        MeasurementAvailability::Unavailable => panic!("{name} unavailable for selected backend"),
    }
}

fn optional_measurement(value: MeasurementAvailability<u64>) -> Option<u64> {
    match value {
        MeasurementAvailability::Available(value) => Some(value),
        MeasurementAvailability::Unavailable => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    fn lifecycle(args: &[&str]) -> Result<Lifecycle, String> {
        let args = os(args);
        let command = match args[0].to_str() {
            Some("copy") => Command::Copy,
            _ => Command::Destroy,
        };
        parse_lifecycle(command, &args[1..])
    }

    #[test]
    fn lifecycle_commands_parse_in_any_flag_order() {
        assert_eq!(
            lifecycle(&["destroy", "--db", "a"]),
            Ok(Lifecycle::Destroy { db: "a".into() })
        );
        for args in [
            ["copy", "--source", "a", "--destination", "b"],
            ["copy", "--destination", "b", "--source", "a"],
        ] {
            assert_eq!(
                lifecycle(&args),
                Ok(Lifecycle::Copy {
                    source: "a".into(),
                    destination: "b".into()
                })
            );
        }
    }

    #[test]
    fn invalid_lifecycle_syntax_fails_before_any_operation() {
        for args in [
            &["destroy"][..],
            &["destroy", "--db"],
            &["destroy", "--db", "--db"],
            &["destroy", "--unknown"],
            &["destroy", "--db", "a", "extra"],
            &["destroy", "--db", "a", "--cache-mib", "1"],
            &["destroy", "--db", "a", "--ceiling-mib", "1"],
            &["destroy", "--db", "a", "--db", "b"],
            &["copy", "--source", "a"],
            &[
                "copy",
                "--source",
                "a",
                "--destination",
                "b",
                "--source",
                "a",
            ],
            &["copy", "--source", "--destination", "b"],
        ] {
            let Err(error) = lifecycle(args) else {
                panic!("{args:?} must fail");
            };
            assert!(error.starts_with(args[0]), "{args:?}: {error}");
        }
    }

    #[test]
    fn measurement_grammar_keeps_defaults_and_rejects_malformed_input() {
        assert_eq!(
            parse_measurement(&os(&["--db", "p"])),
            Ok(Measurement {
                path: "p".to_owned(),
                budget_mib: (11 * 1024, 4 * 1024)
            })
        );
        assert_eq!(
            parse_measurement(&os(&[
                "--cache-mib",
                "32",
                "--db",
                "p",
                "--ceiling-mib",
                "128"
            ])),
            Ok(Measurement {
                path: "p".to_owned(),
                budget_mib: (128, 32)
            })
        );
        for args in [
            &[][..],
            &["--db"],
            &["--db", "p", "--cache-mib", "0"],
            &["--db", "p", "--ceiling-mib", "x"],
            &["--db", "p", "extra"],
            &["copier"],
        ] {
            assert!(parse_measurement(&os(args)).is_err(), "{args:?}");
        }
    }

    #[test]
    fn availability_helpers_keep_zero_distinct_from_missing() {
        assert_eq!(
            optional_measurement(MeasurementAvailability::Available(0)),
            Some(0)
        );
        assert_eq!(
            optional_measurement(MeasurementAvailability::Unavailable),
            None
        );
        assert_eq!(
            require_available("x", MeasurementAvailability::Available(7)),
            7
        );
    }

    #[test]
    #[should_panic(expected = "for selected backend")]
    fn missing_stored_bytes_is_fatal() {
        require_available("x", MeasurementAvailability::Unavailable);
    }
}
