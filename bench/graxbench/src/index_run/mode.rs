//! Whether an index run measures, and what has to hold before one may.

use std::fs;
use std::io::{self, Write};
use std::os::unix::process::parent_id;
use std::path::Path;

use serde::Deserialize;
use serde_json::Value;

use super::{check, Fixture, Limits, RunError};

/// The most nodes a check takes. A larger run needs leave to measure.
const CHECK_NODES: u64 = 10_000;

/// The numbers a check's record keeps: counts and inputs.
const COUNTS: [&str; 8] = [
    "step",
    "size",
    "covered",
    "segments",
    "nodes",
    "segment_size",
    "run",
    "cpus",
];

pub enum Mode {
    /// The whole case, recorded without any time, memory or size figure, under no limit.
    Check,
    Measure(Authorised, Limits),
}

/// Leave to measure one operation over one fixture.
pub struct Authorised {
    /// The cell the ticket was consumed for.
    cell: Cell,
    go_ahead: Value,
}

#[derive(Deserialize)]
struct GoAhead {
    binary_sha256: String,
    cells: Vec<Cell>,
    expected_time: String,
    expected_disk: String,
    stop_conditions: String,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Cell {
    operation: String,
    nodes: u64,
    values: String,
    repetition: u32,
}

/// What the parent process writes for the one run it is about to start.
#[derive(Deserialize)]
struct Ticket {
    supervisor_pid: u32,
    binary_sha256: String,
    cell: Cell,
}

impl Authorised {
    /// Refuses unless the go-ahead names this cell and the ticket is this process's parent's for
    /// it. Removes the ticket, so that it is good for one run.
    pub fn take(
        operation: &str,
        fixture: Fixture,
        repetition: u32,
        go_ahead: &Path,
        ticket: &Path,
    ) -> Result<Self, RunError> {
        let remove = |ticket: &Path| fs::remove_file(ticket);
        Self::take_removing(operation, fixture, repetition, go_ahead, ticket, remove)
    }

    fn take_removing(
        operation: &str,
        fixture: Fixture,
        repetition: u32,
        go_ahead: &Path,
        ticket: &Path,
        remove: impl FnOnce(&Path) -> io::Result<()>,
    ) -> Result<Self, RunError> {
        let asked = Cell {
            operation: operation.to_owned(),
            nodes: fixture.nodes,
            values: fixture.values.name().to_owned(),
            repetition,
        };
        let recorded: Value = read(go_ahead, "go-ahead")?;
        let parsed: GoAhead = parse(recorded.clone(), "go-ahead")?;
        let stated = [
            &parsed.binary_sha256,
            &parsed.expected_time,
            &parsed.expected_disk,
            &parsed.stop_conditions,
        ];
        if stated.iter().any(|text| text.trim().is_empty()) {
            return Err(check("the go-ahead leaves a statement empty"));
        }
        if !parsed.cells.contains(&asked) {
            return Err(check("the go-ahead does not name this run"));
        }
        let held: Ticket = parse(read(ticket, "ticket")?, "ticket")?;
        if held.supervisor_pid != parent_id() {
            return Err(check("the ticket is not from this process's parent"));
        }
        if held.binary_sha256 != parsed.binary_sha256 || held.cell != asked {
            return Err(check("the ticket is for another binary or run"));
        }
        remove(ticket).map_err(|error| check(format!("the ticket was not consumed: {error}")))?;
        Ok(Authorised {
            cell: asked,
            go_ahead: recorded,
        })
    }

    /// Test seam: leave with no go-ahead behind it, which only this crate's tests can make.
    #[cfg(test)]
    pub(super) fn for_test(operation: &str, fixture: Fixture) -> Self {
        Authorised {
            cell: Cell {
                operation: operation.to_owned(),
                nodes: fixture.nodes,
                values: fixture.values.name().to_owned(),
                repetition: 2,
            },
            go_ahead: Value::Null,
        }
    }
}

fn read(path: &Path, what: &str) -> Result<Value, RunError> {
    let text = fs::read_to_string(path).map_err(|error| check(format!("no {what}: {error}")))?;
    serde_json::from_str(&text).map_err(|error| check(format!("bad {what}: {error}")))
}

fn parse<T: serde::de::DeserializeOwned>(value: Value, what: &str) -> Result<T, RunError> {
    serde_json::from_value(value).map_err(|error| check(format!("bad {what}: {error}")))
}

/// What a run that may start runs under.
pub(super) struct Admitted {
    pub(super) mode: &'static str,
    pub(super) limits: Limits,
    pub(super) authorisation: Value,
    /// The repetition leave was taken for. A check has none.
    pub(super) repetition: Option<u32>,
}

impl Mode {
    /// Where the record goes: as it is when measuring, without its figures when checking.
    pub(super) fn writer<'a>(&self, out: &'a mut dyn Write) -> Box<dyn Write + 'a> {
        match self {
            Mode::Check => Box::new(Unmeasured {
                out,
                line: Vec::new(),
            }),
            Mode::Measure(..) => Box::new(out),
        }
    }

    pub(super) fn admit(self, operation: &str, fixture: Fixture) -> Result<Admitted, RunError> {
        match self {
            Mode::Check if fixture.nodes > CHECK_NODES => {
                Err(check(format!("a check takes at most {CHECK_NODES} nodes")))
            }
            Mode::Check => Ok(Admitted {
                mode: "check",
                limits: Limits {
                    step_us: u64::MAX,
                    operation_us: u64::MAX,
                    resident_bytes: u64::MAX,
                    folder_bytes: u64::MAX,
                },
                authorisation: Value::Null,
                repetition: None,
            }),
            Mode::Measure(leave, limits) => {
                let cell = leave.cell;
                let same = cell.operation == operation
                    && cell.nodes == fixture.nodes
                    && cell.values == fixture.values.name();
                if !same {
                    return Err(check("the leave to measure is for another run"));
                }
                Ok(Admitted {
                    mode: "measure",
                    limits,
                    authorisation: leave.go_ahead,
                    repetition: Some(cell.repetition),
                })
            }
        }
    }
}

/// Takes the figures out of each line before it is passed on.
struct Unmeasured<'a> {
    out: &'a mut dyn Write,
    line: Vec<u8>,
}

impl Write for Unmeasured<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.line.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    // A record line is flushed once it is whole.
    fn flush(&mut self) -> io::Result<()> {
        let mut record: Value = serde_json::from_slice(&self.line)?;
        // The store's settings are inputs, not measurements.
        if record["event"] != "in_force" {
            strip(&mut record);
        }
        self.line.clear();
        writeln!(self.out, "{record}")?;
        self.out.flush()
    }
}

/// Nulls every number that is not a count or an input, and the space lines' files.
fn strip(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (name, field) in fields {
                if name == "files" || (field.is_number() && !COUNTS.contains(&name.as_str())) {
                    *field = Value::Null;
                } else if name != "settings" {
                    strip(field);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                if item.is_number() {
                    *item = Value::Null;
                } else {
                    strip(item);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::super::Values;
    use super::*;
    use grax_testkit::TemporaryDatabaseTarget;
    use serde_json::json;

    const FIXTURE: Fixture = Fixture {
        nodes: 600,
        values: Values::Shared100,
    };

    fn refused(result: Result<Authorised, RunError>) -> String {
        match result {
            Err(error) => error.to_string(),
            Ok(_) => panic!("leave was given"),
        }
    }

    #[test]
    fn leave_is_given_once_and_only_for_the_run_both_records_name() {
        let mut reserved = TemporaryDatabaseTarget::reserve("index-run-leave").unwrap();
        let folder = reserved.path().to_owned();
        fs::create_dir(&folder).unwrap();
        let [go, ticket] = ["go-ahead", "ticket"].map(|name| folder.join(name));
        let cell = json!({"operation": "cleanup", "nodes": 600, "values": "shared-100",
            "repetition": 2});
        let first = json!({"operation": "cleanup", "nodes": 600, "values": "shared-100",
            "repetition": 1});
        let go_ahead = json!({"binary_sha256": "ab", "cells": [cell, first], "expected_time": "1 h",
            "expected_disk": "1 GiB", "stop_conditions": "none", "note": "extra"});
        let held = json!({"supervisor_pid": parent_id(), "binary_sha256": "ab", "cell": cell});
        let take = |go_ahead: &Value, held: &Value| {
            fs::write(&go, go_ahead.to_string()).unwrap();
            fs::write(&ticket, held.to_string()).unwrap();
            Authorised::take("cleanup", FIXTURE, 2, &go, &ticket)
        };
        let changed = |record: &Value, at: &str, to: Value| {
            let mut record = record.clone();
            *record.pointer_mut(at).unwrap() = to;
            record
        };

        let not_named = "does not name this run";
        for (at, to, reason) in [
            ("/binary_sha256", json!(""), "empty"),
            ("/expected_time", json!(" "), "empty"),
            ("/expected_disk", json!(""), "empty"),
            ("/stop_conditions", json!(""), "empty"),
            ("/cells", json!([]), not_named),
            ("/cells/0/operation", json!("backfill"), not_named),
            ("/cells/0/nodes", json!(601), not_named),
            ("/cells/0/values", json!("unique"), not_named),
            ("/cells/0/repetition", json!(3), not_named),
        ] {
            let found = refused(take(&changed(&go_ahead, at, to), &held));
            assert!(found.contains(reason), "{at}: {found}");
            assert!(ticket.exists(), "{at}");
        }
        for name in [
            "binary_sha256",
            "expected_time",
            "expected_disk",
            "stop_conditions",
        ] {
            let mut short = go_ahead.clone();
            short.as_object_mut().unwrap().remove(name);
            let found = refused(take(&short, &held));
            assert!(found.starts_with("bad go-ahead"), "{found}");
        }
        for (at, to, reason) in [
            ("/supervisor_pid", json!(std::process::id()), "parent"),
            ("/binary_sha256", json!("cd"), "another binary or run"),
            ("/cell/repetition", json!(1), "another binary or run"),
        ] {
            let found = refused(take(&go_ahead, &changed(&held, at, to)));
            assert!(found.contains(reason), "{at}: {found}");
            assert!(ticket.exists(), "{at}");
        }

        fs::write(&ticket, held.to_string()).unwrap();
        let kept = |_: &Path| Err(io::Error::other("held"));
        let found = refused(Authorised::take_removing(
            "cleanup", FIXTURE, 2, &go, &ticket, kept,
        ));
        assert!(found.contains("not consumed: held"), "{found}");

        let leave = take(&go_ahead, &held).unwrap();
        assert_eq!(leave.cell.repetition, 2);
        assert_eq!(leave.go_ahead, go_ahead);
        assert!(!ticket.exists());
        let again = refused(Authorised::take("cleanup", FIXTURE, 2, &go, &ticket));
        assert!(again.starts_with("no ticket"), "{again}");
        fs::remove_file(&go).unwrap();
        let without = refused(Authorised::take("cleanup", FIXTURE, 2, &go, &ticket));
        assert!(without.starts_with("no go-ahead"), "{without}");

        fs::remove_dir(folder).unwrap();
        reserved.cleanup().unwrap();
    }
}
