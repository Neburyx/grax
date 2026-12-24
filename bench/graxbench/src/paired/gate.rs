//! The two modes. Measuring needs a written go-ahead that covers the run, and a run without disk
//! waits needs a filter proof on record for its program.

use std::{collections::BTreeMap, io};

use serde::Deserialize;

use super::{
    drive::{Input, Phase},
    settings::Requested,
};

/// What one go-ahead cell fixes. A run is covered only by a listed cell equal to its own in every
/// field, so whatever is added here is covered too.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cell {
    pub name: String,
    pub warm: bool,
    /// False for a run under the sync filter, which answers sync calls without running them.
    pub disk_waits: bool,
    pub settings: Requested,
    pub input: Input,
    pub phases: Vec<Phase>,
}

/// What is asked to run.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub scope: String,
    pub cell: Cell,
    /// Counted from 0.
    pub repetition: u32,
    /// The runner's name for the set of runs this one belongs to.
    pub session: String,
    /// The program's hash, supplied by whoever starts it: the program does not compute its own.
    pub binary_sha256: String,
}

/// What was agreed to run. The last three are terms of the agreement that the program reports and
/// does not enforce.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoAhead {
    scope: String,
    cells: Vec<Cell>,
    repetitions: u32,
    /// By arm.
    binary_sha256: BTreeMap<String, String>,
    expected_minutes: u64,
    disk_bytes: u64,
    stop_conditions: Vec<String>,
}

/// A program on which the sync filter has been proven.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterProof {
    arm: String,
    binary_sha256: String,
}

/// Proof that a go-ahead covered a run, with what was agreed; only [`authorise`] makes one.
#[derive(Debug)]
pub struct Authorised {
    pub(super) repetitions: u32,
    pub(super) expected_minutes: u64,
    pub(super) disk_bytes: u64,
    pub(super) stop_conditions: Vec<String>,
    /// Whether a seccomp filter binds the process, so that the run is one without disk waits.
    pub(super) filtered: bool,
}

#[derive(Debug)]
pub enum Mode {
    /// Takes no figure.
    Check,
    Measure(Authorised),
}

/// `status` is what reading `/proc/self/status` gave, and `proofs` the text of the file of filter
/// proofs, a list of arm and program hash, when one was supplied.
pub fn authorise(
    go_ahead: &str,
    run: &Run,
    arm: &str,
    status: io::Result<String>,
    proofs: Option<&str>,
) -> Result<Authorised, String> {
    let go: GoAhead =
        serde_json::from_str(go_ahead).map_err(|error| format!("no go-ahead: {error}"))?;
    let hash = go.binary_sha256.get(arm);
    let rules = [
        (
            !go.scope.is_empty() && go.scope == run.scope,
            "the scope is not this run's",
        ),
        (
            !run.cell.name.is_empty() && go.cells.contains(&run.cell),
            "no listed cell is equal to the run's",
        ),
        (
            run.repetition < go.repetitions,
            "the repetition is not covered",
        ),
        (
            hash.is_some_and(|hash| is_sha256(hash) && *hash == run.binary_sha256),
            "the binary is not the one listed",
        ),
        (go.expected_minutes > 0, "no expected time"),
        (go.disk_bytes > 0, "no disk"),
        (
            !go.stop_conditions.is_empty()
                && go
                    .stop_conditions
                    .iter()
                    .all(|text| !text.trim().is_empty()),
            "no stop conditions",
        ),
    ];
    if let Some((_, reason)) = rules.iter().find(|(holds, _)| !holds) {
        return Err(format!("the go-ahead does not cover the run: {reason}"));
    }
    let filtered = filtered(status)?;
    if run.cell.disk_waits == filtered {
        return Err("the run's filter state is not the cell's disk waits".into());
    }
    if filtered {
        let proofs = proofs.ok_or("a filtered run, and no filter proofs were supplied")?;
        let proofs: Vec<FilterProof> =
            serde_json::from_str(proofs).map_err(|error| format!("no filter proofs: {error}"))?;
        if !proofs
            .iter()
            .any(|proof| proof.arm == arm && proof.binary_sha256 == run.binary_sha256)
        {
            return Err("a filtered run of a program with no filter proof on record".into());
        }
    }
    Ok(Authorised {
        repetitions: go.repetitions,
        expected_minutes: go.expected_minutes,
        disk_bytes: go.disk_bytes,
        stop_conditions: go.stop_conditions,
        filtered,
    })
}

/// Whether a seccomp filter or strict mode binds the process. Not being able to tell is an error.
fn filtered(status: io::Result<String>) -> Result<bool, String> {
    let status = status.map_err(|error| format!("cannot tell whether a filter binds: {error}"))?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("Seccomp:"))
        .and_then(|mode| match mode.trim() {
            "0" => Some(false),
            "1" | "2" => Some(true),
            _ => None,
        })
        .ok_or_else(|| "cannot tell whether a filter binds: no Seccomp line".into())
}

fn is_sha256(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;

    fn run() -> Run {
        Run {
            scope: "rehearsal".into(),
            cell: Cell {
                name: "c1".into(),
                warm: true,
                disk_waits: true,
                settings: Requested::defaults(1 << 25),
                input: crate::paired::drive::tests::input(),
                phases: Vec::new(),
            },
            repetition: 1,
            session: "s".into(),
            binary_sha256: "a".repeat(64),
        }
    }

    fn cell(name: &str, warm: bool) -> Value {
        json!({"name": name, "warm": warm, "disk_waits": true, "settings": {
            "store_cache_bytes": 33554432, "total_ceiling_bytes": 1073741824,
            "write_buffer_percent": 25, "log_flush_trigger_bytes": 536870912
        }, "input": crate::paired::drive::tests::input(), "phases": []})
    }

    fn go_ahead() -> Value {
        json!({
            "scope": "rehearsal",
            "cells": [cell("c0", false), cell("c1", true)],
            "repetitions": 2,
            "binary_sha256": {"rocksdb": "a".repeat(64), "redb": "b".repeat(64)},
            "expected_minutes": 5,
            "disk_bytes": 1000,
            "stop_conditions": ["disk full"]
        })
    }

    fn unfiltered() -> io::Result<String> {
        Ok("Name:\tx\nSeccomp:\t0\n".into())
    }

    fn refused(go: &Value, run: &Run, arm: &str) -> bool {
        authorise(&go.to_string(), run, arm, unfiltered(), None).is_err()
    }

    #[test]
    fn a_go_ahead_that_covers_the_run_authorises_it() {
        assert!(!refused(&go_ahead(), &run(), "rocksdb"));
    }

    #[test]
    fn a_go_ahead_that_misses_the_run_is_refused() {
        // The other arm's hash is listed, and it is not this binary's.
        assert!(refused(&go_ahead(), &run(), "redb"));
        assert!(refused(&go_ahead(), &run(), "other"));
        for change in [
            |run: &mut Run| run.scope = "search".into(),
            |run: &mut Run| run.cell.name = "c2".into(),
            // Listed, with another warm state.
            |run: &mut Run| run.cell.name = "c0".into(),
            |run: &mut Run| run.cell.warm = false,
            |run: &mut Run| run.cell.disk_waits = false,
            |run: &mut Run| run.cell.settings.store_cache_bytes += 1,
            |run: &mut Run| run.cell.settings.total_ceiling_bytes += 1,
            |run: &mut Run| run.cell.settings.write_buffer_percent += 1,
            |run: &mut Run| run.cell.settings.log_flush_trigger_bytes += 1,
            |run: &mut Run| run.cell.input.edges += 1,
            |run: &mut Run| run.cell.input.loaded += 1,
            |run: &mut Run| {
                run.cell.phases.push(Phase::Apply {
                    write_path: crate::paired::drive::WritePath::Ingest,
                    edges_per_commit: 1,
                    end: 1,
                })
            },
            |run: &mut Run| run.repetition = 2,
            |run: &mut Run| run.binary_sha256 = "b".repeat(64),
        ] {
            let mut run = run();
            change(&mut run);
            assert!(refused(&go_ahead(), &run, "rocksdb"), "{run:?}");
        }
    }

    /// The outcome for a run and a listed cell that agree on `disk_waits`, under the given
    /// `Seccomp:` line of the process status.
    fn outcome(disk_waits: bool, status: &str, proofs: Option<&str>) -> Result<bool, String> {
        let mut go = go_ahead();
        go["cells"][1]["disk_waits"] = json!(disk_waits);
        let mut run = run();
        run.cell.disk_waits = disk_waits;
        let status = Ok(format!("Seccomp:\t{status}\n"));
        authorise(&go.to_string(), &run, "rocksdb", status, proofs)
            .map(|authorised| authorised.filtered)
    }

    fn proof(arm: &str, hash: &str) -> String {
        json!([{"arm": arm, "binary_sha256": hash.repeat(64)}]).to_string()
    }

    #[test]
    fn a_filtered_run_needs_a_proof_of_its_program() {
        let good = proof("rocksdb", "a");
        for status in ["1", "2"] {
            assert_eq!(outcome(false, status, Some(&good)), Ok(true));
            for proofs in [
                None,
                Some("[]"),
                Some("not json"),
                Some(&proof("redb", "a")),
                Some(&proof("rocksdb", "c")),
            ] {
                assert!(
                    outcome(false, status, proofs).is_err(),
                    "{status} {proofs:?}"
                );
            }
        }
        assert_eq!(outcome(true, "0", None), Ok(false));
    }

    #[test]
    fn the_filter_state_must_be_the_cells() {
        let good = proof("rocksdb", "a");
        // Filtered, with a good proof, and a cell with disk waits.
        assert!(outcome(true, "2", Some(&good)).is_err());
        // Unfiltered, and a cell without.
        assert!(outcome(false, "0", Some(&good)).is_err());
    }

    #[test]
    fn a_filter_state_that_cannot_be_told_is_refused() {
        let good = proof("rocksdb", "a");
        for disk_waits in [true, false] {
            assert!(outcome(disk_waits, "9", Some(&good)).is_err());
            let mut go = go_ahead();
            go["cells"][1]["disk_waits"] = json!(disk_waits);
            let mut run = run();
            run.cell.disk_waits = disk_waits;
            for status in [Ok("Name:\tx\n".into()), Err(io::ErrorKind::NotFound.into())] {
                let go = go.to_string();
                assert!(authorise(&go, &run, "rocksdb", status, Some(&good)).is_err());
            }
        }
    }

    #[test]
    fn an_incomplete_go_ahead_is_refused() {
        for (field, value) in [
            ("cells", json!([])),
            ("cells", json!(["c1"])),
            ("repetitions", json!(0)),
            ("binary_sha256", json!({})),
            ("expected_minutes", json!(0)),
            ("disk_bytes", json!(0)),
            ("stop_conditions", json!([])),
            ("stop_conditions", json!(["  "])),
            ("unknown", json!(1)),
        ] {
            let mut go = go_ahead();
            go[field] = value;
            assert!(refused(&go, &run(), "rocksdb"), "{field}");
        }
        for field in go_ahead().as_object().unwrap().keys() {
            let mut go = go_ahead();
            go.as_object_mut().unwrap().remove(field);
            assert!(refused(&go, &run(), "rocksdb"), "{field} absent");
        }
        assert!(authorise("", &run(), "rocksdb", unfiltered(), None).is_err());
    }

    #[test]
    fn a_hash_that_is_no_hash_is_refused_even_when_both_agree() {
        for text in ["", "xyz", &"A".repeat(64), &"a".repeat(63)] {
            let mut go = go_ahead();
            go["binary_sha256"]["rocksdb"] = json!(text);
            let mut run = run();
            run.binary_sha256 = text.into();
            assert!(refused(&go, &run, "rocksdb"), "{text}");
        }
    }
}
