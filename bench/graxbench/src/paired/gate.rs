//! The two modes. Measuring needs a written go-ahead that covers the run, and a run without disk
//! waits needs a filter proof on record for its program.

use std::{collections::BTreeMap, io};

use serde::{Deserialize, Serialize};

use super::{
    drive::{Phase, Source},
    fixture_run::Restore,
    identity::is_sha256,
    record::{Commits, Filter},
    settings::Requested,
};

/// What one go-ahead cell fixes. A run is covered only by a listed cell equal to its own in every
/// field, so whatever is added here is covered too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cell {
    pub name: String,
    pub warm: bool,
    /// False for a run under the sync filter, which answers sync calls without running them.
    pub disk_waits: bool,
    pub settings: Requested,
    pub input: Source,
    pub phases: Vec<Phase>,
    /// Set for the run that takes a chain's sizes, which has no phases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<ChainCell>,
}

/// What a chain takes beyond the input, whose `loaded` is the edges after the interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainCell {
    /// The edges of the base.
    pub base: u64,
    /// Of the selection of the edges to delete.
    pub seed: u64,
}

/// What is asked to run.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub scope: String,
    pub cell: Cell,
    /// Counted from 0.
    pub repetition: u32,
    /// How many finished runs stand behind the result this one belongs to, as whoever starts it
    /// says.
    #[serde(default = "one_run")]
    pub runs: u32,
    /// The runner's name for the set of runs this one belongs to.
    pub session: String,
    /// The program's hash, supplied by whoever starts it: the program does not compute its own.
    pub binary_sha256: String,
    /// What else whoever starts the program tells it of the programs it runs.
    #[serde(default)]
    pub supplied: Supplied,
}

fn one_run() -> u32 {
    1
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Supplied {
    pub commits: Option<Commits>,
    pub driver_source_sha256: Option<String>,
    pub build_flags: Option<String>,
    /// Named when the program was started through the launcher.
    pub launcher: Option<Launcher>,
    /// Where to keep a copy of the engine's log; a measuring run of an engine that has one
    /// needs it. The file must not exist.
    pub engine_log: Option<String>,
    /// Where to publish the record; a measuring run needs it. Neither the file nor the one of
    /// the same name ending in `.part` may exist.
    pub record: Option<String>,
    /// The side file a memory scenario's samples go to, which must not exist.
    pub series: Option<String>,
    /// The proof of the prepared store that a fixture run's store is a copy of.
    pub base_proof: Option<String>,
    /// What copying that store took.
    pub restore: Option<Restore>,
    /// Whether the runner lifts the memory cap once the run has said it ended.
    pub cap_lifted: bool,
    /// Where what `verify` printed of the base store is; a run needs it.
    pub base_check: Option<String>,
    /// Where the compaction step after a run publishes its record, and keeps the engine's log of
    /// the step. Neither file may exist.
    pub compaction_record: Option<String>,
    pub compaction_engine_log: Option<String>,
    /// The hash `tag-copy.sh` printed of its change to the tag's sources, for a chain's record.
    pub tag_patch_sha256: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Launcher {
    /// The file the launcher wrote before it started the program.
    pub report: String,
    pub sha256: String,
}

/// What was agreed to run. The last three are terms of the agreement that the program reports and
/// does not enforce.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoAhead {
    scope: String,
    cells: Vec<Cell>,
    repetitions: u32,
    /// By arm.
    binary_sha256: BTreeMap<String, String>,
    expected_minutes: u64,
    disk_bytes: u64,
    stop_conditions: Vec<String>,
    #[serde(default)]
    tag_patch_sha256: Option<String>,
}

/// A program on which the sync filter has been proven.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterProof {
    arm: String,
    binary_sha256: String,
    launcher_sha256: String,
    /// Hashed, as [`super::identity::Host`] holds it.
    machine: String,
}

/// Proof that a go-ahead covered a run, with what was agreed; only [`authorise`] makes one.
#[derive(Debug)]
pub struct Authorised {
    pub(super) repetitions: u32,
    pub(super) expected_minutes: u64,
    pub(super) disk_bytes: u64,
    pub(super) stop_conditions: Vec<String>,
    /// The change to the tag's sources that was agreed, for a chain on the old arm.
    pub(super) tag_patch_sha256: Option<String>,
    /// Installed for a run without disk waits.
    pub(super) filter: Filter,
}

#[derive(Debug)]
pub enum Mode {
    /// Takes no figure.
    Check,
    Measure(Authorised),
}

/// Why the terms of an agreement do not cover `repetition`, if they do not.
pub fn terms_lack(
    repetition: u32,
    repetitions: u32,
    expected_minutes: u64,
    disk_bytes: u64,
    stop_conditions: &[String],
) -> Option<&'static str> {
    let stops =
        !stop_conditions.is_empty() && stop_conditions.iter().all(|text| !text.trim().is_empty());
    [
        (repetition < repetitions, "the repetition is not covered"),
        (expected_minutes > 0, "no expected time"),
        (disk_bytes > 0, "no disk"),
        (stops, "no stop conditions"),
    ]
    .into_iter()
    .find_map(|(holds, reason)| (!holds).then_some(reason))
}

/// The go-ahead, if it covers the run. It needs nothing of the host, so it can be asked first.
pub fn covered(go_ahead: &str, run: &Run, arm: &str) -> Result<GoAhead, String> {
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
            hash.is_some_and(|hash| is_sha256(hash) && *hash == run.binary_sha256),
            "the binary is not the one listed",
        ),
    ];
    let lacking = rules
        .iter()
        .find_map(|&(holds, reason)| (!holds).then_some(reason));
    let lacking = lacking.or_else(|| {
        terms_lack(
            run.repetition,
            go.repetitions,
            go.expected_minutes,
            go.disk_bytes,
            &go.stop_conditions,
        )
    });
    if let Some(reason) = lacking {
        return Err(format!("the go-ahead does not cover the run: {reason}"));
    }
    Ok(go)
}

/// `filter` is what [`filter_state`] found, `machine` the hashed id of this machine and `proofs`
/// the text of the file of filter proofs, when one was supplied.
pub fn authorise(
    go_ahead: &str,
    run: &Run,
    arm: &str,
    filter: &Filter,
    machine: &str,
    proofs: Option<&str>,
) -> Result<Authorised, String> {
    let go = covered(go_ahead, run, arm)?;
    if run.cell.disk_waits == filter.installed {
        return Err("the run's filter state is not the cell's disk waits".into());
    }
    if filter.installed {
        let proofs = proofs.ok_or("a filtered run, and no filter proofs were supplied")?;
        let proofs: Vec<FilterProof> =
            serde_json::from_str(proofs).map_err(|error| format!("no filter proofs: {error}"))?;
        if !proofs.iter().any(|proof| {
            proof.arm == arm
                && proof.binary_sha256 == run.binary_sha256
                && Some(&proof.launcher_sha256) == filter.launcher_sha256.as_ref()
                && proof.machine == machine
        }) {
            return Err("a filtered run with no filter proof on record".into());
        }
    }
    Ok(Authorised {
        repetitions: go.repetitions,
        expected_minutes: go.expected_minutes,
        disk_bytes: go.disk_bytes,
        stop_conditions: go.stop_conditions,
        tag_patch_sha256: go.tag_patch_sha256,
        filter: filter.clone(),
    })
}

/// Whether the sync filter binds this process. `status` is what reading `/proc/self/status` gave.
/// A bound filter counts as ours only when the launcher's report says it installed one, the status
/// counts the filters the report does, and the report's process is this one, so that the report of
/// another process under as many filters does not serve. Not being able to tell is an error.
pub fn filter_state(
    launcher: Option<&Launcher>,
    status: io::Result<String>,
    read: &dyn Fn(&str) -> io::Result<String>,
) -> Result<Filter, String> {
    let status = status.map_err(|error| format!("cannot tell whether a filter binds: {error}"))?;
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .map(str::trim)
    };
    let mode = match field("Seccomp:") {
        Some(mode @ ("0" | "1" | "2")) => mode,
        _ => return Err("cannot tell whether a filter binds: no Seccomp line".into()),
    };
    let Some(launcher) = launcher else {
        if mode != "0" {
            return Err("a filter binds and no launcher is named".into());
        }
        return Ok(Filter {
            installed: false,
            launcher_sha256: None,
        });
    };
    if !is_sha256(&launcher.sha256) {
        return Err("no launcher hash".into());
    }
    let report = read(&launcher.report)
        .map_err(|error| format!("no launcher report: {}: {error}", launcher.report))?;
    let told: Option<(u64, u64, u32)> = report
        .strip_prefix("syncfilter 2 seccomp_filters ")
        .and_then(|rest| {
            let (counts, pid) = rest.strip_suffix('\n')?.split_once(" pid ")?;
            let (before, after) = counts.split_once(' ')?;
            Some((before.parse().ok()?, after.parse().ok()?, pid.parse().ok()?))
        });
    let installed = told.filter(|&(before, after, _)| before.checked_add(1) == Some(after));
    let Some((_, after, pid)) = installed else {
        return Err("the launcher's report does not say it installed the filter".into());
    };
    if mode != "2" || field("Seccomp_filters:") != Some(&after.to_string()) {
        return Err("the launcher's report is not of this process's filter".into());
    }
    // The launcher runs the program in its own place, so the two have one process id.
    if field("Tgid:") != Some(&pid.to_string()) {
        return Err("the launcher's report is of another process".into());
    }
    Ok(Filter {
        installed: true,
        launcher_sha256: Some(launcher.sha256.clone()),
    })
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
                input: crate::paired::drive::tests::input().into(),
                phases: Vec::new(),
                chain: None,
            },
            repetition: 1,
            runs: 1,
            session: "s".into(),
            binary_sha256: "a".repeat(64),
            supplied: Supplied::default(),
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

    fn filter(installed: bool) -> Filter {
        Filter {
            installed,
            launcher_sha256: installed.then(|| "1".repeat(64)),
        }
    }

    fn refused(go: &Value, run: &Run, arm: &str) -> bool {
        authorise(&go.to_string(), run, arm, &filter(false), "m", None).is_err()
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
            |run: &mut Run| run.cell.input.stream_mut().edges += 1,
            |run: &mut Run| run.cell.input.stream_mut().loaded += 1,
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

    /// The outcome for a run and a listed cell that agree on `disk_waits`.
    fn outcome(disk_waits: bool, installed: bool, proofs: Option<&str>) -> Result<bool, String> {
        let mut go = go_ahead();
        go["cells"][1]["disk_waits"] = json!(disk_waits);
        let mut run = run();
        run.cell.disk_waits = disk_waits;
        let filter = filter(installed);
        authorise(&go.to_string(), &run, "rocksdb", &filter, "m", proofs)
            .map(|authorised| authorised.filter.installed)
    }

    #[test]
    fn a_filtered_run_needs_a_proof_of_its_program_launcher_and_machine() {
        let proof = |field: &str, value: &str| {
            let mut proof = json!({"arm": "rocksdb", "binary_sha256": "a".repeat(64),
                "launcher_sha256": "1".repeat(64), "machine": "m"});
            proof[field] = json!(value);
            json!([proof]).to_string()
        };
        let good = proof("machine", "m");
        assert_eq!(outcome(false, true, Some(&good)), Ok(true));
        for proofs in [
            None,
            Some("[]"),
            Some("not json"),
            Some(&proof("arm", "redb")),
            Some(&proof("binary_sha256", "c")),
            Some(&proof("launcher_sha256", "2")),
            Some(&proof("machine", "n")),
        ] {
            assert!(outcome(false, true, proofs).is_err(), "{proofs:?}");
        }
        assert_eq!(outcome(true, false, None), Ok(false));
        // The filter state must be the cell's.
        assert!(outcome(true, true, Some(&good)).is_err());
        assert!(outcome(false, false, Some(&good)).is_err());
    }

    #[test]
    fn our_filter_is_what_the_launcher_reported_and_the_status_counts() {
        let launcher = |hash: &str| Launcher {
            report: "report".into(),
            sha256: hash.repeat(64),
        };
        let state = |named: Option<&Launcher>, mode: &str, count: &str, report: &str| {
            let status = format!("Tgid:\t100\nSeccomp:\t{mode}\nSeccomp_filters:\t{count}\n");
            let status = Ok(status);
            filter_state(named, status, &|path| match path {
                "report" => Ok(report.into()),
                _ => Err(io::ErrorKind::NotFound.into()),
            })
        };
        let good = "syncfilter 2 seccomp_filters 1 2 pid 100\n";
        let ours = launcher("1");
        assert_eq!(state(Some(&ours), "2", "2", good), Ok(filter(true)));
        assert_eq!(state(None, "0", "0", ""), Ok(filter(false)));
        for (mode, count, report) in [
            // Another filter, or none, where the report says ours is there.
            ("0", "0", good),
            ("1", "2", good),
            ("2", "3", good),
            ("2", "2", "syncfilter 2 seccomp_filters 2 2 pid 100\n"),
            ("2", "2", "syncfilter 1 seccomp_filters 1 2\n"),
            ("2", "2", "syncfilter 2 seccomp_filters 1 2\n"),
            ("2", "2", "syncfilter 2 seccomp_filters 1 2 pid 100"),
            ("2", "2", "syncfilter 2 seccomp_filters 1 2 pid \n"),
            ("2", "2", ""),
        ] {
            assert!(
                state(Some(&ours), mode, count, report).is_err(),
                "{mode} {count} {report:?}"
            );
        }
        // All as it should be, but for the process.
        for pid in ["99", "1000"] {
            let report = format!("syncfilter 2 seccomp_filters 1 2 pid {pid}\n");
            let refused = state(Some(&ours), "2", "2", &report).unwrap_err();
            assert!(refused.contains("another process"), "{refused}");
        }
        let unnamed = Ok("Seccomp:\t2\nSeccomp_filters:\t2\n".into());
        assert!(filter_state(Some(&ours), unnamed, &|_| Ok(good.into())).is_err());
        // A filter nobody reported, and a mode that cannot be told.
        for mode in ["1", "2", "9"] {
            assert!(state(None, mode, "1", "").is_err(), "{mode}");
        }
        assert!(state(Some(&launcher("x")), "2", "2", good).is_err());
        let absent = Launcher {
            report: "gone".into(),
            ..launcher("1")
        };
        assert!(state(Some(&absent), "2", "2", good).is_err());
        for status in [Ok("Name:\tx\n".into()), Err(io::ErrorKind::NotFound.into())] {
            assert!(filter_state(None, status, &|_| Ok(String::new())).is_err());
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
        assert!(authorise("", &run(), "rocksdb", &filter(false), "m", None).is_err());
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
