//! Coverage qualification: the published per-profile artifact, its provenance binding, the A5/A6
//! policies, the qualification ladder and the `coverage-qualify` command.

pub mod a5_policy;
pub mod a6_policy;
pub mod args;
pub mod artifact;
pub mod command;
pub mod producer;
pub mod provenance;
pub mod report;
pub mod snapshot;

use artifact::{Artifact, Thresholds};

use crate::coverage::profile::Profile;
use crate::coverage::summary::{RawVerdict, Totals};

/// A policy's qualified verdict. INCOMPLETE is a run that did not finish (a `-1` receipt), never a
/// measurement below a floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Fail(String),
    Incomplete(String),
}

/// What a policy decided, with the recomputed raw measurement kept separate from the qualified
/// verdict. `measured` is `None` when the policy stopped before reading valid measurements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Qualification {
    pub measured: Option<(Totals, RawVerdict)>,
    pub verdict: Verdict,
}

impl Qualification {
    fn unmeasured(verdict: Verdict) -> Self {
        Self {
            measured: None,
            verdict,
        }
    }
}

fn fail(why: impl Into<String>) -> Verdict {
    Verdict::Fail(why.into())
}

/// Floors exactly as compiled; each budget either as compiled or absent (a legacy payload, which
/// gets no residue exception). A different budget is never trusted.
fn thresholds_match(artifact: &Artifact, profile: &Profile) -> Result<(), String> {
    let compiled = Thresholds::for_profile(profile);
    let found = &artifact.thresholds;
    let budget_ok =
        |found: Option<u64>, compiled: Option<u64>| found.is_none() || found == compiled;
    if found.min_lines != compiled.min_lines
        || found.min_branches != compiled.min_branches
        || !budget_ok(found.max_uncovered_lines, compiled.max_uncovered_lines)
        || !budget_ok(
            found.max_uncovered_branches,
            compiled.max_uncovered_branches,
        )
    {
        return Err(format!(
            "thresholds {found:?} do not match the compiled {compiled:?}"
        ));
    }
    Ok(())
}

fn totals(artifact: &Artifact) -> Result<Totals, String> {
    let m = &artifact.measurements;
    Totals::new(
        m.lines_covered,
        m.lines_total,
        m.branches_covered,
        m.branches_total,
    )
    .map_err(|error| format!("invalid measurements: {error}"))
}
