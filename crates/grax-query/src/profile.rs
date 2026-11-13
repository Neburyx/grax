//! `PROFILE`'s annotated plan document (`plan/4/phase-4-slices.md` slice 17c; ADR-064's "per-node
//! `{rows, work, time_coarse}`"). [`ProfiledNode`]/[`ProfiledPlanDocument`] mirror
//! [`crate::explain::PlanNode`]/[`crate::explain::PlanDocument`]'s shape exactly (same `id`/`name`/
//! `args`/`children`) with three counters merged in — the counters come from a
//! [`grax_traverse::CollectProfile`] populated by actually running the statement
//! ([`crate::execute_profile`]), not from a second, independent rendering pass.
//!
//! **Correlation, not re-derivation.** [`crate::explain::render_plan`] and the execution
//! [`crate::execute::Compiler`] both walk the *same* physical statement in the *same* pre-order (a
//! node's own id/group is reserved before recursing into its children — `Compiler::node_groups`'s
//! own doc). Because both walks visit nodes in lockstep, `render_plan`'s `PlanNode::id` (a dense,
//! per-statement pre-order counter starting at 0) can be used directly as an index into the
//! `Vec<Vec<OpId>>` groups [`crate::execute::execute_inner`] hands back. `annotate_node`'s lookup is
//! a checked `.get()`, not a panicking index — if the two walks were ever to drift apart (a future
//! bug, not something possible today), the drifted node would silently read as all-zeros rather than
//! panic, exactly like the already-documented "pure pass-through" case below; this doc previously
//! claimed the mismatch would panic, which was never what the code actually did.

use std::time::Duration;

use grax_traverse::{CollectProfile, OpId};

use crate::execute::ExecError;
use crate::explain::{PlanArg, PlanDocument, PlanNode};
use crate::statement::StatementModifier;

/// [`PlanNode`] plus this run's collected counters for it, recursively.
#[derive(Clone, Debug, PartialEq)]
pub struct ProfiledNode {
    pub id: usize,
    pub name: String,
    pub args: Vec<PlanArg>,
    /// Rows this node produced — the *outermost* operator in its group (see this module's top doc
    /// on why a group can hold more than one id: a residual check, a `DISTINCT` wrap, the
    /// write-clause `Eager` pair are all folded into the same `PlanNode` `render_plan` shows as one
    /// node). Taking the last-allocated id's row count (not a sum across the group) is what makes
    /// this the count that actually flows to this node's parent, matching `EXPLAIN`'s one-node-per-
    /// concept view rather than exposing each internal wrapping stage.
    pub rows: u64,
    /// Work units ("db-hits", ADR-064) charged against *any* id in this node's group, summed. Unlike
    /// `rows`/`time_coarse`, this is safe to sum: each `record_work` call site is a distinct,
    /// non-overlapping unit of work (an adjacency entry, an index candidate, a record fetch) — there
    /// is no nesting to double-count, unlike a `Timed` wrapper's inclusive elapsed span.
    pub work: u64,
    /// Coarse wall-clock time (ADR-064's observer-effect-honest framing — see
    /// [`grax_traverse::ProfileSink`]'s doc). Also taken from the group's last id: `Timed` measures
    /// *inclusively* (a wrapper's span already contains everything it wraps), so summing every id in
    /// the group would double-count the same span from the inside and the outside.
    pub time_coarse: Duration,
    pub children: Vec<ProfiledNode>,
}

/// [`PlanDocument`] with every segment's tree replaced by its [`ProfiledNode`] counterpart.
#[derive(Clone, Debug, PartialEq)]
pub struct ProfiledPlanDocument {
    pub modifier: Option<StatementModifier>,
    pub segments: Vec<ProfiledNode>,
}

/// Merge `collect`'s counters into `plan` using `groups` (see this module's top doc for why a plain
/// index lookup suffices). `groups.get(node.id)` is `None`/empty for a node whose compile step
/// allocated no id at all (e.g. an intermediate `WITH` projection that turned out to be a pure
/// pass-through, `Compiler::compile_projection`'s `if proj_items.is_empty()` case) — reported as all
/// zeros rather than panicking, since "this conceptual step did no work of its own" is exactly what
/// that means.
pub(crate) fn annotate(
    plan: &PlanDocument,
    groups: &[Vec<OpId>],
    collect: &CollectProfile,
) -> ProfiledPlanDocument {
    ProfiledPlanDocument {
        modifier: plan.modifier,
        segments: plan
            .segments
            .iter()
            .map(|n| annotate_node(n, groups, collect))
            .collect(),
    }
}

fn annotate_node(node: &PlanNode, groups: &[Vec<OpId>], collect: &CollectProfile) -> ProfiledNode {
    let ids: &[OpId] = groups.get(node.id).map(Vec::as_slice).unwrap_or(&[]);
    let (rows, time_coarse) = match ids.last() {
        Some(&id) => (collect.rows_for(id), collect.time_coarse_for(id)),
        None => (0, Duration::ZERO),
    };
    let work = ids.iter().map(|&id| collect.work_for(id)).sum();
    ProfiledNode {
        id: node.id,
        name: node.name.clone(),
        args: node.args.clone(),
        rows,
        work,
        time_coarse,
        children: node
            .children
            .iter()
            .map(|c| annotate_node(c, groups, collect))
            .collect(),
    }
}

/// The outcome of [`crate::execute_profile`] — ADR-064's three cases, made explicit rather than
/// forcing a caller to infer "was this profile complete?" from a `Result`'s shape.
#[derive(Debug)]
pub enum ProfileOutcome {
    /// The statement ran to completion; `plan` is the full, final annotated document.
    Complete {
        result: crate::execute::ResultSet,
        plan: ProfiledPlanDocument,
    },
    /// Execution tripped a resource contract (or any other execution-time error) after compiling
    /// successfully — ADR-064: "a run that trips the resource contract yields a partial profile +
    /// the error." `plan` reflects whatever rows/work/time every operator accumulated *before* the
    /// failure; nodes at or past the failure point simply read as their zero default.
    Partial {
        plan: ProfiledPlanDocument,
        error: ExecError,
    },
    /// No profile is available at all — the statement never reached a successfully-compiled operator
    /// tree (an unknown parameter, a DDL statement, an unsupported plan shape). Distinct from
    /// `Partial`, whose `plan` is always genuinely populated from a real compiled tree.
    Failed(ExecError),
}
