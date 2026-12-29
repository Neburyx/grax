//! Slice 7's optimizer rule: filter pushdown. The first entry
//! in what ADR-068 calls "an ordered pipeline of small,
//! individually-tested rules" — later slices (9, 10) add more
//! rules to this same module rather than growing one
//! monolithic `optimize()`.
//!
//! **What this rule does**: splits a [`crate::LogicalPlan::Selection`] sitting directly on top of
//! a [`crate::LogicalPlan::PatternScan`] into its top-level `AND` conjuncts, and relocates each
//! conjunct that references **exactly one** [`crate::Slot`] onto that slot's first
//! [`crate::LogicalScan`], or its [`crate::LogicalRelationship`] (as `pushed_where`). It is held
//! once however often the pattern names the slot, so readers collect a slot's conjuncts from all
//! its scans. A conjunct referencing zero or ≥2 slots can't be attached to a single
//! scan/relationship and stays behind in a (possibly smaller, or entirely removed) residual
//! `Selection`.
//!
//! **What it deliberately does not do**: push through anything other than a `Selection` directly
//! wrapping a `PatternScan` (a `WITH`'s own trailing `WHERE`, for instance, sits above a
//! `Projection`/`Aggregate` and is left untouched — pushing a post-projection filter back through
//! a projection boundary is a different, more advanced rewrite, out of this rule's stated scope);
//! it doesn't pick which scan becomes the seed or decide edge kind (`Expand` vs `ExpandInto`) —
//! that's slices 9/11's job on the *same* pattern graph this rule only annotates with residual
//! filters, never restructures.
//!
//! **Slice 9's rule: [`select_seed_and_order`].** Picks each connected component's seed(s) and a
//! deterministic greedy walk order (ADR-068), annotating [`crate::PatternGraphPlan::order`] —
//! still not a physical operator choice (slice 11). Unlike filter pushdown, this rule reads live
//! storage (`GraphStats`/`Index`) and is therefore the first **fallible** rule in this pipeline.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use grax_core::{LabelId, PropKeyId, Value};
use grax_index::{EstimateBasis, Index, IndexKey, Predicate, SelectedIndex};
use grax_storage::{order_key, Catalog, GraphStats, StorageError};

use crate::ast::{balanced_chain, case_parts, BinaryOp, Expr, ExprKind};
use crate::bind::{
    BoundLabel, BoundPropKey, BoundRelType, BoundValueAnchor, BoundValueAnchorSource, Slot,
};
use crate::execute::{planned_seek, PlannedSeek};
use crate::idlookup::id_start;
use crate::logical::{
    LogicalParsedStatement, LogicalPlan, LogicalQuery, LogicalStatement, PatternGraphPlan,
    PlanStep, SeedKind, SelectionState, Winner,
};
use crate::node_grouping::key_variable;
use crate::pattern::Direction;
use crate::slot_use::{slot_uses, SlotUse};
#[cfg(test)]
use crate::span::Span;

/// Runs filter pushdown over every segment of `stmt`'s query (a no-op for a DDL statement, which
/// has no plan tree). `scopes` supplies each segment's name→[`Slot`] map, in the same order as
/// [`LogicalQuery::segments`] — the one piece of binder output ([`crate::BoundSegment::scope`])
/// this rule needs and the plan tree itself doesn't carry (`crate::Expr` trees keep `Variable`
/// references as names, never rewritten to slots — see `crate::bind`'s own top doc).
pub fn push_down_filters(
    stmt: LogicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
) -> LogicalParsedStatement {
    let statement = match stmt.statement {
        LogicalStatement::Query(q) => {
            LogicalStatement::Query(Box::new(push_down_query(*q, scopes)))
        }
        other => other,
    };
    LogicalParsedStatement {
        modifier: stmt.modifier,
        statement,
        span: stmt.span,
    }
}

fn push_down_query(query: LogicalQuery, scopes: &[BTreeMap<String, Slot>]) -> LogicalQuery {
    assert_eq!(
        query.segments.len(),
        scopes.len(),
        "one scope per segment is required, in the same order as LogicalQuery::segments"
    );
    LogicalQuery {
        segments: query
            .segments
            .into_iter()
            .zip(scopes)
            .map(|(plan, scope)| push_down_plan(plan, scope))
            .collect(),
        span: query.span,
    }
}

/// Splits `predicate`'s conjuncts against `graph`'s own scans/relationships, pushing each
/// single-slot conjunct onto whichever `LogicalScan`/`LogicalRelationship` entry that slot belongs
/// to -- a harmless no-op if that slot has no entry in `graph` at all (e.g. a cross-`WITH`
/// `ApplySeek`'s own carried driving slot, which this segment's `graph` never scans in the first
/// place, so a conjunct about it simply has nowhere to attach and falls through to the residual).
/// Returns the residual predicate, if any conjunct found no home. Shared by
/// `LogicalPlan::PatternScan` and `LogicalPlan::ApplySeek` pushdown (`push_down_plan`'s own
/// `Selection` arm) so the splitting logic itself has exactly one implementation.
///
/// **Each conjunct is held once, on one of its slot's entries, and belongs to the slot, not to that
/// entry.** Every reader must collect over all of the slot's [`crate::LogicalScan`]s; one
/// entry's `pushed_where` alone says nothing. A relationship slot has exactly one
/// [`crate::LogicalRelationship`], so there the entry and the slot are the same.
fn push_conjuncts_into_graph(
    graph: &mut PatternGraphPlan,
    predicate: Expr,
    scope: &BTreeMap<String, Slot>,
) -> Option<Expr> {
    let mut residual = Vec::new();
    for conjunct in split_conjuncts(predicate) {
        let slots = referenced_slots(&conjunct, scope);
        if slots.len() == 1 {
            let slot = *slots.iter().next().expect("len == 1");
            // Once per node, however often the pattern names it: a copy on each occurrence would
            // make the plan, and the filtering of every row, grow with occurrences times conjuncts.
            if let Some(scan) = graph.scans.iter_mut().find(|scan| scan.slot == slot) {
                scan.pushed_where.push(conjunct);
                continue;
            }
            // A relationship variable is bound by one relationship only.
            if let Some(rel) = graph
                .relationships
                .iter_mut()
                .find(|rel| rel.slot == Some(slot))
            {
                rel.pushed_where.push(conjunct);
                continue;
            }
        }
        residual.push(conjunct);
    }
    combine_conjuncts(residual)
}

fn push_down_plan(plan: LogicalPlan, scope: &BTreeMap<String, Slot>) -> LogicalPlan {
    match plan {
        // Core-P6B sub-slice 4a: `ApplyUnwind`'s own `child` (when present) is always exactly the
        // trivial empty-`PatternScan` idiom -- a real same-segment pattern lives on
        // `PatternGraphPlan::driving`/`LogicalPlan::Unsupported`'s own `driving` field instead (see
        // `crate::logical::lower_segment`), threaded through *those* leaves' own bare passthrough
        // below, not through this variant. A bare passthrough here is therefore correct, not merely
        // convenient: there is nothing inside `child` pushdown could ever usefully reach. An outer
        // `Selection`'s own conjuncts are never pushed *into* the generator either way: this
        // function's own dispatch below only special-cases a bare `PatternScan` directly under a
        // `Selection`, so an `ApplyUnwind` there already falls to the `other` arm unchanged.
        LogicalPlan::PatternScan(_)
        | LogicalPlan::Unsupported { .. }
        | LogicalPlan::ApplySeek { .. }
        | LogicalPlan::ApplyUnwind { .. } => plan,
        LogicalPlan::Selection {
            input,
            predicate,
            span,
        } => {
            let input = push_down_plan(*input, scope);
            match input {
                LogicalPlan::PatternScan(mut graph) => {
                    let residual = push_conjuncts_into_graph(&mut graph, predicate, scope);
                    let base = LogicalPlan::PatternScan(graph);
                    match residual {
                        // The residual's own span (not the pre-split `span`, which would still
                        // cover text from conjuncts that got pushed away and no longer belong to
                        // this node's predicate at all) -- `combine_conjuncts` already derives it
                        // correctly from just the surviving conjuncts.
                        Some(predicate) => LogicalPlan::Selection {
                            input: Box::new(base),
                            span: predicate.span,
                            predicate,
                        },
                        None => base,
                    }
                }
                // Core-P6B sub-slice 3a, Story 5: an `ApplySeek` whose classification admitted a
                // `WHERE` (a pushed Eq/Prefix/Range bridge anchor, or an ordinary residual alongside one)
                // gets the identical splitting treatment a `PatternScan` already does -- the same
                // `push_conjuncts_into_graph` helper, so the splitting algorithm itself has exactly
                // one implementation regardless of which leaf variant carries the graph.
                LogicalPlan::ApplySeek {
                    mut graph,
                    driving_slot,
                    applied_slot,
                    value_anchors,
                    span: apply_span,
                } => {
                    let residual = push_conjuncts_into_graph(&mut graph, predicate, scope);
                    let base = LogicalPlan::ApplySeek {
                        graph,
                        driving_slot,
                        applied_slot,
                        value_anchors,
                        span: apply_span,
                    };
                    match residual {
                        Some(predicate) => LogicalPlan::Selection {
                            input: Box::new(base),
                            span: predicate.span,
                            predicate,
                        },
                        None => base,
                    }
                }
                other => LogicalPlan::Selection {
                    input: Box::new(other),
                    predicate,
                    span,
                },
            }
        }
        LogicalPlan::Projection {
            input,
            items,
            distinct,
            span,
        } => LogicalPlan::Projection {
            input: Box::new(push_down_plan(*input, scope)),
            items,
            distinct,
            span,
        },
        LogicalPlan::Aggregate {
            input,
            items,
            distinct,
            span,
        } => LogicalPlan::Aggregate {
            input: Box::new(push_down_plan(*input, scope)),
            items,
            distinct,
            span,
        },
        LogicalPlan::OrderBy { input, items, span } => LogicalPlan::OrderBy {
            input: Box::new(push_down_plan(*input, scope)),
            items,
            span,
        },
        LogicalPlan::Skip { input, expr, span } => LogicalPlan::Skip {
            input: Box::new(push_down_plan(*input, scope)),
            expr,
            span,
        },
        LogicalPlan::Limit { input, expr, span } => LogicalPlan::Limit {
            input: Box::new(push_down_plan(*input, scope)),
            expr,
            span,
        },
        LogicalPlan::Create { input, clause } => LogicalPlan::Create {
            input: Box::new(push_down_plan(*input, scope)),
            clause,
        },
        LogicalPlan::SetProp { input, clause } => LogicalPlan::SetProp {
            input: Box::new(push_down_plan(*input, scope)),
            clause,
        },
        LogicalPlan::Remove { input, clause } => LogicalPlan::Remove {
            input: Box::new(push_down_plan(*input, scope)),
            clause,
        },
        LogicalPlan::Delete { input, clause } => LogicalPlan::Delete {
            input: Box::new(push_down_plan(*input, scope)),
            clause,
        },
    }
}

/// Runs seed selection + expansion ordering (ADR-068) over every
/// segment of `stmt`'s query — a no-op for a DDL statement. `carried` supplies each segment's own
/// [`crate::BoundSegment::carried`] set, in the same order as [`LogicalQuery::segments`] — the one
/// piece of binder output this rule needs beyond the plan tree itself, exactly mirroring how
/// [`push_down_filters`] needs `scopes`. `stats`/`index` are read-product-scoped (slice 8;
/// `grax-index`'s `PropIndex`), so the whole rule is a pure function of one snapshot (ADR-068).
///
/// Run this **after** [`push_down_filters`] (the pipeline order is filter pushdown, then
/// seed selection and expansion order, then physical operator classification) — a scan's `pushed_where`/`prop_filters`
/// inform seed ranking, so pushdown should already have relocated what it can before this runs.
pub fn select_seed_and_order(
    stmt: LogicalParsedStatement,
    carried: &[BTreeSet<Slot>],
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<LogicalParsedStatement, StorageError> {
    select_seed_and_order_grouping(stmt, carried, &[], stats, catalog, index)
}

/// [`select_seed_and_order`] with each segment's names, which tell it where an aggregation groups
/// by node. Without them no start is chosen for the sake of a grouping.
pub(crate) fn select_seed_and_order_grouping(
    stmt: LogicalParsedStatement,
    carried: &[BTreeSet<Slot>],
    scopes: &[BTreeMap<String, Slot>],
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<LogicalParsedStatement, StorageError> {
    let statement = match stmt.statement {
        LogicalStatement::Query(q) => LogicalStatement::Query(Box::new(
            select_seed_and_order_query(*q, carried, scopes, stats, catalog, index)?,
        )),
        other => other,
    };
    Ok(LogicalParsedStatement {
        modifier: stmt.modifier,
        statement,
        span: stmt.span,
    })
}

fn select_seed_and_order_query(
    query: LogicalQuery,
    carried: &[BTreeSet<Slot>],
    scopes: &[BTreeMap<String, Slot>],
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<LogicalQuery, StorageError> {
    assert_eq!(
        query.segments.len(),
        carried.len(),
        "one carried-set per segment is required, in the same order as LogicalQuery::segments"
    );
    // From the last segment back: a `LIMIT` also stops the segments that feed it.
    let mut stops = vec![false; query.segments.len()];
    let mut from_above = false;
    for (plan, stop) in query.segments.iter().zip(&mut stops).rev() {
        from_above = stops_early(plan, from_above);
        *stop = from_above;
    }
    // A statement that writes is not grouped by node.
    let writes = query.segments.iter().any(LogicalPlan::writes);
    let segments = query
        .segments
        .into_iter()
        .zip(carried)
        .zip(stops)
        .enumerate()
        .scan(false, |after_write, (i, ((plan, c), stops_early))| {
            let after = *after_write;
            *after_write |= plan.writes();
            let grouping = scopes
                .get(i)
                .filter(|_| !writes)
                .and_then(|scope| grouping(&plan, scope));
            let part = Part {
                after_write: after,
                stops_early,
                grouping: grouping.as_ref(),
            };
            Some(if stops_early {
                let index = NoCounting(index);
                select_seed_and_order_plan(plan, c, part, stats, catalog, &index)
            } else {
                select_seed_and_order_plan(plan, c, part, stats, catalog, index)
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(LogicalQuery {
        segments,
        span: query.span,
    })
}

/// What the choice of order takes from the rest of the statement about one of its parts.
#[derive(Clone, Copy)]
struct Part<'a> {
    after_write: bool,
    stops_early: bool,
    grouping: Option<&'a Grouping>,
}

fn select_seed_and_order_plan(
    plan: LogicalPlan,
    carried: &BTreeSet<Slot>,
    part: Part,
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<LogicalPlan, StorageError> {
    Ok(match plan {
        LogicalPlan::PatternScan(mut graph) => {
            compute_order(&mut graph, carried, part, stats, catalog, index)?;
            LogicalPlan::PatternScan(graph)
        }
        // Bind time already decided this part needs no seed/order computation at all — running
        // `compute_order` (fallible storage reads) here would be needless and would let a stats
        // hiccup surface the wrong error for a statement already bound to an error plan.
        LogicalPlan::Unsupported { .. } => plan,
        // Core-P6B sub-slice 1c: `ApplySeek`'s two anchors already had their own seed *scan* shape
        // chosen by `classify_uncorrelated_literal_bridge`/physical lowering's own `lower_seed_scan`
        // reuse -- there is no `compute_order`/`Ranked` seed *order* selection for it to run here at
        // all, same reasoning as `Unsupported` above. Core-P6B sub-slice 3a Story 5 resolves each
        // scanned slot's pushed/inline seek *candidate*, so a pushed
        // Eq/Prefix/Range source (which needs a `Catalog`-aware lookup `lower_seed_scan`'s `NotRun`
        // fallback cannot perform) can be promoted to a real index seek -- `populate_applyseek_selection`
        // does exactly that, independently per slot, with no cross-slot ranking and no `SeedKind` of
        // its own (`cap.a3.index_seek.inline_literal_equality`,
        // `cap.a3.index_seek.parameterized`, `cap.a3.index_seek.pushed_where`, and
        // `cap.a3.index_seek.range_prefix`).
        LogicalPlan::ApplySeek {
            mut graph,
            driving_slot,
            applied_slot,
            value_anchors,
            span,
        } => {
            if value_anchors.is_empty() {
                populate_applyseek_selection(&mut graph, catalog, index)?;
            } else {
                populate_value_anchor_selection(
                    &mut graph,
                    &value_anchors,
                    carried,
                    part.after_write,
                    stats,
                    catalog,
                    index,
                )?;
            }
            LogicalPlan::ApplySeek {
                graph,
                driving_slot,
                applied_slot,
                value_anchors,
                span,
            }
        }
        // Core-P6B sub-slice 4a: `ApplyUnwind`'s own `child` is always trivial (see
        // `push_down_plan`'s identical note) -- nothing here needs `compute_order`. A real
        // same-segment pattern's own `PatternScan(mut graph)` arm above already threads
        // `graph.driving` through unexamined (reassigning only `graph.order`, leaving every other
        // field -- `driving` included -- untouched), so that pattern's own seed/order selection
        // still runs correctly without this arm needing to know about it at all.
        LogicalPlan::ApplyUnwind { .. } => plan,
        LogicalPlan::Selection {
            input,
            predicate,
            span,
        } => LogicalPlan::Selection {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            predicate,
            span,
        },
        LogicalPlan::Projection {
            input,
            items,
            distinct,
            span,
        } => LogicalPlan::Projection {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            items,
            distinct,
            span,
        },
        LogicalPlan::Aggregate {
            input,
            items,
            distinct,
            span,
        } => LogicalPlan::Aggregate {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            items,
            distinct,
            span,
        },
        LogicalPlan::OrderBy { input, items, span } => LogicalPlan::OrderBy {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            items,
            span,
        },
        LogicalPlan::Skip { input, expr, span } => LogicalPlan::Skip {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            expr,
            span,
        },
        LogicalPlan::Limit { input, expr, span } => LogicalPlan::Limit {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            expr,
            span,
        },
        LogicalPlan::Create { input, clause } => LogicalPlan::Create {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            clause,
        },
        LogicalPlan::SetProp { input, clause } => LogicalPlan::SetProp {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            clause,
        },
        LogicalPlan::Remove { input, clause } => LogicalPlan::Remove {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            clause,
        },
        LogicalPlan::Delete { input, clause } => LogicalPlan::Delete {
            input: Box::new(select_seed_and_order_plan(
                *input, carried, part, stats, catalog, index,
            )?),
            clause,
        },
    })
}

/// Whether a `LIMIT` above the pattern of `plan` can end it before its last row. `from_above` says
/// the same of the segments that read this one's rows.
fn stops_early(plan: &LogicalPlan, from_above: bool) -> bool {
    match plan {
        LogicalPlan::Limit { input, .. } => stops_early(input, true),
        // These read all their input before the first row, or all of it for the last one.
        LogicalPlan::OrderBy { input, .. } | LogicalPlan::Aggregate { input, .. } => {
            stops_early(input, false)
        }
        // A write reads all its input before it changes anything.
        LogicalPlan::Create { input, .. }
        | LogicalPlan::SetProp { input, .. }
        | LogicalPlan::Remove { input, .. }
        | LogicalPlan::Delete { input, .. } => stops_early(input, false),
        // `DISTINCT` passes each new row on at once.
        LogicalPlan::Projection { input, .. }
        | LogicalPlan::Selection { input, .. }
        | LogicalPlan::Skip { input, .. } => stops_early(input, from_above),
        // Reads all its input first.
        LogicalPlan::ApplySeek { .. } => false,
        LogicalPlan::PatternScan(_)
        | LogicalPlan::Unsupported { .. }
        | LogicalPlan::ApplyUnwind { .. } => from_above,
    }
}

/// `after_write` says that an earlier part of the statement writes. Such a part gets no
/// `Build`/`Probe` pair: a build set is read while the statement compiles, before any write has run.
///
/// Computes the seed(s) + walk order for one segment's whole pattern graph, one connected
/// component at a time (a component that touches no carried variable and isn't reachable from one
/// that does is only possible when the whole graph is disconnected from the carried scope, which
/// the binder's own connectivity check, ADR-066, already rejects before this rule ever runs — every
/// component here is legitimately either carried-anchored or, for a leading/carried-free part, the
/// pattern's one and only component). Core-P6B ADR-082's axis-A/axis-B independent-anchor
/// components (Slice 1 sub-slice 1b) never reach this function at all: `bind.rs::resolve_connectivity`
/// intercepts them at bind time and `crate::logical::lower_segment` lowers such a part directly to
/// the `LogicalPlan::Unsupported` leaf instead of `PatternScan`, so this function's own
/// carried-or-sole-component invariant remains true for every graph it actually sees.
fn compute_order(
    graph: &mut PatternGraphPlan,
    carried: &BTreeSet<Slot>,
    part: Part,
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<(), StorageError> {
    let Part {
        after_write,
        stops_early,
        grouping,
    } = part;
    if graph.scans.is_empty() {
        graph.order = Vec::new();
        graph.selection = SelectionState::Ran(BTreeMap::new());
        return Ok(());
    }

    let mut distinct_slots: Vec<Slot> = graph.scans.iter().map(|s| s.slot).collect();
    distinct_slots.sort();
    distinct_slots.dedup();

    // Undirected adjacency (direction doesn't matter for component/order discovery, only for the
    // physical classification slice 11 does later): slot -> incident relationship indices.
    let mut adjacency: BTreeMap<Slot, Vec<usize>> = BTreeMap::new();
    for &s in &distinct_slots {
        adjacency.entry(s).or_default();
    }
    for (i, rel) in graph.relationships.iter().enumerate() {
        adjacency.entry(rel.from).or_default().push(i);
        adjacency.entry(rel.to).or_default().push(i);
    }

    let mut visited: BTreeSet<Slot> = BTreeSet::new();
    let mut steps = Vec::new();
    let mut selection: BTreeMap<Slot, Winner> = BTreeMap::new();

    for &start in &distinct_slots {
        if visited.contains(&start) {
            continue;
        }

        // Discover this component's node/edge membership via BFS.
        let mut component: BTreeSet<Slot> = BTreeSet::new();
        let mut component_edges: BTreeSet<usize> = BTreeSet::new();
        let mut queue = VecDeque::from([start]);
        component.insert(start);
        while let Some(cur) = queue.pop_front() {
            for &rel_idx in &adjacency[&cur] {
                component_edges.insert(rel_idx);
                let rel = &graph.relationships[rel_idx];
                let other = if rel.from == cur { rel.to } else { rel.from };
                if component.insert(other) {
                    queue.push_back(other);
                }
            }
        }
        visited.extend(&component);
        let single: Vec<usize> = component_edges.iter().copied().take(2).collect();

        // Seed(s): every carried slot touching this component is a free, pre-bound anchor (no
        // ranking, no scan); a component touching none is genuinely fresh and gets either one
        // ranked seed, or — ADR-067/slice 10 — an anchor *pair* when at least two candidates both
        // qualify for the index-seek tier (see `select_multi_anchor_pair`).
        // `bound`: every slot the walk considers resolvable *for scheduling purposes* (Close
        // eligibility) -- includes a `SeedKind::Build` anchor, which is never actually scanned.
        // `driveable`: the strict subset that is *physically* bound at this point in a real
        // operator tree (has a concrete value some operator already produced) -- excludes a
        // `Build` anchor until its own eventual closing hop runs. A fresh `Expand` needs a genuine
        // value to expand *from*, so it may only be scheduled off a `driveable` endpoint; an edge
        // touching only a `Build` anchor (with its other endpoint still fresh) must wait until that
        // other endpoint becomes driveable via some other path -- physical lowering (slice 11)
        // relies on this: it drives every `Close` from whichever side isn't the `Build` anchor, but
        // has no swap of its own for a plain `Expand`, so scheduling one off a `Build` anchor would
        // ask a later stage to expand from a slot nothing ever bound.
        let mut bound: BTreeSet<Slot> = BTreeSet::new();
        let mut driveable: BTreeSet<Slot> = BTreeSet::new();
        let carried_here: Vec<Slot> = component
            .iter()
            .copied()
            .filter(|s| carried.contains(s))
            .collect();
        if carried_here.is_empty() {
            let mut ranked = Vec::with_capacity(component.len());
            let mut winners: HashMap<Slot, Winner> = HashMap::new();
            for &s in &component {
                let (rank, winner) = seed_rank(graph, s, stats, catalog, index)?;
                if let Some(w) = winner {
                    winners.insert(s, w);
                }
                ranked.push((rank, s));
            }
            let pair = select_multi_anchor_pair(&ranked).filter(|_| !after_write);
            // A lookup by id beats every other start of a connected pattern, but for an index
            // seek known to return few rows.
            let by_id = id_start(graph)
                .filter(|_| component.len() == distinct_slots.len())
                .filter(|_| {
                    let best = || ranked.iter().min().map(|&(_, slot)| slot);
                    let start = pair.map(|(_, probe)| probe).or_else(best);
                    let seek = start.and_then(|slot| winners.get(&slot));
                    !seek.is_some_and(|seek| returns_few_rows(seek, index))
                });
            if let Some(slot) = by_id {
                steps.push(PlanStep::Seed {
                    slot,
                    kind: SeedKind::ById,
                });
                bound.insert(slot);
                driveable.insert(slot);
            } else if let Some((build, probe)) = pair {
                steps.push(PlanStep::Seed {
                    slot: build,
                    kind: SeedKind::Build,
                });
                steps.push(PlanStep::Seed {
                    slot: probe,
                    kind: SeedKind::Probe,
                });
                bound.insert(build);
                bound.insert(probe);
                driveable.insert(probe);
                if let Some(w) = winners.remove(&build) {
                    selection.insert(build, w);
                }
                if let Some(w) = winners.remove(&probe) {
                    selection.insert(probe, w);
                }
            } else {
                let (rank, mut seed) = ranked
                    .into_iter()
                    .min()
                    .expect("component is non-empty by construction");
                // Only one relationship between two nodes, both found by scanning.
                if let (2, [rel_index]) = (component.len(), single.as_slice()) {
                    if rank.0 > 0 && !after_write && !stops_early {
                        let grouping = grouping.filter(|g| g.key == seed);
                        seed =
                            other_start(graph, seed, *rel_index, grouping, stats)?.unwrap_or(seed);
                    }
                }
                steps.push(PlanStep::Seed {
                    slot: seed,
                    kind: SeedKind::Ranked,
                });
                bound.insert(seed);
                driveable.insert(seed);
                if let Some(w) = winners.remove(&seed) {
                    selection.insert(seed, w);
                }
            }
        } else {
            for s in carried_here {
                steps.push(PlanStep::Seed {
                    slot: s,
                    kind: SeedKind::Carried,
                });
                bound.insert(s);
                driveable.insert(s);
            }
        }

        walk_edges(
            graph,
            &adjacency,
            component_edges,
            &mut bound,
            &mut driveable,
            &mut steps,
            stats,
        )?;
    }

    graph.order = steps;
    graph.selection = SelectionState::Ran(selection);
    Ok(())
}

/// An index seek known to return at most this many rows keeps its start from a lookup by id.
const ID_LOOKUP_KEPT_SEEK_MAX_ROWS: u64 = 16;

/// Whether the seek is for an equality or a short list, and is known to return few rows. A range
/// or a prefix is never known to.
fn returns_few_rows(seek: &Winner, index: &impl Index) -> bool {
    let SeekSource::Conjuncts(atoms) = &seek.seek;
    let no_values = HashMap::new();
    let values = index.values().unwrap_or(&no_values);
    let few = |rows: &u64| *rows <= ID_LOOKUP_KEPT_SEEK_MAX_ROWS;
    let at_most = |value: Option<&Value>| match value {
        Some(value) if !can_equal(value) => Some(0),
        value => index.rows_at_most(seek.key, value).filter(few),
    };
    let mut equalities = atoms.iter().filter_map(|atom| match atom {
        SeekAtom::Eq(source) => Some(source),
        _ => None,
    });
    // With an equality the seek is for it, whatever else is said of the property.
    if let Some(first) = equalities.next() {
        return std::iter::once(first)
            .chain(equalities)
            .any(|source| at_most(known(source, values)).is_some());
    }
    atoms.iter().any(|atom| {
        let SeekAtom::In(list) = atom else {
            return false;
        };
        let short = list
            .values(values)
            .filter(|items| items.len() as u64 <= ID_LOOKUP_KEPT_SEEK_MAX_ROWS);
        short.is_some_and(|items| {
            let mut rows = sought_keys(items.iter())
                .into_iter()
                .map(|item| at_most(Some(item)));
            rows.try_fold(0, |sum: u64, rows| Some(sum + rows?).filter(few))
                .is_some()
        })
    })
}

/// An aggregation that can group by the node `key`, and how much it reads of each node.
struct Grouping {
    key: Slot,
    uses: BTreeMap<Slot, SlotUse>,
}

/// The grouping by node of a segment's aggregation over its pattern, if it has one.
fn grouping(plan: &LogicalPlan, scope: &BTreeMap<String, Slot>) -> Option<Grouping> {
    match plan {
        LogicalPlan::Aggregate { input, items, .. } => {
            let (input, residual) = match input.as_ref() {
                LogicalPlan::Selection {
                    input, predicate, ..
                } => (input.as_ref(), Some(predicate)),
                other => (other, None),
            };
            let LogicalPlan::PatternScan(graph) = input else {
                return None;
            };
            let name = key_variable(items)?;
            let key = *scope.get(name)?;
            let uses = slot_uses(graph, residual, items, scope, Some(name));
            (uses.get(&key) == Some(&SlotUse::KeyOnly)).then_some(Grouping { key, uses })
        }
        LogicalPlan::Selection { input, .. }
        | LogicalPlan::Projection { input, .. }
        | LogicalPlan::OrderBy { input, .. }
        | LogicalPlan::Skip { input, .. }
        | LogicalPlan::Limit { input, .. } => grouping(input, scope),
        _ => None,
    }
}

/// The cost of one row, in units of about 0.1 µs: a node scanned, a node scanned and its record
/// read, and a relationship followed with the node at its far end read by key.
const SCAN_COST: f64 = 3.0;
const FILTERED_SCAN_COST: f64 = 12.0;
const FOLLOW_COST: f64 = 18.0;

/// The prices under a grouping by node, in the same units, measured on 650,000 titles: a node
/// scanned in one pass over the records, a relationship followed with the far node's label tested
/// in the bitmap, and a record read by key where a row needs one of the far node.
/// The bitmap is taken to be there; where its memory is refused, each test reads the record.
const GROUPED_SCAN_COST: f64 = 2.0;
const FOLLOW_ID_COST: f64 = 1.5;
const FAR_READ_COST: f64 = 5.5;

/// A label's bitmap is built once this share of the label's count has been looked up.
const BITMAP_AFTER: f64 = 0.1;

/// How many nodes of a label have their degrees read to count its relationships.
const DEGREE_SAMPLE: usize = 1000;

/// Today's start is sampled only if, counting every relationship of the type, it costs at least this
/// much for each node the sample would read. Under it the query takes some milliseconds at most, and
/// the sample would be a noticeable part of them.
const SAMPLE_WORTH: f64 = 100.0;

/// The share of rows a filter is taken to keep, there being no statistics on property values.
/// `None` for any other expression: it might raise an error, so must not meet more rows.
fn kept_share(expr: &Expr) -> Option<f64> {
    let constant = |value| value_source_candidate(value).is_some();
    if let Some((_, value)) = match_pushed_equality(expr) {
        return constant(value).then_some(0.1);
    }
    if let Some((_, value)) = match_pushed_prefix(expr) {
        return constant(value).then_some(0.3);
    }
    if let Some((_, value, _)) = match_pushed_range(expr) {
        return constant(value).then_some(0.3);
    }
    match &expr.kind {
        ExprKind::IsNull { expr, negated } => {
            direct_property(expr).map(|_| if *negated { 0.9 } else { 1.0 })
        }
        _ => None,
    }
}

/// The share of its labels' nodes the node at `slot` keeps, and whether it has a filter at all.
fn node_share(graph: &PatternGraphPlan, slot: Slot) -> Option<(f64, bool)> {
    let mut share = 1.0;
    let mut filtered = false;
    for scan in graph.scans.iter().filter(|scan| scan.slot == slot) {
        for (_, value) in &scan.prop_filters {
            value_source_candidate(value)?;
            share *= 0.1;
            filtered = true;
        }
        for expr in &scan.pushed_where {
            share *= kept_share(expr)?;
            filtered = true;
        }
    }
    Some((share, filtered))
}

/// The other end of the pattern's one relationship, when starting there costs less than half of
/// starting at `seed`, the end with fewer nodes. That takes a filter on the other end, or a
/// `grouping` by the `seed` node, whose record is then read once a group.
fn other_start(
    graph: &PatternGraphPlan,
    seed: Slot,
    rel_index: usize,
    grouping: Option<&Grouping>,
    stats: &impl GraphStats,
) -> Result<Option<Slot>, StorageError> {
    let rel = &graph.relationships[rel_index];
    let other = if rel.from == seed { rel.to } else { rel.from };
    let safe_relationship = rel
        .prop_filters
        .iter()
        .all(|(_, value)| value_source_candidate(value).is_some())
        && rel.pushed_where.iter().all(|e| kept_share(e).is_some());
    // A pattern with an unknown name matches nothing, and nothing is read for it.
    if other == seed || rel.var_length.is_some() || !safe_relationship || graph.has_unknown_name() {
        return Ok(None);
    }
    let (Some((seed_share, seed_filtered)), Some((other_share, _))) =
        (node_share(graph, seed), node_share(graph, other))
    else {
        return Ok(None);
    };
    // Without a filter at the other end or a grouping there is nothing to weigh.
    if other_share >= 1.0 && grouping.is_none() {
        return Ok(None);
    }

    let ty = match rel.rel_type {
        BoundRelType::Known(id) => Some(id),
        BoundRelType::Any => None,
        BoundRelType::Unknown(_) => return Ok(None),
    };
    let (dirs, both): (&[u8], f64) = match rel.direction {
        Direction::Either => (&[0, 1], 2.0),
        Direction::Outgoing if rel.from == seed => (&[0], 1.0),
        Direction::Incoming if rel.to == seed => (&[0], 1.0),
        Direction::Outgoing | Direction::Incoming => (&[1], 1.0),
    };
    let all = match ty {
        Some(ty) => stats.reltype_count(ty)? as f64,
        None => stats.avg_degree(None)? * stats.node_count()? as f64,
    };

    // The label scanned for an end, with its size.
    let scanned = |slot| -> Result<(Option<LabelId>, u64), StorageError> {
        Ok(
            match take_scanned_label(&mut slot_known_labels(graph, slot)) {
                Some(label) => (Some(label), stats.label_cardinality(label)?),
                None => (None, stats.node_count()?),
            },
        )
    };
    let (seed_label, seed_nodes) = scanned(seed)?;
    let (other_label, other_nodes) = scanned(other)?;
    // A grouping moves the start only from a label small enough to have its relationships counted
    // whole: a sample can miss by any amount how few of the type are its own. Nor over an
    // undirected relationship, where one inside the label is counted twice and hides two others.
    let grouping = grouping.filter(|_| {
        seed_label.is_some()
            && seed_nodes <= DEGREE_SAMPLE as u64
            && rel.direction != Direction::Either
    });
    if other_share >= 1.0 && grouping.is_none() {
        return Ok(None);
    }
    // What one relationship costs from each end.
    let (seed_follow, other_follow) = match grouping {
        None => (FOLLOW_COST, FOLLOW_COST),
        Some(grouping) => {
            // Under its threshold the bitmap is not there, and the label test reads the record.
            let id = |label: Option<LabelId>, nodes: u64, rows: f64| {
                if label.is_some() && rows < BITMAP_AFTER * nodes as f64 {
                    FOLLOW_ID_COST + FAR_READ_COST
                } else {
                    FOLLOW_ID_COST
                }
            };
            let seed_follow = if grouping.uses.get(&other) == Some(&SlotUse::ReadPerRow) {
                FOLLOW_ID_COST + FAR_READ_COST
            } else {
                id(other_label, other_nodes, all)
            };
            (seed_follow, id(seed_label, seed_nodes, all * other_share))
        }
    };
    let cost = |nodes: u64, share: f64, filtered: bool, relationships: f64, follow: f64| {
        let scan = match grouping {
            Some(_) => GROUPED_SCAN_COST,
            None if filtered => FILTERED_SCAN_COST,
            None => SCAN_COST,
        };
        nodes as f64 * scan + relationships * share * follow
    };
    // The relationships that do not reach the seed's label are not in its bitmap, so their far
    // node is read. `held` is the label's own.
    let misses = |held: f64| match grouping {
        Some(_) if other_follow < FAR_READ_COST => (all - held).max(0.0) * other_share,
        _ => 0.0,
    };
    let other_cost = |held| {
        cost(other_nodes, other_share, true, all, other_follow) + misses(held) * FAR_READ_COST
    };
    let seed_cost = |relationships| {
        cost(
            seed_nodes,
            seed_share,
            seed_filtered,
            relationships,
            seed_follow,
        )
    };
    let moves = |relationships| 2.0 * other_cost(relationships) < seed_cost(relationships);
    let most = all * both;
    if !moves(most) {
        return Ok(None);
    }
    // `all` is every relationship of the type. A small label may hold few of them, so count.
    let held = match seed_label {
        Some(label) => {
            let reads = seed_nodes.min(DEGREE_SAMPLE as u64) as f64;
            if seed_cost(most) < SAMPLE_WORTH * reads {
                return Ok(None);
            }
            let (found, looked) = stats.label_degrees(label, ty, dirs, DEGREE_SAMPLE)?;
            let scale = seed_nodes as f64 / looked.max(1) as f64;
            (found as f64 * scale).min(most)
        }
        None => most,
    };
    Ok(moves(held).then_some(other))
}

/// Greedy walk over one component: repeatedly schedules the lowest-ranked ([`edge_rank`]) edge not
/// yet scheduled among those with an end in `driveable` — not just in `bound`, since a `Build` anchor
/// has no value until a hop from a driveable end closes on it. It closes when both its ends are in
/// `bound`, and expands otherwise.
///
/// An edge's rank changes only when one of its ends joins `bound` or `driveable`, so only that
/// slot's edges are ranked again: the walk's work follows the number of edges, not its square.
fn walk_edges(
    graph: &PatternGraphPlan,
    adjacency: &BTreeMap<Slot, Vec<usize>>,
    mut remaining: BTreeSet<usize>,
    bound: &mut BTreeSet<Slot>,
    driveable: &mut BTreeSet<Slot>,
    steps: &mut Vec<PlanStep>,
    stats: &impl GraphStats,
) -> Result<(), StorageError> {
    // The eligible edges by rank, and each one's current rank, to replace it.
    let mut eligible = BTreeSet::new();
    let mut ranks = HashMap::new();
    let mut changed: Vec<usize> = remaining.iter().copied().collect();
    while !remaining.is_empty() {
        for rel_index in changed.drain(..) {
            let rel = &graph.relationships[rel_index];
            if !remaining.contains(&rel_index)
                || !(driveable.contains(&rel.from) || driveable.contains(&rel.to))
            {
                continue;
            }
            let rank = edge_rank(graph, rel_index, bound, stats)?;
            if let Some(old) = ranks.insert(rel_index, rank) {
                eligible.remove(&old);
            }
            eligible.insert(rank);
        }
        let (.., best) = eligible.pop_first().expect(
            "a connected component always has an edge eligible off the current driveable \
             frontier or ready to close, as long as edges remain",
        );
        remaining.remove(&best);
        let rel = &graph.relationships[best];
        if bound.contains(&rel.from) && bound.contains(&rel.to) {
            steps.push(PlanStep::Close { rel_index: best });
        } else {
            steps.push(PlanStep::Expand { rel_index: best });
        }
        // After a `Close` this is what makes a `Build` anchor driveable.
        for slot in [rel.from, rel.to] {
            let newly_bound = bound.insert(slot);
            let newly_driveable = driveable.insert(slot);
            if newly_bound || newly_driveable {
                changed.extend_from_slice(&adjacency[&slot]);
            }
        }
    }
    Ok(())
}

/// Core-P6B sub-slice 3a, Story 5: populates `graph.selection` for an `ApplySeek`'s own carried
/// `PatternGraphPlan` -- each slot the graph actually scans (its `driving_slot`/`applied_slot`
/// occurrence, when locally present) gets its own independently-best pushed/inline seek
/// candidate, exactly as `seed_rank` computes for an ordinary fresh seed, but with **no cross-slot
/// ranking or comparison** and **no `PlanStep`/`SeedKind` of its own**:
/// `classify_uncorrelated_literal_bridge` already fixed which slot drives and which is applied: this
/// only lets physical lowering's `lower_seed_scan` (shared, unmodified, with every ordinary seed)
/// consume a genuine `Catalog`-aware winner for a pushed equality, prefix, or range, instead of falling back to the
/// inline-only, `Catalog`-free `index_seek_candidate` under
/// `cap.a3.index_seek.inline_literal_equality`, `cap.a3.index_seek.parameterized`,
/// `cap.a3.index_seek.pushed_where`, and `cap.a3.index_seek.range_prefix`.
fn populate_applyseek_selection(
    graph: &mut PatternGraphPlan,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<(), StorageError> {
    let mut slots: Vec<Slot> = graph.scans.iter().map(|s| s.slot).collect();
    slots.sort();
    slots.dedup();
    let mut selection: BTreeMap<Slot, Winner> = BTreeMap::new();
    for slot in slots {
        if let Some((selected, seek, estimate)) = seek_candidate(graph, slot, catalog, index)? {
            selection.insert(
                slot,
                Winner {
                    key: selected.key,
                    selected,
                    seek,
                    estimate,
                },
            );
        }
    }
    graph.selection = SelectionState::Ran(selection);
    Ok(())
}

fn populate_value_anchor_selection(
    graph: &mut PatternGraphPlan,
    anchors: &[BoundValueAnchor],
    carried: &BTreeSet<Slot>,
    after_write: bool,
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<(), StorageError> {
    let mut distinct_slots: Vec<Slot> = graph.scans.iter().map(|scan| scan.slot).collect();
    distinct_slots.sort();
    distinct_slots.dedup();

    let mut adjacency: BTreeMap<Slot, Vec<usize>> = BTreeMap::new();
    for &slot in &distinct_slots {
        adjacency.entry(slot).or_default();
    }
    for (rel_index, rel) in graph.relationships.iter().enumerate() {
        adjacency.entry(rel.from).or_default().push(rel_index);
        adjacency.entry(rel.to).or_default().push(rel_index);
    }

    let mut visited: BTreeSet<Slot> = BTreeSet::new();
    let mut components = Vec::new();
    for start in distinct_slots {
        if visited.contains(&start) {
            continue;
        }
        let mut component = BTreeSet::from([start]);
        let mut component_edges = BTreeSet::new();
        let mut queue = VecDeque::from([start]);
        while let Some(slot) = queue.pop_front() {
            for &rel_index in &adjacency[&slot] {
                component_edges.insert(rel_index);
                let rel = &graph.relationships[rel_index];
                let other = if rel.from == slot { rel.to } else { rel.from };
                if component.insert(other) {
                    queue.push_back(other);
                }
            }
        }
        visited.extend(&component);
        components.push((component, component_edges));
    }
    components.sort_by_key(|(component, _)| {
        let correlated = anchors
            .iter()
            .any(|anchor| component.contains(&anchor.target_slot));
        (
            correlated,
            anchors
                .iter()
                .position(|anchor| component.contains(&anchor.target_slot))
                .unwrap_or(usize::MAX),
            component.iter().next().copied(),
        )
    });

    let mut steps = Vec::new();
    let mut selection = BTreeMap::new();
    for (component, component_edges) in components {
        let mut bound = BTreeSet::new();
        let mut driveable = BTreeSet::new();
        let carried_here: Vec<Slot> = component
            .iter()
            .copied()
            .filter(|slot| carried.contains(slot))
            .collect();
        let component_facts: Vec<(usize, &BoundValueAnchor)> = anchors
            .iter()
            .enumerate()
            .filter(|(_, anchor)| component.contains(&anchor.target_slot))
            .collect();
        if carried_here.is_empty() && component_facts.is_empty() {
            let mut ranked = Vec::with_capacity(component.len());
            let mut winners = BTreeMap::new();
            for &slot in &component {
                let (rank, winner) = seed_rank(graph, slot, stats, catalog, index)?;
                if let Some(winner) = winner {
                    winners.insert(slot, winner);
                }
                ranked.push((rank, slot));
            }
            match select_multi_anchor_pair(&ranked).filter(|_| !after_write) {
                Some((build, probe)) => {
                    steps.push(PlanStep::Seed {
                        slot: build,
                        kind: SeedKind::Build,
                    });
                    steps.push(PlanStep::Seed {
                        slot: probe,
                        kind: SeedKind::Probe,
                    });
                    bound.insert(build);
                    bound.insert(probe);
                    driveable.insert(probe);
                    if let Some(winner) = winners.remove(&build) {
                        selection.insert(build, winner);
                    }
                    if let Some(winner) = winners.remove(&probe) {
                        selection.insert(probe, winner);
                    }
                }
                None => {
                    let (_, seed) = ranked
                        .into_iter()
                        .min()
                        .expect("component is non-empty by construction");
                    steps.push(PlanStep::Seed {
                        slot: seed,
                        kind: SeedKind::Ranked,
                    });
                    bound.insert(seed);
                    driveable.insert(seed);
                    if let Some(winner) = winners.remove(&seed) {
                        selection.insert(seed, winner);
                    }
                }
            }
        } else if carried_here.is_empty() {
            let fallback = component_facts
                .iter()
                .map(|(_, anchor)| anchor.target_slot)
                .min()
                .expect("each fresh admitted R23 component has a binder value-anchor fact");

            let mut groups: Vec<(Slot, AtomGroup)> = Vec::new();
            for (position, anchor) in component_facts {
                let group = groups
                    .iter_mut()
                    .find(|(slot, group)| {
                        *slot == anchor.target_slot && group.pid == anchor.target_property
                    })
                    .map(|(_, group)| group);
                let group = match group {
                    Some(group) => group,
                    None => {
                        groups.push((
                            anchor.target_slot,
                            AtomGroup {
                                pid: anchor.target_property,
                                eq_position: None,
                                in_position: None,
                                prefix_position: None,
                                range_position: None,
                                eq_atoms: Vec::new(),
                                in_atoms: Vec::new(),
                                prefix_atoms: Vec::new(),
                                range_atoms: Vec::new(),
                                list: None,
                            },
                        ));
                        &mut groups.last_mut().expect("group was just appended").1
                    }
                };
                group.eq_position.get_or_insert(position);
                group
                    .eq_atoms
                    .push(SeekAtom::Eq(ValueSource::Correlated(anchor.source.clone())));
            }

            let mut best: Option<(CandidateRank, Slot, SelectedIndex, SeekSource)> = None;
            for (slot, group) in &groups {
                let mut group_best = None;
                rank_group_against_labels(
                    &sorted_deduped_labels(graph, *slot),
                    group,
                    index,
                    &mut group_best,
                );
                if let Some((rank, selected, seek)) = group_best {
                    let replace = best.as_ref().is_none_or(|(best_rank, best_slot, ..)| {
                        (rank, *slot) < (*best_rank, *best_slot)
                    });
                    if replace {
                        best = Some((rank, *slot, selected, seek));
                    }
                }
            }
            let seed = if let Some((rank, slot, selected, seek)) = best {
                selection.insert(
                    slot,
                    Winner {
                        key: selected.key,
                        selected,
                        seek,
                        estimate: rank.0,
                    },
                );
                slot
            } else {
                fallback
            };
            steps.push(PlanStep::Seed {
                slot: seed,
                kind: SeedKind::ValueAnchored,
            });
            bound.insert(seed);
            driveable.insert(seed);
        } else {
            for slot in carried_here {
                steps.push(PlanStep::Seed {
                    slot,
                    kind: SeedKind::Carried,
                });
                bound.insert(slot);
                driveable.insert(slot);
            }
        }

        walk_edges(
            graph,
            &adjacency,
            component_edges,
            &mut bound,
            &mut driveable,
            &mut steps,
            stats,
        )?;
    }
    graph.order = steps;
    graph.selection = SelectionState::Ran(selection);
    Ok(())
}

/// Runs a deliberately **naive** seed-selection + expansion-ordering rule — the "optimizer off" half
/// of slice 19's `optimizer_preserves_results` differential (there is no existing flag/bypass to
/// disable [`select_seed_and_order`], so this is a second, cost-blind rule alternative producing the
/// same [`PatternGraphPlan::order`] shape, not a "skip planning" toggle — [`crate::lower_physical`]
/// has no code path for an empty `order`).
///
/// Same shape/signature contract as [`select_seed_and_order`] (one `carried` set per segment, same
/// order as [`LogicalQuery::segments`]) but **infallible and reads no storage**: it never calls
/// [`GraphStats`]/[`Index`] at all, because every one of its choices is a fixed, deterministic
/// structural rule instead of a cardinality estimate — a fresh component's seed is always its
/// *smallest* [`Slot`] (no `seed_rank`/ADR-067 multi-anchor pairing), and the expansion walk always
/// schedules the lowest-`rel_index` edge among whatever is currently eligible (a closing edge and a
/// fresh one are treated identically — closing-first is ADR-068's *efficiency* heuristic, not a
/// correctness requirement, since executing dependency-respecting joins in any valid order yields
/// the same final rows, only at a different cost). The "eligible" dependency check itself (an edge
/// needs a driveable endpoint before it can be scheduled) is kept as-is — that part is structural,
/// not a cost decision, and dropping it would produce a plan [`crate::lower_physical`] cannot lower
/// (a fresh `Expand` with no bound value to expand from).
///
/// ADR-068's own contract ("a bad order is only slower, never wrong") is exactly what
/// `optimizer_preserves_results` exists to hold this rule accountable to: this rule is expected to
/// produce a *worse* plan, never a *different-results* one.
pub fn select_naive_seed_and_order(
    stmt: LogicalParsedStatement,
    carried: &[BTreeSet<Slot>],
) -> LogicalParsedStatement {
    let statement = match stmt.statement {
        LogicalStatement::Query(q) => {
            LogicalStatement::Query(Box::new(select_naive_seed_and_order_query(*q, carried)))
        }
        other => other,
    };
    LogicalParsedStatement {
        modifier: stmt.modifier,
        statement,
        span: stmt.span,
    }
}

fn select_naive_seed_and_order_query(
    query: LogicalQuery,
    carried: &[BTreeSet<Slot>],
) -> LogicalQuery {
    assert_eq!(
        query.segments.len(),
        carried.len(),
        "one carried-set per segment is required, in the same order as LogicalQuery::segments"
    );
    LogicalQuery {
        segments: query
            .segments
            .into_iter()
            .zip(carried)
            .map(|(plan, c)| select_naive_seed_and_order_plan(plan, c))
            .collect(),
        span: query.span,
    }
}

fn select_naive_seed_and_order_plan(plan: LogicalPlan, carried: &BTreeSet<Slot>) -> LogicalPlan {
    match plan {
        LogicalPlan::PatternScan(mut graph) => {
            graph.order = compute_naive_order(&graph, carried);
            LogicalPlan::PatternScan(graph)
        }
        LogicalPlan::Unsupported { .. } => plan,
        LogicalPlan::ApplySeek { .. } => plan,
        // Core-P6B sub-slice 4a: same reasoning as `select_seed_and_order_plan`'s own arm.
        LogicalPlan::ApplyUnwind { .. } => plan,
        LogicalPlan::Selection {
            input,
            predicate,
            span,
        } => LogicalPlan::Selection {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            predicate,
            span,
        },
        LogicalPlan::Projection {
            input,
            items,
            distinct,
            span,
        } => LogicalPlan::Projection {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            items,
            distinct,
            span,
        },
        LogicalPlan::Aggregate {
            input,
            items,
            distinct,
            span,
        } => LogicalPlan::Aggregate {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            items,
            distinct,
            span,
        },
        LogicalPlan::OrderBy { input, items, span } => LogicalPlan::OrderBy {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            items,
            span,
        },
        LogicalPlan::Skip { input, expr, span } => LogicalPlan::Skip {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            expr,
            span,
        },
        LogicalPlan::Limit { input, expr, span } => LogicalPlan::Limit {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            expr,
            span,
        },
        LogicalPlan::Create { input, clause } => LogicalPlan::Create {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            clause,
        },
        LogicalPlan::SetProp { input, clause } => LogicalPlan::SetProp {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            clause,
        },
        LogicalPlan::Remove { input, clause } => LogicalPlan::Remove {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            clause,
        },
        LogicalPlan::Delete { input, clause } => LogicalPlan::Delete {
            input: Box::new(select_naive_seed_and_order_plan(*input, carried)),
            clause,
        },
    }
}

/// [`compute_order`]'s cost-blind sibling — see [`select_naive_seed_and_order`]'s doc.
fn compute_naive_order(graph: &PatternGraphPlan, carried: &BTreeSet<Slot>) -> Vec<PlanStep> {
    if graph.scans.is_empty() {
        return Vec::new();
    }

    let mut distinct_slots: Vec<Slot> = graph.scans.iter().map(|s| s.slot).collect();
    distinct_slots.sort();
    distinct_slots.dedup();

    let mut adjacency: BTreeMap<Slot, Vec<usize>> = BTreeMap::new();
    for &s in &distinct_slots {
        adjacency.entry(s).or_default();
    }
    for (i, rel) in graph.relationships.iter().enumerate() {
        adjacency.entry(rel.from).or_default().push(i);
        adjacency.entry(rel.to).or_default().push(i);
    }

    let mut visited: BTreeSet<Slot> = BTreeSet::new();
    let mut steps = Vec::new();

    for &start in &distinct_slots {
        if visited.contains(&start) {
            continue;
        }

        let mut component: BTreeSet<Slot> = BTreeSet::new();
        let mut component_edges: BTreeSet<usize> = BTreeSet::new();
        let mut queue = VecDeque::from([start]);
        component.insert(start);
        while let Some(cur) = queue.pop_front() {
            for &rel_idx in &adjacency[&cur] {
                component_edges.insert(rel_idx);
                let rel = &graph.relationships[rel_idx];
                let other = if rel.from == cur { rel.to } else { rel.from };
                if component.insert(other) {
                    queue.push_back(other);
                }
            }
        }
        visited.extend(&component);

        let mut bound: BTreeSet<Slot> = BTreeSet::new();
        let mut driveable: BTreeSet<Slot> = BTreeSet::new();
        let carried_here: Vec<Slot> = component
            .iter()
            .copied()
            .filter(|s| carried.contains(s))
            .collect();
        if carried_here.is_empty() {
            // Naive seed: always the component's smallest slot — no cardinality lookup, no
            // multi-anchor pairing.
            let seed = *component.iter().next().expect("component is non-empty");
            steps.push(PlanStep::Seed {
                slot: seed,
                kind: SeedKind::Ranked,
            });
            bound.insert(seed);
            driveable.insert(seed);
        } else {
            for s in carried_here {
                steps.push(PlanStep::Seed {
                    slot: s,
                    kind: SeedKind::Carried,
                });
                bound.insert(s);
                driveable.insert(s);
            }
        }

        // Naive walk: lowest rel_index among whatever is currently eligible, close and fresh
        // treated identically (see this rule's own doc on why that's still always correct).
        let mut remaining = component_edges;
        while !remaining.is_empty() {
            let best = *remaining
                .iter()
                .find(|&&rel_idx| {
                    let rel = &graph.relationships[rel_idx];
                    let both_bound = bound.contains(&rel.from) && bound.contains(&rel.to);
                    let expand_eligible =
                        driveable.contains(&rel.from) || driveable.contains(&rel.to);
                    both_bound || expand_eligible
                })
                .expect(
                    "a connected component always has an edge eligible off the current \
                     driveable frontier or ready to close, as long as edges remain",
                );
            remaining.remove(&best);
            let rel = &graph.relationships[best];
            if bound.contains(&rel.from) && bound.contains(&rel.to) {
                steps.push(PlanStep::Close { rel_index: best });
                driveable.insert(rel.from);
                driveable.insert(rel.to);
            } else {
                steps.push(PlanStep::Expand { rel_index: best });
                bound.insert(rel.from);
                bound.insert(rel.to);
                driveable.insert(rel.from);
                driveable.insert(rel.to);
            }
        }
    }

    steps
}

/// ADR-067's multi-anchor decision: from a fresh component's already-computed `seed_rank` results,
/// pick the two candidates with the lowest ranking tuples *among those that qualify for the
/// index-seek tier* (tier `0` — see [`seed_rank`]) and returns them as `(build, probe)`, `build`
/// being the lower (cheaper) of the two. Returns `None` when fewer than two candidates qualify,
/// meaning this component gets slice 9's original single-seed treatment instead. A third (or
/// later) qualifying candidate, if any, is not anchored — ADR-067's v1 design admits pairs only
/// ("two selective endpoints"). `ranked`'s *incoming* order is just ascending `Slot` (an artifact of
/// the caller's `BTreeSet<Slot>` iteration, not a rank-tuple sort), so determinism among ≥3 tier-0
/// candidates comes entirely from this function's own explicit `tier_zero.sort()` below — not from
/// any pre-sortedness of the input — and since `seed_rank`'s tuple always ends in the candidate's
/// own `slot.0`, no two candidates can ever tie, making that sort a genuine total order.
/// Tier / estimate-or-cardinality / `slot.0` — `seed_rank`'s total order (see its own doc).
type SeedRank = (u8, u64, usize);

fn select_multi_anchor_pair(ranked: &[(SeedRank, Slot)]) -> Option<(Slot, Slot)> {
    let mut tier_zero: Vec<&(SeedRank, Slot)> =
        ranked.iter().filter(|(rank, _)| rank.0 == 0).collect();
    if tier_zero.len() < 2 {
        return None;
    }
    tier_zero.sort();
    Some((tier_zero[0].1, tier_zero[1].1))
}

/// Takes out of `labels` the one a label scan reads; the others are checked on each node.
pub(crate) fn take_scanned_label(labels: &mut Vec<LabelId>) -> Option<LabelId> {
    labels.sort();
    (!labels.is_empty()).then(|| labels.remove(0))
}

/// Every `Known` label on any [`LogicalScan`] occurrence of `slot` (a repeated/cyclic pattern
/// variable can have more than one occurrence — see [`crate::PlanStep::Seed`]'s own doc). `Unknown`
/// labels are skipped here, not treated as "no label" — [`PatternGraphPlan::has_unknown_name`] is
/// the check that catches those (a name the catalog has never interned can't match anything that
/// exists; physical lowering, not this ranking helper, is responsible for short-circuiting that
/// case to a provably-empty plan instead of silently falling back to an unrestricted scan).
pub(crate) fn slot_known_labels(graph: &PatternGraphPlan, slot: Slot) -> Vec<LabelId> {
    graph
        .scans
        .iter()
        .filter(|s| s.slot == slot)
        .flat_map(|s| &s.labels)
        .filter_map(|l| match l {
            BoundLabel::Known(id) => Some(*id),
            BoundLabel::Unknown(_) => None,
        })
        .collect()
}

/// A promoted equality's deferred value source. Literal and parameter variants resolve before an
/// ordinary seek cursor opens; the correlated variant is consumed only by R23's per-row
/// `ApplySeek` callback.
#[derive(Clone, Debug)]
pub enum ValueSource {
    /// A plan-time-known literal — resolvable with no execution-context lookup at all.
    Literal(Value),
    /// A statement parameter, named without its leading `$`. Resolved to a concrete `Value` exactly
    /// once, at execution start, before any cursor opens (`crate::execute::resolve_seek_source`) —
    /// never once per row, which would collapse this tier into the correlated one.
    Parameter(String),
    /// An equality value read from the current `ApplySeek` driving row.
    Correlated(BoundValueAnchorSource),
}

/// One deferred seek conjunct over a plan-, statement-, or row-resolved value source.
#[derive(Clone, Debug)]
pub enum SeekAtom {
    Eq(ValueSource),
    Prefix(ValueSource),
    Lower { value: ValueSource, inclusive: bool },
    Upper { value: ValueSource, inclusive: bool },
    In(ListSource),
}

/// The list of an `IN`: one value that is the list, or a written list item by item.
#[derive(Clone, Debug)]
pub enum ListSource {
    Whole(ValueSource),
    Items(Vec<ValueSource>),
}

impl ListSource {
    /// Whether the two are the same list whatever the parameters hold.
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        let same = |a: &ValueSource, b: &ValueSource| match (a, b) {
            (ValueSource::Literal(a), ValueSource::Literal(b)) => {
                grax_core::cmp::total_cmp(a, b).is_eq()
            }
            (ValueSource::Parameter(a), ValueSource::Parameter(b)) => a == b,
            _ => false,
        };
        match (self, other) {
            (Self::Whole(a), Self::Whole(b)) => same(a, b),
            (Self::Items(a), Self::Items(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
            }
            _ => false,
        }
    }

    /// The list's length, when `params` or the statement tells it.
    fn len(&self, params: &HashMap<String, Value>) -> Option<usize> {
        match self {
            Self::Items(items) => Some(items.len()),
            Self::Whole(ValueSource::Literal(Value::List(items))) => Some(items.len()),
            Self::Whole(ValueSource::Parameter(name)) => match params.get(name)? {
                Value::List(items) => Some(items.len()),
                _ => Some(0),
            },
            Self::Whole(_) => None,
        }
    }

    /// The list under `params`, borrowed; `None` when a value is not known. What is not a list
    /// holds of nothing, so it reads as an empty one.
    pub(crate) fn values<'a>(&'a self, params: &'a HashMap<String, Value>) -> Option<Items<'a>> {
        let written = |items| Items::Written { items, params };
        match self {
            Self::Items(items) => items
                .iter()
                .all(|source| known(source, params).is_some())
                .then(|| written(items)),
            Self::Whole(source) => Some(Items::Whole(match known(source, params)? {
                Value::List(items) => items,
                _ => &[],
            })),
        }
    }
}

pub(crate) fn known<'a>(
    source: &'a ValueSource,
    params: &'a HashMap<String, Value>,
) -> Option<&'a Value> {
    match source {
        ValueSource::Literal(value) => Some(value),
        ValueSource::Parameter(name) => params.get(name),
        ValueSource::Correlated(_) => None,
    }
}

/// The values of a list whose values are all known.
#[derive(Clone, Copy)]
pub(crate) enum Items<'a> {
    Whole(&'a [Value]),
    Written {
        items: &'a [ValueSource],
        params: &'a HashMap<String, Value>,
    },
}

/// The longest list that is sought; a longer one is left to the filter.
pub(crate) const MAX_SOUGHT_ITEMS: usize = 100_000;

impl<'a> Items<'a> {
    pub(crate) fn len(self) -> usize {
        match self {
            Self::Whole(items) => items.len(),
            Self::Written { items, .. } => items.len(),
        }
    }

    pub(crate) fn iter(self) -> impl ExactSizeIterator<Item = &'a Value> {
        (0..self.len()).map(move |i| match self {
            Self::Whole(items) => &items[i],
            Self::Written { items, params } => {
                known(&items[i], params).expect("checked when the list was read")
            }
        })
    }

    /// Whether the index can serve the list: not too long, and no list or map in it.
    pub(crate) fn seekable(self) -> bool {
        self.len() <= MAX_SOUGHT_ITEMS
            && !self
                .iter()
                .any(|item| matches!(item, Value::List(_) | Value::Map(_)))
    }
}

/// Whether a property can be found equal to `value`.
pub(crate) fn can_equal(value: &Value) -> bool {
    !matches!(value, Value::Null) && !matches!(value, Value::Float(number) if number.is_nan())
}

pub(crate) fn list_source(expr: &Expr) -> Option<ListSource> {
    if let ExprKind::ListLiteral(items) = &expr.kind {
        return items
            .iter()
            .map(|item| value_source_candidate(item).map(Candidate::into_value_source))
            .collect::<Option<_>>()
            .map(ListSource::Items);
    }
    value_source_candidate(expr).map(|whole| ListSource::Whole(whole.into_value_source()))
}

/// Recognizes `n.key IN list`, with the raw property name and the list's expression.
pub(crate) fn match_pushed_in(expr: &Expr) -> Option<(&str, &Expr)> {
    let ExprKind::InList { expr, list } = &expr.kind else {
        return None;
    };
    let ExprKind::PropertyAccess(base, name) = &expr.kind else {
        return None;
    };
    matches!(base.kind, ExprKind::Variable(_)).then_some((name.as_str(), list))
}

/// The deferred seek source a physical seek node carries in place of an already-resolved
/// `grax_index::Predicate` (ADR-080/085). All atoms target one `(slot, IndexKey)` and remain ordered
/// canonically by family, then by their stable structural representation.
#[derive(Clone, Debug)]
pub enum SeekSource {
    Conjuncts(Vec<SeekAtom>),
}

/// A property-equality candidate's value source, before it is matched against labels/estimated —
/// shared by [`index_seek_candidate`] (inline-only, catalog-free) and [`seek_candidate`] (inline +
/// pushed, `Catalog`-aware); only *how* each finds the raw conjunct differs, not how a found one is
/// ranked (`cap.a3.index_seek.inline_literal_equality`, `cap.a3.index_seek.parameterized`, and
/// `cap.a3.index_seek.pushed_where`).
#[derive(Clone, Copy)]
pub(crate) enum Candidate<'e> {
    Literal(&'e Value),
    Parameter(&'e str),
}

impl Candidate<'_> {
    pub(crate) fn into_value_source(self) -> ValueSource {
        match self {
            Self::Literal(value) => ValueSource::Literal(value.clone()),
            Self::Parameter(name) => ValueSource::Parameter(name.to_string()),
        }
    }
}

pub(crate) fn value_source_candidate(expr: &Expr) -> Option<Candidate<'_>> {
    match &expr.kind {
        ExprKind::Literal(value) => Some(Candidate::Literal(value)),
        ExprKind::Parameter(name) => Some(Candidate::Parameter(name)),
        _ => None,
    }
}

fn sorted_deduped_labels(graph: &PatternGraphPlan, slot: Slot) -> Vec<LabelId> {
    let mut l = slot_known_labels(graph, slot);
    l.sort();
    l.dedup();
    l
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CandidateFamily {
    Eq,
    In,
    Prefix,
    Range,
}

type CandidateRank = (u64, CandidateFamily, usize, LabelId);
type RankedCandidate = (CandidateRank, SelectedIndex, SeekSource);

/// Every admitted conjunct for one property before the slot's labels turn it into a concrete
/// [`IndexKey`]. Families retain independent earliest positions for ranking; stored sources are
/// canonically sorted after grouping so reordered equivalent conjunctions render identically.
#[derive(Debug)]
struct AtomGroup {
    pid: PropKeyId,
    eq_position: Option<usize>,
    in_position: Option<usize>,
    prefix_position: Option<usize>,
    range_position: Option<usize>,
    eq_atoms: Vec<SeekAtom>,
    in_atoms: Vec<SeekAtom>,
    prefix_atoms: Vec<SeekAtom>,
    range_atoms: Vec<SeekAtom>,
    list: Option<ListPrice>,
}

impl AtomGroup {
    fn source(&self) -> SeekSource {
        let mut eq_atoms = self.eq_atoms.clone();
        let mut in_atoms = self.in_atoms.clone();
        let mut prefix_atoms = self.prefix_atoms.clone();
        let mut range_atoms = self.range_atoms.clone();
        let canonical_atom_key = |atom: &SeekAtom| format!("{atom:?}");
        eq_atoms.sort_by_key(&canonical_atom_key);
        in_atoms.sort_by_key(&canonical_atom_key);
        prefix_atoms.sort_by_key(&canonical_atom_key);
        range_atoms.sort_by_key(canonical_atom_key);
        eq_atoms.extend(in_atoms);
        eq_atoms.extend(prefix_atoms);
        eq_atoms.extend(range_atoms);
        SeekSource::Conjuncts(eq_atoms)
    }
}

fn push_atom_group(
    groups: &mut Vec<AtomGroup>,
    pid: PropKeyId,
    position: usize,
    family: CandidateFamily,
    atom: SeekAtom,
) {
    let group_index = groups.iter().position(|group| group.pid == pid);
    let group = match group_index {
        Some(index) => &mut groups[index],
        None => {
            groups.push(AtomGroup {
                pid,
                eq_position: None,
                in_position: None,
                prefix_position: None,
                range_position: None,
                eq_atoms: Vec::new(),
                in_atoms: Vec::new(),
                prefix_atoms: Vec::new(),
                range_atoms: Vec::new(),
                list: None,
            });
            groups.last_mut().expect("the group was just appended")
        }
    };
    match family {
        CandidateFamily::Eq => {
            group.eq_position.get_or_insert(position);
            group.eq_atoms.push(atom);
        }
        CandidateFamily::In => {
            group.in_position.get_or_insert(position);
            group.in_atoms.push(atom);
        }
        CandidateFamily::Prefix => {
            group.prefix_position.get_or_insert(position);
            group.prefix_atoms.push(atom);
        }
        CandidateFamily::Range => {
            group.range_position.get_or_insert(position);
            group.range_atoms.push(atom);
        }
    }
}

fn family_position(group: &AtomGroup, family: CandidateFamily) -> Option<usize> {
    match family {
        CandidateFamily::Eq => group.eq_position,
        CandidateFamily::In => group.in_position,
        CandidateFamily::Prefix => group.prefix_position,
        CandidateFamily::Range => group.range_position,
    }
}

fn governing_family(group: &AtomGroup) -> CandidateFamily {
    if group.eq_position.is_some() {
        CandidateFamily::Eq
    } else if group.in_position.is_some() {
        CandidateFamily::In
    } else if group.prefix_position.is_some() {
        CandidateFamily::Prefix
    } else {
        debug_assert!(group.range_position.is_some());
        CandidateFamily::Range
    }
}

fn family_estimate(
    group: &AtomGroup,
    family: CandidateFamily,
    key: IndexKey,
    index: &impl Index,
) -> Option<u64> {
    match family {
        CandidateFamily::Eq => match group.eq_atoms.first() {
            Some(SeekAtom::Eq(ValueSource::Literal(value))) => {
                index.cardinality(key, EstimateBasis::Concrete(&Predicate::Eq(value.clone())))
            }
            Some(SeekAtom::Eq(ValueSource::Parameter(_))) => {
                index.cardinality(key, EstimateBasis::Equality)
            }
            Some(SeekAtom::Eq(ValueSource::Correlated(_))) => {
                index.cardinality(key, EstimateBasis::Equality)
            }
            _ => unreachable!("a present equality family starts with an equality atom"),
        },
        CandidateFamily::In => list_estimate(
            group.list.as_ref().expect("priced with the lists"),
            key,
            index,
        ),
        CandidateFamily::Prefix => index.cardinality(key, EstimateBasis::Prefix),
        CandidateFamily::Range => index.cardinality(key, EstimateBasis::Range),
    }
}

/// The values whose stored counts make the estimate of a longer list.
const COUNTED_VALUES: usize = 1000;
/// The length taken for a list that is not known.
const UNKNOWN_LIST_LEN: usize = 100;

/// What the planner holds of the list a property is sought by.
#[derive(Debug)]
enum ListPrice {
    Unknown(usize),
    /// Values spread over the distinct ones in order, and how many those are. One that no index
    /// can hold is `None`: it is not copied.
    Known {
        sample: Vec<Option<Value>>,
        distinct: u64,
    },
}

impl ListPrice {
    fn of(list: &ListSource, params: &HashMap<String, Value>) -> Self {
        let Some(items) = list.values(params) else {
            return Self::Unknown(list.len(params).unwrap_or(UNKNOWN_LIST_LEN));
        };
        let sought = sought_keys(items.iter());
        let counted = sought.len().min(COUNTED_VALUES);
        Self::Known {
            sample: (0..counted)
                .map(|i| sought[i * sought.len() / counted])
                .map(|value| fits_an_index(value).then(|| value.clone()))
                .collect(),
            distinct: sought.len() as u64,
        }
    }
}

/// The values of a list that a seek looks up, each key once: `1` and `1.0` are one key.
fn sought_keys<'a>(items: impl Iterator<Item = &'a Value>) -> Vec<&'a Value> {
    let mut sought: Vec<&Value> = items.filter(|item| can_equal(item)).collect();
    sought.sort_unstable_by(|a, b| grax_core::cmp::total_cmp(a, b));
    sought.dedup_by(|a, b| grax_core::cmp::total_cmp(a, b).is_eq());
    sought
}

fn fits_an_index(value: &Value) -> bool {
    match value {
        // The key is the text, a tag and a terminator.
        Value::Str(text) => text.len() + 3 <= order_key::MAX_INDEX_KEY_BYTES,
        Value::Bytes(_) => false,
        _ => true,
    }
}

/// The entries a seek for a list would read: the stored counts of its values, or of values spread
/// over them, scaled to all. A value costs one seek even when nothing has it.
fn list_estimate(price: &ListPrice, key: IndexKey, index: &impl Index) -> Option<u64> {
    let average = index.cardinality(key, EstimateBasis::Equality)?;
    Some(match price {
        ListPrice::Unknown(len) => average.saturating_mul(*len as u64),
        ListPrice::Known { sample, .. } if sample.is_empty() => 0,
        ListPrice::Known { sample, distinct } => {
            let sum: u64 = sample
                .iter()
                .map(|value| {
                    value
                        .as_ref()
                        .and_then(|value| index.hits(key, &Predicate::Eq(value.clone()), u64::MAX))
                        .unwrap_or(0)
                        .max(1)
                })
                .sum();
            sum.saturating_mul(*distinct) / sample.len() as u64
        }
    })
}

/// Leaves a property sought either by one list or by its other filters. A list the index cannot
/// serve is left to the filter; an equality wins over any list; beside a range or a prefix, the
/// one that would read less wins.
fn choose_lists(labels: &[LabelId], groups: &mut Vec<AtomGroup>, index: &impl Index) {
    let no_values = HashMap::new();
    let params = index.values().unwrap_or(&no_values);
    for group in groups.iter_mut() {
        if group.in_atoms.is_empty() {
            continue;
        }
        let atoms = std::mem::take(&mut group.in_atoms);
        // With no index to seek in, the list is not looked at.
        let selected = labels
            .iter()
            .map(|&label| IndexKey {
                label,
                prop: group.pid,
            })
            .find_map(|key| index.selected_index(key));
        if selected.is_some() && group.eq_position.is_none() {
            group.in_atoms = seekable_lists(atoms, params);
        }
        let Some(SeekAtom::In(list)) = group.in_atoms.first() else {
            group.in_position = None;
            continue;
        };
        let price = ListPrice::of(list, params);
        let has_rest = group.prefix_position.or(group.range_position).is_some();
        if let Some(selected) = selected.filter(|_| has_rest) {
            if list_wins(group, &price, selected, params, index) {
                group.prefix_atoms.clear();
                group.range_atoms.clear();
                group.prefix_position = None;
                group.range_position = None;
            } else {
                group.in_atoms.clear();
                group.in_position = None;
                continue;
            }
        }
        group.list = Some(price);
    }
    groups.retain(|group| {
        group
            .eq_position
            .or(group.in_position)
            .or(group.prefix_position)
            .or(group.range_position)
            .is_some()
    });
}

/// The lists of one property that can be sought: once their values are all known, only the one
/// execution takes, which is the shortest.
fn seekable_lists(mut atoms: Vec<SeekAtom>, params: &HashMap<String, Value>) -> Vec<SeekAtom> {
    let values = |atom: &SeekAtom| match atom {
        SeekAtom::In(list) => list
            .values(params)
            .map(|items| (items.seekable(), items.len())),
        _ => unreachable!("only IN atoms are grouped as lists"),
    };
    atoms.retain(|atom| values(atom).is_none_or(|(seekable, _)| seekable));
    atoms.sort_by_key(|atom| format!("{atom:?}"));
    if atoms.iter().all(|atom| values(atom).is_some()) {
        let shortest = atoms
            .iter()
            .enumerate()
            .min_by_key(|(_, atom)| values(atom).map(|(_, len)| len))
            .map(|(at, _)| at);
        if let Some(shortest) = shortest {
            return vec![atoms.swap_remove(shortest)];
        }
    }
    atoms
}

fn list_wins(
    group: &AtomGroup,
    price: &ListPrice,
    selected: SelectedIndex,
    params: &HashMap<String, Value>,
    index: &impl Index,
) -> bool {
    let Some(list) = list_estimate(price, selected.key, index) else {
        return true;
    };
    let mut rest = group.prefix_atoms.clone();
    rest.extend(group.range_atoms.iter().cloned());
    let family = if group.prefix_atoms.is_empty() {
        EstimateBasis::Range
    } else {
        EstimateBasis::Prefix
    };
    match planned_seek(&SeekSource::Conjuncts(rest), params, selected) {
        Some(PlannedSeek::Empty) => return false,
        Some(PlannedSeek::Scan) => return true,
        // Counted no further than the list: fewer entries than that, and the rest wins.
        Some(PlannedSeek::Seek(predicate)) => {
            if index.hits(selected.key, &predicate, list).is_some() {
                return false;
            }
        }
        Some(PlannedSeek::Each) | None => {}
    }
    index
        .cardinality(selected.key, family)
        .is_none_or(|rest| list < rest)
}

/// Ranks one complete key group under its highest-precedence present family. The persisted source
/// still includes every family so execution can fold contradictions before applying precedence.
fn rank_group_against_labels(
    labels: &[LabelId],
    group: &AtomGroup,
    index: &impl Index,
    best: &mut Option<RankedCandidate>,
) {
    let family = governing_family(group);
    let position = family_position(group, family).expect("the governing family is present");
    for &lid in labels {
        let key = IndexKey {
            label: lid,
            prop: group.pid,
        };
        let Some(selected) = index.selected_index(key) else {
            continue;
        };
        let Some(estimate) = family_estimate(group, family, key, index) else {
            continue;
        };
        let rank = (estimate, family, position, lid);
        if best
            .as_ref()
            .is_none_or(|(best_rank, ..)| rank < *best_rank)
        {
            *best = Some((rank, selected, group.source()));
        }
    }
}

/// Enumerates every current inline pattern-property equality candidate for `slot` — every
/// deterministic scan occurrence × `prop_filters` entry with a `Known` property key and either a
/// literal or a statement-parameter value ([`LogicalScan::prop_filters`]), crossed with every one of
/// `slot`'s `Known` labels for which an `Online` `(label, prop)` index exists — and selects the one
/// with the lowest cardinality estimate, tie-broken by a stable property-occurrence position (the
/// order candidates are discovered in, independent of which label pairs with them) and then by the
/// lowest `LabelId`: a total, deterministic order (ADR-068). A candidate whose index is not `Online`,
/// or whose cardinality estimate is unavailable, is discarded during enumeration rather than
/// selected and only later found uncosted.
///
/// Only the *inline pattern-property* map is considered — a `WHERE`-pushed equality conjunct already
/// relocated into [`LogicalScan::pushed_where`] is a raw [`Expr`] with an unresolved property *name*,
/// and turning that back into a [`grax_index::IndexKey`] needs a `Catalog` this rule doesn't take.
/// `crate::physical`'s naive-planner fallback path uses exactly this catalog-free function, for
/// exactly that reason (`crate::physical::lower_physical` must itself stay `Catalog`-free) — the
/// cost-based path's own, wider `seek_candidate` (below) is a distinct function, not a superset call
/// path this one delegates to, precisely so this one never gains a fallible `Catalog` dependency.
pub(crate) fn index_seek_candidate(
    graph: &PatternGraphPlan,
    slot: Slot,
    index: &impl Index,
) -> Option<(SelectedIndex, SeekSource, u64)> {
    let labels = sorted_deduped_labels(graph, slot);
    let mut position: usize = 0;
    let mut groups = Vec::new();
    for scan in graph.scans.iter().filter(|s| s.slot == slot) {
        for (key, expr) in &scan.prop_filters {
            let BoundPropKey::Known(pid) = key else {
                continue;
            };
            let Some(candidate) = value_source_candidate(expr) else {
                continue;
            };
            let this_position = position;
            position += 1;
            push_atom_group(
                &mut groups,
                *pid,
                this_position,
                CandidateFamily::Eq,
                SeekAtom::Eq(candidate.into_value_source()),
            );
        }
    }
    let mut best = None;
    for group in &groups {
        rank_group_against_labels(&labels, group, index, &mut best);
    }
    best.map(|((estimate, _, _, _), selected, seek)| (selected, seek, estimate))
}

/// Recognizes `n.key = value` or `value = n.key` — both operand orders (ADR-085's own vocabulary
/// note for range operators applies identically here: matching only property-on-the-left would
/// silently miss half of ordinary query text). Returns the raw, unresolved property name and the
/// other side's expression. Only a direct `PropertyAccess` rooted at a bare `Variable` qualifies; a
/// conjunct is only ever pushed to a scan's `pushed_where` when it references exactly one slot
/// (`push_down_plan`'s own precondition), so any `PropertyAccess` found inside it is necessarily
/// rooted at *that* scan's own slot — no separate variable-identity check is needed here.
pub(crate) fn match_pushed_equality(expr: &Expr) -> Option<(&str, &Expr)> {
    let ExprKind::Binary {
        op: BinaryOp::Eq,
        lhs,
        rhs,
    } = &expr.kind
    else {
        return None;
    };
    if let ExprKind::PropertyAccess(base, prop_name) = &lhs.kind {
        if matches!(base.kind, ExprKind::Variable(_)) {
            return Some((prop_name.as_str(), rhs));
        }
    }
    if let ExprKind::PropertyAccess(base, prop_name) = &rhs.kind {
        if matches!(base.kind, ExprKind::Variable(_)) {
            return Some((prop_name.as_str(), lhs));
        }
    }
    None
}

/// Recognizes the only indexable string-test orientation: `n.key STARTS WITH value`. The property
/// must be a direct access rooted at a variable; unlike equality, this operator is not reversible.
pub(crate) fn match_pushed_prefix(expr: &Expr) -> Option<(&str, &Expr)> {
    let ExprKind::Binary {
        op: BinaryOp::StartsWith,
        lhs,
        rhs,
    } = &expr.kind
    else {
        return None;
    };
    let ExprKind::PropertyAccess(base, prop_name) = &lhs.kind else {
        return None;
    };
    matches!(base.kind, ExprKind::Variable(_)).then_some((prop_name.as_str(), rhs))
}

/// Normalized endpoint kind for a pushed ordered comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RangeAtomKind {
    Lower { inclusive: bool },
    Upper { inclusive: bool },
}

fn direct_property(expr: &Expr) -> Option<&str> {
    let ExprKind::PropertyAccess(base, prop_name) = &expr.kind else {
        return None;
    };
    matches!(base.kind, ExprKind::Variable(_)).then_some(prop_name.as_str())
}

/// Recognizes and normalizes exactly the ordered-comparison vocabulary admitted by ADR-085.
pub(crate) fn match_pushed_range(expr: &Expr) -> Option<(&str, &Expr, RangeAtomKind)> {
    let ExprKind::Binary { op, lhs, rhs } = &expr.kind else {
        return None;
    };
    let (normal, reversed) = match op {
        BinaryOp::Lt => (
            RangeAtomKind::Upper { inclusive: false },
            RangeAtomKind::Lower { inclusive: false },
        ),
        BinaryOp::Lte => (
            RangeAtomKind::Upper { inclusive: true },
            RangeAtomKind::Lower { inclusive: true },
        ),
        BinaryOp::Gt => (
            RangeAtomKind::Lower { inclusive: false },
            RangeAtomKind::Upper { inclusive: false },
        ),
        BinaryOp::Gte => (
            RangeAtomKind::Lower { inclusive: true },
            RangeAtomKind::Upper { inclusive: true },
        ),
        _ => return None,
    };
    if let Some(prop) = direct_property(lhs) {
        return Some((prop, rhs, normal));
    }
    direct_property(rhs).map(|prop| (prop, lhs.as_ref(), reversed))
}

/// Core-P6B sub-slice 3a, Story 4: [`index_seek_candidate`]'s inline enumeration, extended with
/// pushed-`WHERE` Eq/Prefix/Range sources with literal or statement-parameter values.
/// Inline candidates are enumerated first, pushed-`WHERE` candidates second, sharing one `position`
/// counter across both sources, so the total tie-break order stays stable regardless of which source
/// a given win comes from. Resolving a pushed property's raw name needs `Catalog`, which is why this
/// is a separate, fallible function from `index_seek_candidate` rather than a generalization of it —
/// `crate::physical`'s naive-planner fallback has no `Catalog` and must keep using the narrower one
/// (`cap.a3.index_seek.inline_literal_equality`, `cap.a3.index_seek.parameterized`,
/// `cap.a3.index_seek.pushed_where`, and `cap.a3.index_seek.range_prefix`).
/// An unknown property name is "no candidate" for that conjunct, not an error; a genuine catalog or
/// storage read failure propagates via `?`.
fn seek_candidate(
    graph: &PatternGraphPlan,
    slot: Slot,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<Option<(SelectedIndex, SeekSource, u64)>, StorageError> {
    let labels = sorted_deduped_labels(graph, slot);
    let mut position: usize = 0;
    let mut groups = Vec::new();

    for scan in graph.scans.iter().filter(|s| s.slot == slot) {
        for (key, expr) in &scan.prop_filters {
            let BoundPropKey::Known(pid) = key else {
                continue;
            };
            let Some(candidate) = value_source_candidate(expr) else {
                continue;
            };
            let this_position = position;
            position += 1;
            push_atom_group(
                &mut groups,
                *pid,
                this_position,
                CandidateFamily::Eq,
                SeekAtom::Eq(candidate.into_value_source()),
            );
        }
    }

    for scan in graph.scans.iter().filter(|s| s.slot == slot) {
        for expr in &scan.pushed_where {
            let Some((family, prop_name, value_expr, range_kind)) = match_pushed_equality(expr)
                .map(|(prop, value)| (CandidateFamily::Eq, prop, value, None))
                .or_else(|| {
                    match_pushed_in(expr)
                        .map(|(prop, list)| (CandidateFamily::In, prop, list, None))
                })
                .or_else(|| {
                    match_pushed_prefix(expr)
                        .map(|(prop, value)| (CandidateFamily::Prefix, prop, value, None))
                })
                .or_else(|| {
                    match_pushed_range(expr).map(|(prop, value, kind)| {
                        (CandidateFamily::Range, prop, value, Some(kind))
                    })
                })
            else {
                continue;
            };
            // Check eligibility (literal/parameter, not some other expression like `1 + 1`) *before*
            // resolving the property name -- an ineligible conjunct is never a candidate regardless
            // of whether its property name exists, so it must not perform a catalog lookup at all
            // (a genuine catalog/storage failure must only ever surface for a conjunct that could
            // otherwise have won).
            let mut list = None;
            let mut candidate = None;
            if family == CandidateFamily::In {
                list = list_source(value_expr);
            } else {
                candidate = value_source_candidate(value_expr);
            }
            if list.is_none() && candidate.is_none() {
                continue;
            }
            let Some(pid) = catalog.propkey_id(prop_name)? else {
                continue;
            };
            let this_position = position;
            position += 1;
            let atom = match (list, candidate.map(Candidate::into_value_source)) {
                (Some(list), _) => SeekAtom::In(list),
                (None, Some(value)) => match range_kind {
                    Some(RangeAtomKind::Lower { inclusive }) => {
                        SeekAtom::Lower { value, inclusive }
                    }
                    Some(RangeAtomKind::Upper { inclusive }) => {
                        SeekAtom::Upper { value, inclusive }
                    }
                    None if family == CandidateFamily::Eq => SeekAtom::Eq(value),
                    None => SeekAtom::Prefix(value),
                },
                (None, None) => unreachable!("one of the two was found above"),
            };
            push_atom_group(&mut groups, pid, this_position, family, atom);
        }
    }

    choose_lists(&labels, &mut groups, index);
    let mut best = None;
    if let Some(ranked) = rank_by_hits(&labels, &groups, index) {
        best = ranked.into_iter().min_by_key(|(rank, ..)| *rank);
    } else {
        for group in &groups {
            rank_group_against_labels(&labels, group, index, &mut best);
        }
    }
    Ok(best.map(|((estimate, _, _, _), selected, seek)| (selected, seek, estimate)))
}

/// The estimate of a candidate whose label is scanned, until the label's size stands for it.
const LABEL_SCANNED: u64 = u64::MAX;
/// With this few hits no range is counted against them.
const FEW_HITS: u64 = 100;

/// Ranks two or more candidate indexes by the entries each seek would read, equalities first so that
/// a range or prefix is counted no further than the best of them. `None` when there is nothing to
/// choose or a value is not known here.
fn rank_by_hits(
    labels: &[LabelId],
    groups: &[AtomGroup],
    index: &impl Index,
) -> Option<Vec<RankedCandidate>> {
    if groups.len() * labels.len() < 2 {
        return None;
    }
    let mut candidates = Vec::new();
    for (which, group) in groups.iter().enumerate() {
        for &lid in labels {
            let key = IndexKey {
                label: lid,
                prop: group.pid,
            };
            if let Some(selected) = index.selected_index(key) {
                candidates.push((governing_family(group), which, selected));
            }
        }
    }
    if candidates.len() < 2 {
        return None;
    }
    candidates.sort_by_key(|&(family, which, selected)| {
        (
            family,
            family_position(&groups[which], family),
            selected.key.label,
        )
    });
    let no_values = HashMap::new();
    let values = index.values().unwrap_or(&no_values);
    // Every value first: with one unknown, nothing is counted. Each property is resolved once,
    // whatever the number of labels it is indexed under.
    let mut planned: Vec<Option<PlannedSeek>> = groups.iter().map(|_| None).collect();
    for &(_, which, selected) in &candidates {
        if planned[which].is_none() {
            let source = groups[which].source();
            planned[which] = Some(planned_seek(&source, values, selected)?);
        }
    }
    let mut smallest = u64::MAX;
    let mut ranked = Vec::new();
    for (family, which, selected) in candidates {
        let group = &groups[which];
        let average = family_estimate(group, family, selected.key, index)?;
        let estimate = match planned[which].as_ref()? {
            PlannedSeek::Empty => 0,
            // The whole label is read, whatever the index holds: behind every real seek.
            PlannedSeek::Scan => LABEL_SCANNED,
            PlannedSeek::Seek(predicate) if family == CandidateFamily::Eq => index
                .hits(selected.key, predicate, u64::MAX)
                .unwrap_or(average),
            // The stored counts are already in `average`.
            PlannedSeek::Each => average,
            PlannedSeek::Seek(_) if smallest <= FEW_HITS => average,
            PlannedSeek::Seek(predicate) => index
                .hits(selected.key, predicate, smallest)
                .unwrap_or(average),
        };
        smallest = smallest.min(estimate);
        let position = family_position(group, family)?;
        let rank = (estimate, family, position, selected.key.label);
        ranked.push((rank, selected, group.source()));
    }
    Some(ranked)
}

/// A statement a `LIMIT` can end early must not first read an index to count it.
struct NoCounting<'a, I>(&'a I);

impl<I: Index> Index for NoCounting<'_, I> {
    fn cardinality(&self, key: IndexKey, basis: EstimateBasis<'_>) -> Option<u64> {
        self.0.cardinality(key, basis)
    }

    fn selected_index(&self, key: IndexKey) -> Option<SelectedIndex> {
        self.0.selected_index(key)
    }

    fn hits(&self, key: IndexKey, predicate: &Predicate, limit: u64) -> Option<u64> {
        matches!(predicate, Predicate::Eq(_))
            .then(|| self.0.hits(key, predicate, limit))
            .flatten()
    }

    fn rows_at_most(&self, key: IndexKey, value: Option<&Value>) -> Option<u64> {
        self.0.rows_at_most(key, value)
    }

    fn values(&self) -> Option<&HashMap<String, Value>> {
        self.0.values()
    }
}

/// Seed-ranking key for a genuinely fresh candidate slot (ADR-068): index-seek over label-scan over
/// all-nodes-scan by estimated cardinality, tie-broken by the pattern's own smallest-slot order.
/// Also returns the winning candidate, if any, so [`compute_order`] can persist it
/// (`crate::logical::SelectionState`) without a second, potentially divergent lookup.
fn seed_rank(
    graph: &PatternGraphPlan,
    slot: Slot,
    stats: &impl GraphStats,
    catalog: &impl Catalog,
    index: &impl Index,
) -> Result<(SeedRank, Option<Winner>), StorageError> {
    if let Some((selected, seek, mut estimate)) = seek_candidate(graph, slot, catalog, index)? {
        if estimate == LABEL_SCANNED {
            estimate = stats.label_cardinality(selected.key.label)?;
        }
        let winner = Winner {
            key: selected.key,
            selected,
            seek,
            estimate,
        };
        return Ok(((0, estimate, slot.0), Some(winner)));
    }

    let labels = slot_known_labels(graph, slot);
    let mut label_card: Option<u64> = None;
    for lid in labels {
        let c = stats.label_cardinality(lid)?;
        label_card = Some(label_card.map_or(c, |best| best.min(c)));
    }
    if let Some(card) = label_card {
        return Ok(((1, card, slot.0), None));
    }

    Ok(((2, stats.node_count()?, slot.0), None))
}

/// Edge-ranking key within the greedy walk (ADR-068): closing edges (both endpoints already bound)
/// always sort before fresh ones (`false < true`); among fresh edges, lower estimated target
/// cardinality wins.
///
/// The estimate is always `avg_degree(Some(rel_type))` (or the type-less average for an untyped
/// pattern edge) — the `(src-label,type,dst-label)` triple estimate ADR-062 describes as optional
/// has no sampling infrastructure anywhere in this codebase yet, so this fallback is the only path
/// that actually exists, not a shortcut taken only sometimes. `avg_degree` is a non-negative,
/// finite `f64` by its own contract (`0.0` when there are no live nodes) — `to_bits()` is a
/// monotonic, `Ord`-compatible encoding for exactly that range, so this stays a total, deterministic
/// order without pulling in a float-ordering crate. `max_degree_upper_bound()` is included as
/// ADR-068's documented second tie-break even though it is currently a single graph-wide scalar with
/// no per-`(type,direction)` breakdown — it never actually discriminates between two candidates in
/// one planning call today, so ties fall through to the final, always-discriminating `rel_index`.
///
/// ADR-068's literal wording for the final tie-break is "smallest variable slot index" — written
/// with *node* seed ties in mind (see [`seed_rank`], which does use `slot.0`). An edge has no single
/// slot of its own, so `rel_index` (the edge's own stable position in [`PatternGraphPlan::
/// relationships`]) is the reconciled reading for this case: still total and deterministic, and
/// ADR-068 only requires that — "a bad order is only slower, never wrong."
fn edge_rank(
    graph: &PatternGraphPlan,
    rel_index: usize,
    bound: &BTreeSet<Slot>,
    stats: &impl GraphStats,
) -> Result<(bool, u64, u64, usize), StorageError> {
    let rel = &graph.relationships[rel_index];
    let both_bound = bound.contains(&rel.from) && bound.contains(&rel.to);
    let max_bound = stats.max_degree_upper_bound()?;
    if both_bound {
        return Ok((false, 0, max_bound, rel_index));
    }
    let rel_type = match &rel.rel_type {
        BoundRelType::Known(id) => Some(*id),
        BoundRelType::Unknown(_) | BoundRelType::Any => None,
    };
    let avg = stats.avg_degree(rel_type)?;
    Ok((true, avg.to_bits(), max_bound, rel_index))
}

/// Flattens top-level `AND`s only — `a AND b AND (c OR d)` splits into `[a, b, (c OR d)]`, never
/// descending into an `OR` (splitting across an `OR` branch would change what the predicate means).
pub(crate) fn split_conjuncts(expr: Expr) -> Vec<Expr> {
    match expr.kind {
        ExprKind::Binary {
            op: BinaryOp::And,
            lhs,
            rhs,
        } => {
            let mut out = split_conjuncts(*lhs);
            out.extend(split_conjuncts(*rhs));
            out
        }
        _ => vec![expr],
    }
}

fn combine_conjuncts(conjuncts: Vec<Expr>) -> Option<Expr> {
    let operands: Vec<_> = conjuncts.into_iter().map(|e| (e, 1)).collect();
    (!operands.is_empty()).then(|| balanced_chain(BinaryOp::And, operands).0)
}

pub(crate) fn collect_variable_names(expr: &Expr, out: &mut HashSet<String>) {
    collect_names(expr, true, out)
}

fn collect_names(expr: &Expr, ids_too: bool, out: &mut HashSet<String>) {
    match &expr.kind {
        ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Wildcard => {}
        ExprKind::Variable(name) => {
            out.insert(name.clone());
        }
        ExprKind::PropertyAccess(base, _) => collect_names(base, ids_too, out),
        ExprKind::LabelTest(base, _) => collect_names(base, ids_too, out),
        ExprKind::ListLiteral(items) => items.iter().for_each(|i| collect_names(i, ids_too, out)),
        ExprKind::FunctionCall { name, args } => {
            let id_of_a_variable = name == "id"
                && matches!(args.as_slice(), [a] if matches!(a.kind, ExprKind::Variable(_)));
            if ids_too || !id_of_a_variable {
                args.iter().for_each(|a| collect_names(a, ids_too, out))
            }
        }
        ExprKind::Unary { expr, .. } => collect_names(expr, ids_too, out),
        ExprKind::Binary { lhs, rhs, .. } => {
            collect_names(lhs, ids_too, out);
            collect_names(rhs, ids_too, out);
        }
        ExprKind::IsNull { expr, .. } => collect_names(expr, ids_too, out),
        ExprKind::InList { expr, list } => {
            collect_names(expr, ids_too, out);
            collect_names(list, ids_too, out);
        }
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => case_parts(operand, branches, otherwise).for_each(|e| collect_names(e, ids_too, out)),
    }
}

/// The slots whose node or relationship `expr` needs more of than its id: every one it names, but
/// for a variable only asked for its `id`.
pub(crate) fn slots_read(expr: &Expr, scope: &BTreeMap<String, Slot>) -> HashSet<Slot> {
    let mut names = HashSet::new();
    collect_names(expr, false, &mut names);
    names.iter().filter_map(|n| scope.get(n)).copied().collect()
}

/// Names not found in `scope` are silently dropped rather than treated as an error — every name in
/// a bound `Expr` was already validated by the binder; this rule runs strictly after that and has
/// no error channel of its own (a name genuinely missing from `scope` just can't be pushed, the
/// same outcome as one that resolves to a slot this pattern doesn't happen to contain).
pub(crate) fn referenced_slots(expr: &Expr, scope: &BTreeMap<String, Slot>) -> HashSet<Slot> {
    let mut names = HashSet::new();
    collect_variable_names(expr, &mut names);
    names.iter().filter_map(|n| scope.get(n)).copied().collect()
}

/// Core-P6B sub-slice 3a Story 1: exhaustive, hand-controlled tests for [`index_seek_candidate`]'s
/// enumeration/selection logic against a small in-crate `Index` test double — `index_seek_candidate`
/// is `pub(crate)`, so this in-module unit test calls it directly, with exact control over
/// `is_online`/`cardinality` results no real storage backend could deterministically produce (in
/// particular the "`Online` but no cardinality estimate" case, ADR-080/R07's own documented
/// possibility for `Index::cardinality`). Complements, not replaces, `crates/grax-query/tests/
/// phase4_seed.rs`'s real-`Database` integration coverage, which proves the pipeline wiring rather
/// than the selection algorithm's exhaustive edge cases.
#[cfg(test)]
mod index_seek_candidate_tests {
    use super::*;
    use crate::bind::BoundLabel;
    use crate::logical::LogicalScan;
    use grax_core::PropKeyId;
    use std::collections::HashMap;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    enum ObservedBasis {
        ConcreteEq,
        ConcreteRange,
        ConcretePrefix,
        Equality,
        Range,
        Prefix,
    }

    fn observed_basis(basis: EstimateBasis<'_>) -> ObservedBasis {
        match basis {
            EstimateBasis::Concrete(Predicate::Eq(_)) => ObservedBasis::ConcreteEq,
            EstimateBasis::Concrete(Predicate::Range { .. }) => ObservedBasis::ConcreteRange,
            EstimateBasis::Concrete(Predicate::Prefix(_)) => ObservedBasis::ConcretePrefix,
            EstimateBasis::Equality => ObservedBasis::Equality,
            EstimateBasis::Range => ObservedBasis::Range,
            EstimateBasis::Prefix => ObservedBasis::Prefix,
        }
    }

    fn lit(v: i64) -> Expr {
        Expr {
            kind: ExprKind::Literal(Value::Int(v)),
            span: Span::new(0, 0),
        }
    }

    fn param(name: &str) -> Expr {
        Expr {
            kind: ExprKind::Parameter(name.to_string()),
            span: Span::new(0, 0),
        }
    }

    fn string_lit(value: &str) -> Expr {
        Expr {
            kind: ExprKind::Literal(Value::Str(value.to_string())),
            span: Span::new(0, 0),
        }
    }

    fn scan(
        slot: Slot,
        labels: &[LabelId],
        prop_filters: Vec<(BoundPropKey, Expr)>,
    ) -> LogicalScan {
        LogicalScan {
            slot,
            labels: labels.iter().map(|&l| BoundLabel::Known(l)).collect(),
            prop_filters,
            pushed_where: Vec::new(),
            span: Span::new(0, 0),
        }
    }

    /// Counts the degree estimates the walk asks for: one each time it ranks an edge to expand.
    #[derive(Default)]
    struct CountingStats {
        ranked: std::cell::Cell<usize>,
    }

    impl GraphStats for CountingStats {
        fn node_count(&self) -> Result<u64, StorageError> {
            Ok(1)
        }
        fn label_cardinality(&self, _label: LabelId) -> Result<u64, StorageError> {
            Ok(1)
        }
        fn reltype_count(&self, _ty: grax_core::RelTypeId) -> Result<u64, StorageError> {
            Ok(1)
        }
        fn avg_degree(&self, _ty: Option<grax_core::RelTypeId>) -> Result<f64, StorageError> {
            self.ranked.set(self.ranked.get() + 1);
            Ok(1.0)
        }
        fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
            Ok(1)
        }
        fn label_degrees(
            &self,
            _label: LabelId,
            _ty: Option<grax_core::RelTypeId>,
            _dirs: &[u8],
            _limit: usize,
        ) -> Result<(u64, u64), StorageError> {
            Ok((0, 0))
        }
    }

    fn edge(from: usize, to: usize) -> crate::logical::LogicalRelationship {
        crate::logical::LogicalRelationship {
            slot: None,
            rel_type: BoundRelType::Any,
            direction: crate::pattern::Direction::Outgoing,
            var_length: None,
            prop_filters: Vec::new(),
            pushed_where: Vec::new(),
            from: Slot(from),
            to: Slot(to),
            span: Span::new(0, 0),
            clause: 0,
        }
    }

    fn order(graph: &mut PatternGraphPlan, stats: &CountingStats, index: &FakeIndex) {
        compute_order(
            graph,
            &BTreeSet::new(),
            Part {
                after_write: false,
                stops_early: false,
                grouping: None,
            },
            stats,
            &FakeCatalog::new(),
            index,
        )
        .unwrap();
    }

    /// The counts of the full film database: 7.3 million persons, 13.1 million titles and 59.6
    /// million `ACTED_IN`. `held` is what the sample of 1,000 persons finds.
    struct FilmStats {
        persons: u64,
        titles: u64,
        acted: u64,
        /// `None` where nothing may be sampled.
        held: Option<u64>,
    }

    impl GraphStats for FilmStats {
        fn node_count(&self) -> Result<u64, StorageError> {
            Ok(20_400_000)
        }
        fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
            Ok(if label == LabelId(1) {
                self.persons
            } else {
                self.titles
            })
        }
        fn reltype_count(&self, _ty: grax_core::RelTypeId) -> Result<u64, StorageError> {
            Ok(self.acted)
        }
        fn avg_degree(&self, _ty: Option<grax_core::RelTypeId>) -> Result<f64, StorageError> {
            Ok(2.9)
        }
        fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
            Ok(100_000)
        }
        fn label_degrees(
            &self,
            _label: LabelId,
            _ty: Option<grax_core::RelTypeId>,
            _dirs: &[u8],
            _limit: usize,
        ) -> Result<(u64, u64), StorageError> {
            Ok((self.held.expect("no sample"), 1000))
        }
    }

    #[test]
    fn a_value_no_index_can_hold_is_not_copied_for_a_list_price() {
        let long = Value::Str("x".repeat(order_key::MAX_INDEX_KEY_BYTES));
        let list = Value::List(vec![long, Value::Bytes(vec![0]), Value::Int(1)]);
        let params = HashMap::from([("v".to_owned(), list)]);
        let source = ListSource::Whole(ValueSource::Parameter("v".to_owned()));
        let ListPrice::Known { sample, distinct } = ListPrice::of(&source, &params) else {
            panic!("the values are known");
        };
        assert_eq!(distinct, 3);
        assert_eq!(sample.iter().flatten().count(), 1);
    }

    #[test]
    fn a_candidate_that_only_scans_is_priced_as_its_label() {
        let slot = Slot(0);
        let long = "z".repeat(3000);
        let below = |prop| pushed_string_test(BinaryOp::Lt, prop, string_lit(&long));
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![below("a"), below("b")],
        )]);
        let catalog = FakeCatalog::new()
            .with_prop("a", PropKeyId(10))
            .with_prop("b", PropKeyId(11));
        // Indexes that no node is in.
        let index = FakeIndex::new()
            .with_online(key(1, 10), 0)
            .with_online(key(1, 11), 0);
        let stats = FilmStats {
            persons: 7,
            titles: 1,
            acted: 0,
            held: None,
        };
        let ((_, estimate, _), winner) = seed_rank(&g, slot, &stats, &catalog, &index).unwrap();
        assert_eq!((estimate, winner.map(|w| w.estimate)), (7, Some(7)));
    }

    #[test]
    fn a_correlated_seek_reads_all_its_input_first() {
        let seek = LogicalPlan::ApplySeek {
            graph: graph(Vec::new()),
            driving_slot: Slot(0),
            applied_slot: Slot(1),
            value_anchors: Vec::new(),
            span: Span::new(0, 0),
        };
        assert!(!stops_early(&seek, true));
    }

    #[test]
    fn a_filtered_end_with_more_nodes_than_the_other_is_the_start_when_it_costs_far_less() {
        // Persons hold 8.2 relationships each on average; the start stays where the sample says
        // that they hold one.
        let film = (7_300_000, 13_100_000, 59_600_000);
        // Then a pattern naming a label that no node has, and two small graphs, one on each side of
        // the cost under which nothing is sampled: 96,000 and 114,000 units for 1,000 reads.
        for ((persons, titles, links), held, unknown, start) in [
            (film, Some(8_200), false, Slot(1)),
            (film, Some(1_000), false, Slot(0)),
            (film, None, true, Slot(0)),
            ((2_000, 2_100, 5_000), None, false, Slot(0)),
            ((2_000, 2_100, 6_000), Some(6_000), false, Slot(1)),
        ] {
            let range = Expr {
                kind: ExprKind::Binary {
                    op: BinaryOp::Gte,
                    lhs: Box::new(Expr {
                        kind: ExprKind::PropertyAccess(
                            Box::new(Expr {
                                kind: ExprKind::Variable("n".to_string()),
                                span: Span::new(0, 0),
                            }),
                            "startYear".to_string(),
                        ),
                        span: Span::new(0, 0),
                    }),
                    rhs: Box::new(lit(2000)),
                },
                span: Span::new(0, 0),
            };
            let kind = pushed_eq("titleType", string_lit("movie"));
            let mut acted = graph(vec![
                scan(Slot(0), &[LabelId(1)], Vec::new()),
                scan_pushed(Slot(1), &[LabelId(2)], vec![kind, range]),
            ]);
            acted
                .relationships
                .push(crate::logical::LogicalRelationship {
                    rel_type: BoundRelType::Known(grax_core::RelTypeId(1)),
                    ..edge(0, 1)
                });
            if unknown {
                acted.scans[1]
                    .labels
                    .push(BoundLabel::Unknown("Never".to_string()));
            }
            compute_order(
                &mut acted,
                &BTreeSet::new(),
                Part {
                    after_write: false,
                    stops_early: false,
                    grouping: None,
                },
                &FilmStats {
                    persons,
                    titles,
                    acted: links,
                    held,
                },
                &FakeCatalog::new(),
                &FakeIndex::new(),
            )
            .unwrap();
            assert_eq!(
                acted.order[0],
                PlanStep::Seed {
                    slot: start,
                    kind: SeedKind::Ranked
                },
                "{held:?}"
            );
        }
    }

    #[test]
    fn ordering_ranks_an_edge_again_when_its_far_end_is_bound_and_closes_it_first() {
        for spokes in [2, 50, 200] {
            // A fan: edges from the seed to every other node, then one between each two neighbours.
            let mut fan = graph(
                (0..=spokes)
                    .map(|slot| scan(Slot(slot), &[], Vec::new()))
                    .collect(),
            );
            fan.relationships = (1..=spokes)
                .map(|to| edge(0, to))
                .chain((1..spokes).map(|from| edge(from, from + 1)))
                .collect();
            let stats = CountingStats::default();
            order(&mut fan, &stats, &FakeIndex::new());
            let mut expected = vec![
                PlanStep::Seed {
                    slot: Slot(0),
                    kind: SeedKind::Ranked,
                },
                PlanStep::Expand { rel_index: 0 },
            ];
            for spoke in 1..spokes {
                expected.push(PlanStep::Expand { rel_index: spoke });
                expected.push(PlanStep::Close {
                    rel_index: spokes + spoke - 1,
                });
            }
            assert_eq!(fan.order, expected);
            // Every edge is ranked to expand once; ranking it to close asks for no estimate.
            assert_eq!(stats.ranked.get(), 2 * spokes - 1);
        }
    }

    #[test]
    fn closing_on_a_build_anchor_makes_its_other_edges_eligible() {
        let seek = |slot: usize, label: u32| {
            scan(
                Slot(slot),
                &[LabelId(label)],
                vec![(BoundPropKey::Known(PropKeyId(1)), lit(1))],
            )
        };
        let mut pattern = graph(vec![
            seek(0, 1),
            scan(Slot(1), &[], Vec::new()),
            seek(2, 2),
            scan(Slot(3), &[], Vec::new()),
        ]);
        pattern.relationships = vec![edge(0, 1), edge(1, 2), edge(0, 3)];
        let index = FakeIndex::new()
            .with_online(key(1, 1), 1)
            .with_online(key(2, 1), 2);
        order(&mut pattern, &CountingStats::default(), &index);
        assert_eq!(
            pattern.order,
            [
                PlanStep::Seed {
                    slot: Slot(0),
                    kind: SeedKind::Build,
                },
                PlanStep::Seed {
                    slot: Slot(2),
                    kind: SeedKind::Probe,
                },
                PlanStep::Expand { rel_index: 1 },
                PlanStep::Close { rel_index: 0 },
                // Slot 0 was bound from the start, but has a value only now.
                PlanStep::Expand { rel_index: 2 },
            ]
        );
    }

    #[test]
    fn ordering_ranks_each_edge_once_when_every_edge_is_eligible_at_the_start() {
        for edges in [1, 50, 200] {
            // A star: every edge leaves the seed, so all of them wait to be scheduled at once.
            let mut star = graph(
                (0..=edges)
                    .map(|slot| scan(Slot(slot), &[], Vec::new()))
                    .collect(),
            );
            star.relationships = (1..=edges).map(|to| edge(0, to)).collect();
            let stats = CountingStats::default();
            order(&mut star, &stats, &FakeIndex::new());
            assert_eq!(star.order.len(), edges + 1);
            // Once, when the walk starts: nothing changes an edge's rank before it is scheduled.
            assert_eq!(stats.ranked.get(), edges);
        }
    }

    fn graph(scans: Vec<LogicalScan>) -> PatternGraphPlan {
        PatternGraphPlan {
            scans,
            relationships: Vec::new(),
            order: Vec::new(),
            driving: None,
            selection: SelectionState::NotRun,
        }
    }

    /// A test-only `Index` double: every `(IndexKey, is_online, estimate)` triple is registered
    /// explicitly, so a candidate that is `Online` yet has no cardinality estimate — real storage
    /// cannot deterministically produce this — is exactly as easy to express as any other case.
    struct FakeIndex {
        online: HashMap<IndexKey, bool>,
        estimate: HashMap<IndexKey, u64>,
        basis_estimate: HashMap<(IndexKey, ObservedBasis), u64>,
        /// Every key `is_online` was called with, in call order — lets a test assert exactly how
        /// many times (and for which keys) the enumeration actually probed the index, which a mere
        /// result/estimate assertion cannot distinguish from "probed twice, same answer both times."
        is_online_calls: std::cell::RefCell<Vec<IndexKey>>,
        cardinality_calls: std::cell::RefCell<Vec<(IndexKey, ObservedBasis)>>,
    }

    impl FakeIndex {
        fn new() -> Self {
            Self {
                online: HashMap::new(),
                estimate: HashMap::new(),
                basis_estimate: HashMap::new(),
                is_online_calls: std::cell::RefCell::new(Vec::new()),
                cardinality_calls: std::cell::RefCell::new(Vec::new()),
            }
        }

        fn with_online(mut self, key: IndexKey, estimate: u64) -> Self {
            self.online.insert(key, true);
            self.estimate.insert(key, estimate);
            self
        }

        /// `Online`, but deliberately no registered estimate — the "cardinality returns `None`
        /// despite being online" case.
        fn with_online_no_estimate(mut self, key: IndexKey) -> Self {
            self.online.insert(key, true);
            self
        }

        fn with_basis_estimate(
            mut self,
            key: IndexKey,
            basis: ObservedBasis,
            estimate: u64,
        ) -> Self {
            self.basis_estimate.insert((key, basis), estimate);
            self
        }

        /// Registers a cardinality estimate **without** marking the key `Online` — used to prove the
        /// `is_online` gate is enforced as its own exclusion, independent of estimate availability
        /// (an estimated-but-offline candidate must still lose to an online one, even one with a
        /// higher estimate).
        fn with_offline_estimate(mut self, key: IndexKey, estimate: u64) -> Self {
            self.estimate.insert(key, estimate);
            self
        }

        fn is_online_call_count(&self, key: IndexKey) -> usize {
            self.is_online_calls
                .borrow()
                .iter()
                .filter(|&&k| k == key)
                .count()
        }

        fn cardinality_call_count(&self, key: IndexKey, basis: ObservedBasis) -> usize {
            self.cardinality_calls
                .borrow()
                .iter()
                .filter(|&&(called_key, called_basis)| called_key == key && called_basis == basis)
                .count()
        }
    }

    impl Index for FakeIndex {
        fn cardinality(&self, key: IndexKey, basis: EstimateBasis<'_>) -> Option<u64> {
            let basis = observed_basis(basis);
            self.cardinality_calls.borrow_mut().push((key, basis));
            self.basis_estimate
                .get(&(key, basis))
                .or_else(|| self.estimate.get(&key))
                .copied()
        }

        fn selected_index(&self, key: IndexKey) -> Option<SelectedIndex> {
            self.is_online_calls.borrow_mut().push(key);
            self.online
                .get(&key)
                .copied()
                .unwrap_or(false)
                .then_some(SelectedIndex {
                    key,
                    index_id: grax_storage::IndexId(key.label.get()),
                    generation: grax_storage::Generation(key.prop.get()),
                })
        }
    }

    fn key(label: u32, prop: u32) -> IndexKey {
        IndexKey {
            label: LabelId(label),
            prop: PropKeyId(prop),
        }
    }

    #[test]
    fn unequal_estimates_choose_the_lowest() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![
                (BoundPropKey::Known(PropKeyId(10)), lit(1)), // age, estimate 20
                (BoundPropKey::Known(PropKeyId(20)), lit(2)), // name, estimate 5
            ],
        )]);
        let index = FakeIndex::new()
            .with_online(key(1, 10), 20)
            .with_online(key(1, 20), 5);
        let (winner, _, estimate) =
            index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(1, 20),
            "the lower-estimate property must win"
        );
        assert_eq!(estimate, 5);
        assert_eq!(index.is_online_call_count(key(1, 10)), 1);
        assert_eq!(index.is_online_call_count(key(1, 20)), 1);
    }

    #[test]
    fn property_position_tie_break_prefers_earlier_occurrence() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![
                (BoundPropKey::Known(PropKeyId(10)), lit(1)), // position 0
                (BoundPropKey::Known(PropKeyId(20)), lit(2)), // position 1
            ],
        )]);
        // Equal estimates -- position must break the tie.
        let index = FakeIndex::new()
            .with_online(key(1, 10), 7)
            .with_online(key(1, 20), 7);
        let (winner, ..) = index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(1, 10),
            "the earlier property occurrence must win an estimate tie"
        );
    }

    #[test]
    fn label_id_tie_break_prefers_lowest_label() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(3), LabelId(1)],
            vec![(BoundPropKey::Known(PropKeyId(10)), lit(1))],
        )]);
        // Same property, two qualifying labels, equal estimates -- lowest LabelId must win.
        let index = FakeIndex::new()
            .with_online(key(3, 10), 4)
            .with_online(key(1, 10), 4);
        let (winner, ..) = index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(1, 10),
            "the lowest LabelId must win an estimate+position tie"
        );
    }

    #[test]
    fn duplicate_label_occurrence_is_deduplicated_not_double_counted() {
        let slot = Slot(0);
        // A repeated/cyclic pattern occurrence of the same slot can declare the same label twice.
        let g = graph(vec![
            scan(
                slot,
                &[LabelId(1)],
                vec![(BoundPropKey::Known(PropKeyId(10)), lit(1))],
            ),
            scan(slot, &[LabelId(1)], vec![]),
        ]);
        let index = FakeIndex::new().with_online(key(1, 10), 9);
        let (winner, _, estimate) =
            index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(winner.key, key(1, 10));
        assert_eq!(
            estimate, 9,
            "a deduplicated label must not change the selected estimate"
        );
        assert_eq!(
            index.is_online_call_count(key(1, 10)),
            1,
            "the duplicated label occurrence must be probed exactly once, not once per raw \
             occurrence -- a result/estimate assertion alone cannot distinguish deduplication from \
             two identical redundant probes"
        );
    }

    #[test]
    fn non_online_index_is_excluded_in_favor_of_an_online_one() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![
                (BoundPropKey::Known(PropKeyId(10)), lit(1)), // offline, but a winning estimate
                (BoundPropKey::Known(PropKeyId(20)), lit(2)), // online, higher estimate
            ],
        )]);
        // The offline candidate's estimate (3) is *lower* than the online one's (20): if `is_online`
        // were not enforced as its own gate, pure cardinality-based ranking would wrongly pick the
        // offline property. Both candidates having a real, registered estimate is what makes this
        // distinct from `none_estimate_candidate_is_skipped_in_favor_of_a_later_estimated_one` below
        // -- that test proves missing-estimate exclusion; this one proves the separate not-`Online`
        // exclusion, independent of estimate availability.
        let index = FakeIndex::new()
            .with_offline_estimate(key(1, 10), 3)
            .with_online(key(1, 20), 20);
        let (winner, ..) = index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(1, 20),
            "the Online property must win even though the offline property has a lower estimate"
        );
    }

    #[test]
    fn none_estimate_candidate_is_skipped_in_favor_of_a_later_estimated_one() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![
                (BoundPropKey::Known(PropKeyId(10)), lit(1)), // online, no estimate -- position 0
                (BoundPropKey::Known(PropKeyId(20)), lit(2)), // online, estimate 6 -- position 1
            ],
        )]);
        let index = FakeIndex::new()
            .with_online_no_estimate(key(1, 10))
            .with_online(key(1, 20), 6);
        let (winner, _, estimate) =
            index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(1, 20),
            "an earlier Online-but-uncosted candidate must not win merely by appearing first"
        );
        assert_eq!(estimate, 6);
    }

    #[test]
    fn parameter_candidate_uses_the_value_independent_equality_basis() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![(BoundPropKey::Known(PropKeyId(10)), param("k"))],
        )]);
        let index = FakeIndex::new().with_online(key(1, 10), 11);
        let (winner, seek, estimate) =
            index_seek_candidate(&g, slot, &index).expect("must find a candidate");
        assert_eq!(winner.key, key(1, 10));
        assert_eq!(estimate, 11);
        assert!(
            matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Parameter(name))] if name == "k")
            ),
            "a parameter equality must produce a one-atom group carrying its name"
        );
    }

    #[test]
    fn same_property_equalities_form_one_ordered_group_before_ranking() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![
                (BoundPropKey::Known(PropKeyId(10)), lit(1)),
                (BoundPropKey::Known(PropKeyId(10)), param("k")),
            ],
        )]);
        let index_key = key(1, 10);
        let index = FakeIndex::new().with_online(index_key, 5);
        let (winner, seek, estimate) =
            index_seek_candidate(&g, slot, &index).expect("must find one grouped candidate");

        assert_eq!(winner.key, index_key);
        assert_eq!(estimate, 5);
        assert_eq!(
            index.is_online_call_count(index_key),
            1,
            "one key group must be ranked once, not once per raw equality"
        );
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(
                    atoms.as_slice(),
                    [
                        SeekAtom::Eq(ValueSource::Literal(Value::Int(1))),
                        SeekAtom::Eq(ValueSource::Parameter(name)),
                    ] if name == "k"
                )
        ));
    }

    #[test]
    fn no_qualifying_candidate_returns_none() {
        let slot = Slot(0);
        let g = graph(vec![scan(
            slot,
            &[LabelId(1)],
            vec![(BoundPropKey::Known(PropKeyId(10)), lit(1))],
        )]);
        let index = FakeIndex::new(); // nothing registered as online
        assert!(index_seek_candidate(&g, slot, &index).is_none());
    }

    fn scan_pushed(slot: Slot, labels: &[LabelId], pushed_where: Vec<Expr>) -> LogicalScan {
        LogicalScan {
            slot,
            labels: labels.iter().map(|&l| BoundLabel::Known(l)).collect(),
            prop_filters: Vec::new(),
            pushed_where,
            span: Span::new(0, 0),
        }
    }

    /// `n.<prop_name> = value_expr` (property on the left) — the shape `push_down_plan` relocates a
    /// single-slot `WHERE` conjunct into as-is (`crate::ast::Expr` trees keep `Variable` references
    /// as names, never rewritten to slots).
    fn pushed_eq(prop_name: &str, value_expr: Expr) -> Expr {
        Expr {
            kind: ExprKind::Binary {
                op: BinaryOp::Eq,
                lhs: Box::new(Expr {
                    kind: ExprKind::PropertyAccess(
                        Box::new(Expr {
                            kind: ExprKind::Variable("n".to_string()),
                            span: Span::new(0, 0),
                        }),
                        prop_name.to_string(),
                    ),
                    span: Span::new(0, 0),
                }),
                rhs: Box::new(value_expr),
            },
            span: Span::new(0, 0),
        }
    }

    /// `value_expr = n.<prop_name>` (property on the right) — the reversed operand order
    /// `match_pushed_equality` must recognize identically.
    fn pushed_eq_reversed(value_expr: Expr, prop_name: &str) -> Expr {
        Expr {
            kind: ExprKind::Binary {
                op: BinaryOp::Eq,
                lhs: Box::new(value_expr),
                rhs: Box::new(Expr {
                    kind: ExprKind::PropertyAccess(
                        Box::new(Expr {
                            kind: ExprKind::Variable("n".to_string()),
                            span: Span::new(0, 0),
                        }),
                        prop_name.to_string(),
                    ),
                    span: Span::new(0, 0),
                }),
            },
            span: Span::new(0, 0),
        }
    }

    fn pushed_string_test(op: BinaryOp, prop_name: &str, value_expr: Expr) -> Expr {
        Expr {
            kind: ExprKind::Binary {
                op,
                lhs: Box::new(Expr {
                    kind: ExprKind::PropertyAccess(
                        Box::new(Expr {
                            kind: ExprKind::Variable("n".to_string()),
                            span: Span::new(0, 0),
                        }),
                        prop_name.to_string(),
                    ),
                    span: Span::new(0, 0),
                }),
                rhs: Box::new(value_expr),
            },
            span: Span::new(0, 0),
        }
    }

    fn pushed_binary_reversed(op: BinaryOp, value_expr: Expr, prop_name: &str) -> Expr {
        let mut expr = pushed_string_test(op, prop_name, value_expr);
        let ExprKind::Binary { lhs, rhs, .. } = &mut expr.kind else {
            unreachable!()
        };
        std::mem::swap(lhs, rhs);
        expr
    }

    /// A test-only `Catalog` double resolving exactly the `(name -> PropKeyId)` pairs registered —
    /// every other method is unreachable from [`seek_candidate`], which only ever calls
    /// `propkey_id`, so they panic rather than silently returning a placeholder that could mask a
    /// production call this test double was never meant to answer.
    struct FakeCatalog {
        props: HashMap<String, PropKeyId>,
        /// Every name `propkey_id` was called with, in call order -- lets a test assert that an
        /// ineligible pushed conjunct (not a literal/parameter value) triggers no catalog lookup at
        /// all, which a mere result assertion cannot distinguish from "looked it up and got `None`."
        propkey_id_calls: std::cell::RefCell<Vec<String>>,
    }

    impl FakeCatalog {
        fn new() -> Self {
            Self {
                props: HashMap::new(),
                propkey_id_calls: std::cell::RefCell::new(Vec::new()),
            }
        }

        fn with_prop(mut self, name: &str, id: PropKeyId) -> Self {
            self.props.insert(name.to_string(), id);
            self
        }
    }

    impl Catalog for FakeCatalog {
        fn label_id(&self, _name: &str) -> Result<Option<LabelId>, StorageError> {
            unimplemented!("seek_candidate never calls Catalog::label_id")
        }
        fn label_name(&self, _id: LabelId) -> Result<Option<String>, StorageError> {
            unimplemented!("seek_candidate never calls Catalog::label_name")
        }
        fn reltype_id(&self, _name: &str) -> Result<Option<grax_core::RelTypeId>, StorageError> {
            unimplemented!("seek_candidate never calls Catalog::reltype_id")
        }
        fn reltype_name(&self, _id: grax_core::RelTypeId) -> Result<Option<String>, StorageError> {
            unimplemented!("seek_candidate never calls Catalog::reltype_name")
        }
        fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError> {
            self.propkey_id_calls.borrow_mut().push(name.to_string());
            Ok(self.props.get(name).copied())
        }
        fn propkey_name(&self, _id: PropKeyId) -> Result<Option<String>, StorageError> {
            unimplemented!("seek_candidate never calls Catalog::propkey_name")
        }
    }

    #[test]
    fn pushed_literal_equality_is_a_candidate_property_on_the_left() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq("key", lit(7))],
        )]);
        let catalog = FakeCatalog::new().with_prop("key", PropKeyId(10));
        let index = FakeIndex::new().with_online(key(1, 10), 3);
        let (winner, seek, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(winner.key, key(1, 10));
        assert_eq!(estimate, 3);
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Literal(Value::Int(7)))])
        ));
    }

    #[test]
    fn pushed_literal_equality_is_a_candidate_property_on_the_right() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq_reversed(lit(7), "key")],
        )]);
        let catalog = FakeCatalog::new().with_prop("key", PropKeyId(10));
        let index = FakeIndex::new().with_online(key(1, 10), 3);
        let (winner, seek, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(winner.key, key(1, 10));
        assert_eq!(estimate, 3);
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Literal(Value::Int(7)))])
        ));
    }

    #[test]
    fn pushed_parameter_equality_is_a_candidate() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq("key", param("k"))],
        )]);
        let catalog = FakeCatalog::new().with_prop("key", PropKeyId(10));
        let index = FakeIndex::new().with_online(key(1, 10), 11);
        let (winner, seek, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(winner.key, key(1, 10));
        assert_eq!(estimate, 11);
        assert!(
            matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Parameter(name))] if name == "k")
            ),
            "a pushed parameter equality must produce a one-atom group carrying its name"
        );
    }

    #[test]
    fn inline_and_pushed_equalities_for_one_key_share_one_group() {
        let slot = Slot(0);
        let g = graph(vec![
            scan(
                slot,
                &[LabelId(1)],
                vec![(BoundPropKey::Known(PropKeyId(10)), lit(7))],
            ),
            scan_pushed(slot, &[LabelId(1)], vec![pushed_eq("key", param("k"))]),
        ]);
        let catalog = FakeCatalog::new().with_prop("key", PropKeyId(10));
        let index_key = key(1, 10);
        let index = FakeIndex::new()
            .with_online_no_estimate(index_key)
            .with_basis_estimate(index_key, ObservedBasis::ConcreteEq, 3)
            .with_basis_estimate(index_key, ObservedBasis::Prefix, 3);
        let (winner, seek, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find one grouped candidate");

        assert_eq!(winner.key, index_key);
        assert_eq!(estimate, 3);
        assert_eq!(index.is_online_call_count(index_key), 1);
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(
                    atoms.as_slice(),
                    [
                        SeekAtom::Eq(ValueSource::Literal(Value::Int(7))),
                        SeekAtom::Eq(ValueSource::Parameter(name)),
                    ] if name == "k"
                )
        ));
    }

    #[test]
    fn pushed_prefix_is_ranked_and_grouped_with_same_key_equalities() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_string_test(BinaryOp::StartsWith, "name", string_lit("al")),
                pushed_eq("name", string_lit("alice")),
                pushed_string_test(BinaryOp::StartsWith, "name", param("p")),
                pushed_string_test(BinaryOp::Gte, "name", string_lit("a")),
            ],
        )]);
        let catalog = FakeCatalog::new().with_prop("name", PropKeyId(10));
        let index_key = key(1, 10);
        let index = FakeIndex::new().with_online(index_key, 3);
        let (winner, seek, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find the grouped key");

        assert_eq!(winner.key, index_key);
        assert_eq!(estimate, 3);
        assert_eq!(
            index.is_online_call_count(index_key),
            1,
            "one complete key group is ranked through its governing Eq family"
        );
        assert_eq!(
            index.cardinality_call_count(index_key, ObservedBasis::ConcreteEq),
            1
        );
        assert_eq!(
            index.cardinality_call_count(index_key, ObservedBasis::Prefix),
            0
        );
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(
                    atoms.as_slice(),
                    [
                        SeekAtom::Eq(ValueSource::Literal(Value::Str(eq))),
                        SeekAtom::Prefix(ValueSource::Literal(Value::Str(first))),
                        SeekAtom::Prefix(ValueSource::Parameter(second)),
                        SeekAtom::Lower { value: ValueSource::Literal(Value::Str(lower)), inclusive: true },
                    ] if eq == "alice" && first == "al" && second == "p" && lower == "a"
                )
        ));
    }

    #[test]
    fn equality_family_beats_an_earlier_prefix_on_an_estimate_tie() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_string_test(BinaryOp::StartsWith, "other", string_lit("b")),
                pushed_string_test(BinaryOp::StartsWith, "name", string_lit("a")),
                pushed_eq("name", string_lit("alice")),
            ],
        )]);
        let catalog = FakeCatalog::new()
            .with_prop("name", PropKeyId(10))
            .with_prop("other", PropKeyId(20));
        let index = FakeIndex::new()
            .with_online(key(1, 10), 5)
            .with_online(key(1, 20), 5);

        let (winner, seek, _) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(winner.key, key(1, 10));
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(atoms.as_slice(), [SeekAtom::Eq(_), SeekAtom::Prefix(_)])
        ));
    }

    #[test]
    fn prefix_candidates_require_online_indexes_and_estimates() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_string_test(
                BinaryOp::StartsWith,
                "name",
                string_lit("a"),
            )],
        )]);
        let catalog = FakeCatalog::new().with_prop("name", PropKeyId(10));
        let index_key = key(1, 10);

        let offline = FakeIndex::new().with_offline_estimate(index_key, 1);
        assert!(seek_candidate(&g, slot, &catalog, &offline)
            .expect("catalog lookup must not fail")
            .is_none());
        assert_eq!(offline.is_online_call_count(index_key), 1);
        assert_eq!(
            offline.cardinality_call_count(index_key, ObservedBasis::Prefix),
            0
        );

        let uncosted = FakeIndex::new().with_online_no_estimate(index_key);
        assert!(seek_candidate(&g, slot, &catalog, &uncosted)
            .expect("catalog lookup must not fail")
            .is_none());
        assert_eq!(
            uncosted.cardinality_call_count(index_key, ObservedBasis::Prefix),
            1
        );
    }

    #[test]
    fn prefix_atoms_on_independent_keys_are_ranked_not_merged() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_string_test(BinaryOp::StartsWith, "first", string_lit("a")),
                pushed_string_test(BinaryOp::StartsWith, "second", string_lit("b")),
            ],
        )]);
        let catalog = FakeCatalog::new()
            .with_prop("first", PropKeyId(10))
            .with_prop("second", PropKeyId(20));
        let index = FakeIndex::new()
            .with_online(key(1, 10), 9)
            .with_online(key(1, 20), 3);

        let (winner, seek, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(winner.key, key(1, 20));
        assert_eq!(estimate, 3);
        assert!(matches!(
            seek,
            SeekSource::Conjuncts(atoms)
                if matches!(atoms.as_slice(), [SeekAtom::Prefix(ValueSource::Literal(Value::Str(value))) ] if value == "b")
        ));
    }

    #[test]
    fn ends_with_and_contains_are_not_prefix_candidates() {
        let slot = Slot(0);
        for op in [BinaryOp::EndsWith, BinaryOp::Contains] {
            let g = graph(vec![scan_pushed(
                slot,
                &[LabelId(1)],
                vec![pushed_string_test(op, "name", string_lit("x"))],
            )]);
            let catalog = FakeCatalog::new().with_prop("name", PropKeyId(10));
            let index = FakeIndex::new().with_online(key(1, 10), 3);
            assert!(seek_candidate(&g, slot, &catalog, &index)
                .expect("ineligible operators do not fail")
                .is_none());
            assert!(catalog.propkey_id_calls.borrow().is_empty());
        }
    }

    #[test]
    fn ordered_comparisons_normalize_both_operand_orders() {
        let cases = [
            (
                BinaryOp::Lt,
                false,
                RangeAtomKind::Upper { inclusive: false },
            ),
            (
                BinaryOp::Lte,
                false,
                RangeAtomKind::Upper { inclusive: true },
            ),
            (
                BinaryOp::Gt,
                false,
                RangeAtomKind::Lower { inclusive: false },
            ),
            (
                BinaryOp::Gte,
                false,
                RangeAtomKind::Lower { inclusive: true },
            ),
            (
                BinaryOp::Lt,
                true,
                RangeAtomKind::Lower { inclusive: false },
            ),
            (
                BinaryOp::Lte,
                true,
                RangeAtomKind::Lower { inclusive: true },
            ),
            (
                BinaryOp::Gt,
                true,
                RangeAtomKind::Upper { inclusive: false },
            ),
            (
                BinaryOp::Gte,
                true,
                RangeAtomKind::Upper { inclusive: true },
            ),
        ];
        for (op, reversed, expected) in cases {
            let expr = if reversed {
                pushed_binary_reversed(op, lit(7), "age")
            } else {
                pushed_string_test(op, "age", lit(7))
            };
            let Some((prop, value, actual)) = match_pushed_range(&expr) else {
                panic!("{op:?}, reversed={reversed} must normalize");
            };
            assert_eq!(prop, "age");
            assert!(matches!(value.kind, ExprKind::Literal(Value::Int(7))));
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn excluded_vocabulary_never_extracts_as_range() {
        let binary = [
            BinaryOp::EndsWith,
            BinaryOp::Contains,
            BinaryOp::Neq,
            BinaryOp::Or,
        ];
        for op in binary {
            assert!(match_pushed_range(&pushed_string_test(op, "age", lit(7))).is_none());
        }
        let property = pushed_string_test(BinaryOp::Eq, "age", lit(7));
        let ExprKind::Binary { lhs, .. } = property.kind else {
            unreachable!()
        };
        let in_list = Expr {
            kind: ExprKind::InList {
                expr: lhs.clone(),
                list: Box::new(lit(7)),
            },
            span: Span::new(0, 0),
        };
        let is_not_null = Expr {
            kind: ExprKind::IsNull {
                expr: lhs,
                negated: true,
            },
            span: Span::new(0, 0),
        };
        assert!(match_pushed_range(&in_list).is_none());
        assert!(match_pushed_range(&is_not_null).is_none());
    }

    #[test]
    fn three_family_ranking_uses_basis_priority_and_one_winning_key() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_string_test(BinaryOp::Gte, "range", lit(1)),
                pushed_string_test(BinaryOp::StartsWith, "prefix", string_lit("a")),
                pushed_eq("exact", lit(7)),
            ],
        )]);
        let catalog = FakeCatalog::new()
            .with_prop("range", PropKeyId(10))
            .with_prop("prefix", PropKeyId(20))
            .with_prop("exact", PropKeyId(30));
        let range = key(1, 10);
        let prefix = key(1, 20);
        let exact = key(1, 30);
        let index = FakeIndex::new()
            .with_online_no_estimate(range)
            .with_online_no_estimate(prefix)
            .with_online_no_estimate(exact)
            .with_basis_estimate(range, ObservedBasis::Range, 5)
            .with_basis_estimate(prefix, ObservedBasis::Prefix, 5)
            .with_basis_estimate(exact, ObservedBasis::ConcreteEq, 5);

        let (winner, source, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("one family must win");
        assert_eq!(
            winner.key, exact,
            "Eq wins before the earlier Prefix and Range"
        );
        assert_eq!(estimate, 5);
        assert!(
            matches!(source, SeekSource::Conjuncts(atoms) if matches!(atoms.as_slice(), [SeekAtom::Eq(_)]))
        );
        assert_eq!(index.cardinality_call_count(range, ObservedBasis::Range), 1);
        assert_eq!(
            index.cardinality_call_count(prefix, ObservedBasis::Prefix),
            1
        );
        assert_eq!(
            index.cardinality_call_count(exact, ObservedBasis::ConcreteEq),
            1
        );
    }

    #[test]
    fn uncosted_range_falls_through_to_an_estimated_prefix() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_string_test(BinaryOp::Gte, "age", lit(1)),
                pushed_string_test(BinaryOp::StartsWith, "name", string_lit("a")),
            ],
        )]);
        let catalog = FakeCatalog::new()
            .with_prop("age", PropKeyId(10))
            .with_prop("name", PropKeyId(20));
        let index = FakeIndex::new()
            .with_online_no_estimate(key(1, 10))
            .with_online(key(1, 20), 8);
        let (winner, source, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("the estimated family must win");
        assert_eq!(winner.key, key(1, 20));
        assert_eq!(estimate, 8);
        assert!(
            matches!(source, SeekSource::Conjuncts(atoms) if matches!(atoms.as_slice(), [SeekAtom::Prefix(_)]))
        );
    }

    #[test]
    fn complete_key_group_is_costed_only_by_its_governing_family() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_eq("mixed", lit(7)),
                pushed_string_test(BinaryOp::Gte, "mixed", lit(1)),
                pushed_string_test(BinaryOp::StartsWith, "other", string_lit("a")),
            ],
        )]);
        let catalog = FakeCatalog::new()
            .with_prop("mixed", PropKeyId(10))
            .with_prop("other", PropKeyId(20));
        let mixed = key(1, 10);
        let other = key(1, 20);
        let index = FakeIndex::new()
            .with_online_no_estimate(mixed)
            .with_online_no_estimate(other)
            .with_basis_estimate(mixed, ObservedBasis::ConcreteEq, 10)
            .with_basis_estimate(mixed, ObservedBasis::Range, 1)
            .with_basis_estimate(other, ObservedBasis::Prefix, 5);

        let (winner, source, estimate) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("the other key must win");
        assert_eq!(winner.key, other);
        assert_eq!(estimate, 5);
        assert!(
            matches!(source, SeekSource::Conjuncts(atoms) if matches!(atoms.as_slice(), [SeekAtom::Prefix(_)]))
        );
        assert_eq!(
            index.cardinality_call_count(mixed, ObservedBasis::ConcreteEq),
            1
        );
        assert_eq!(index.cardinality_call_count(mixed, ObservedBasis::Range), 0);
    }

    #[test]
    fn uncosted_governing_equality_rejects_the_whole_key_group() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![
                pushed_eq("mixed", param("exact")),
                pushed_string_test(BinaryOp::Gte, "mixed", lit(1)),
            ],
        )]);
        let catalog = FakeCatalog::new().with_prop("mixed", PropKeyId(10));
        let mixed = key(1, 10);
        let index = FakeIndex::new()
            .with_online_no_estimate(mixed)
            .with_basis_estimate(mixed, ObservedBasis::Range, 1);

        assert!(seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .is_none());
        assert_eq!(
            index.cardinality_call_count(mixed, ObservedBasis::Equality),
            1
        );
        assert_eq!(index.cardinality_call_count(mixed, ObservedBasis::Range), 0);
    }

    #[test]
    fn pushed_equality_over_an_unknown_property_is_no_candidate_not_an_error() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq("nonexistent", lit(7))],
        )]);
        let catalog = FakeCatalog::new(); // "nonexistent" never interned
        let index = FakeIndex::new().with_online(key(1, 10), 3);
        assert!(
            seek_candidate(&g, slot, &catalog, &index)
                .expect("an unknown property name must not itself be an error")
                .is_none(),
            "an unknown pushed property must simply yield no candidate for that conjunct"
        );
    }

    #[test]
    fn an_ineligible_pushed_expression_performs_no_catalog_lookup() {
        let slot = Slot(0);
        // `n.key = m` (the right-hand side is a bare variable, neither a literal nor a statement
        // parameter) is a well-formed pushed equality `match_pushed_equality` still recognizes, but
        // `value_source_candidate` correctly rejects as a seek source. This must be checked *before*
        // resolving "key" through the catalog -- otherwise a real catalog/storage failure could
        // surface for a conjunct that could never have won anyway.
        let ineligible_value = Expr {
            kind: ExprKind::Variable("m".to_string()),
            span: Span::new(0, 0),
        };
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq("key", ineligible_value)],
        )]);
        let catalog = FakeCatalog::new().with_prop("key", PropKeyId(10));
        let index = FakeIndex::new().with_online(key(1, 10), 3);
        assert!(seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .is_none());
        assert!(
            catalog.propkey_id_calls.borrow().is_empty(),
            "an ineligible value expression must be rejected before any catalog lookup, got calls: \
             {:?}",
            catalog.propkey_id_calls.borrow()
        );
    }

    #[test]
    fn inline_and_pushed_candidates_share_one_position_counter_for_the_tie_break() {
        let slot = Slot(0);
        // Two *different* labels, each `Online` for only one of the two candidates' properties, so
        // the rank tuple's label component actually differs between them -- this is what makes the
        // test genuinely distinguish a shared counter from two independently-zeroed ones. With a
        // shared counter, inline is position 0 and pushed is position 1: position (the tuple's
        // second element) alone decides the tie, regardless of label, so inline wins. If pushed's
        // position were wrongly reset to 0 (two independent counters), the two candidates' (estimate,
        // position) pairs would tie at (5, 0), falling through to the label tie-break -- and pushed's
        // lower `LabelId(1)` would then incorrectly beat inline's `LabelId(2)`. A prior version of
        // this test used the *same* label for both candidates, making the two rank tuples literally
        // identical under the bug, which `rank_candidate_against_labels`'s strict `<` comparison
        // (first writer wins a tie) let pass either way -- vacuous either way.
        let g = graph(vec![scan(
            slot,
            &[LabelId(2), LabelId(1)],
            vec![(BoundPropKey::Known(PropKeyId(10)), lit(1))],
        )]);
        let mut g = g;
        g.scans[0].pushed_where.push(pushed_eq("age", lit(30)));
        let catalog = FakeCatalog::new().with_prop("age", PropKeyId(20));
        let index = FakeIndex::new()
            .with_online(key(2, 10), 5) // inline candidate, only online under label 2
            .with_online(key(1, 20), 5); // pushed candidate, only online under label 1
        let (winner, ..) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(2, 10),
            "the inline candidate (position 0) must win an estimate tie over the pushed one \
             (position 1), even though the pushed candidate's own label is numerically lower"
        );
    }

    #[test]
    fn pushed_candidate_over_a_non_online_index_is_excluded() {
        let slot = Slot(0);
        // The offline pushed candidate has a *lower* (more attractive) estimate than the online
        // inline alternative: if `is_online` were not enforced as its own gate, pure
        // cardinality-based ranking would wrongly pick the offline pushed property, exactly
        // mirroring `non_online_index_is_excluded_in_favor_of_an_online_one`'s own inline-only proof
        // above. A prior version of this test registered neither an online state nor a cardinality
        // estimate for the pushed candidate, so removing the `is_online` gate entirely would still
        // correctly return `None` (no estimate to rank with) -- vacuous against that specific defect.
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq("key", lit(7))],
        )]);
        let mut g = g;
        g.scans[0]
            .prop_filters
            .push((BoundPropKey::Known(PropKeyId(20)), lit(1)));
        let catalog = FakeCatalog::new().with_prop("key", PropKeyId(10));
        let index = FakeIndex::new()
            .with_offline_estimate(key(1, 10), 3) // pushed, offline, lower estimate
            .with_online(key(1, 20), 20); // inline, online, higher estimate
        let (winner, ..) = seek_candidate(&g, slot, &catalog, &index)
            .expect("catalog lookup must not fail")
            .expect("must find a candidate");
        assert_eq!(
            winner.key,
            key(1, 20),
            "the Online inline property must win even though the offline pushed property has a \
             lower estimate"
        );
    }

    /// A test-only `Catalog` double that always fails, proving a genuine storage error from
    /// `Catalog::propkey_id` propagates through `seek_candidate` via `?` rather than being silently
    /// swallowed like an unknown-property "no candidate" result.
    struct FailingCatalog;

    impl Catalog for FailingCatalog {
        fn label_id(&self, _name: &str) -> Result<Option<LabelId>, StorageError> {
            unimplemented!()
        }
        fn label_name(&self, _id: LabelId) -> Result<Option<String>, StorageError> {
            unimplemented!()
        }
        fn reltype_id(&self, _name: &str) -> Result<Option<grax_core::RelTypeId>, StorageError> {
            unimplemented!()
        }
        fn reltype_name(&self, _id: grax_core::RelTypeId) -> Result<Option<String>, StorageError> {
            unimplemented!()
        }
        fn propkey_id(&self, _name: &str) -> Result<Option<PropKeyId>, StorageError> {
            Err(StorageError::Corrupt("fake catalog failure".to_string()))
        }
        fn propkey_name(&self, _id: PropKeyId) -> Result<Option<String>, StorageError> {
            unimplemented!()
        }
    }

    #[test]
    fn a_catalog_failure_propagates_rather_than_being_treated_as_no_candidate() {
        let slot = Slot(0);
        let g = graph(vec![scan_pushed(
            slot,
            &[LabelId(1)],
            vec![pushed_eq("key", lit(7))],
        )]);
        let index = FakeIndex::new().with_online(key(1, 10), 3);
        let err = seek_candidate(&g, slot, &FailingCatalog, &index)
            .expect_err("a genuine catalog failure must propagate, not collapse to Ok(None)");
        assert!(matches!(err, StorageError::Corrupt(_)));
    }
}
