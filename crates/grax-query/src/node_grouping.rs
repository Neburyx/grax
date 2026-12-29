//! Which aggregations can fold their rows by node first: every grouping key a property of one
//! variable that an expansion reaches, so a node has many rows and its keys are read once.

use std::collections::BTreeMap;

use grax_core::LabelId;

use crate::ast::ExprKind;
use crate::bind::Slot;
use crate::logical::AggregateItem;
use crate::physical::{PhysicalCloseTarget, PhysicalOp, PhysicalPlan};

/// Marks each segment's aggregation that qualifies. The statement must write nothing: the keys are
/// read after the rows.
pub(crate) fn mark(segments: &mut [PhysicalPlan], scopes: &[BTreeMap<String, Slot>]) {
    for (segment, scope) in segments.iter_mut().zip(scopes) {
        mark_segment(segment, scope);
    }
}

fn mark_segment(plan: &mut PhysicalPlan, scope: &BTreeMap<String, Slot>) {
    match plan {
        PhysicalPlan::Aggregate {
            input,
            items,
            by_node,
            ..
        } => {
            *by_node = key_variable(items)
                .and_then(|name| scope.get(name))
                .copied()
                .filter(|slot| reached_by_expand(input, *slot));
        }
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. } => mark_segment(input, scope),
        _ => {}
    }
}

/// The one variable all the keys are properties of, when every aggregate can be folded in parts.
/// This decides what qualifies, apart from the variable being reached by an expansion in a
/// statement that writes nothing.
///
/// `collect` is left out: its list is in row order. A float `sum` or `avg` over several nodes that
/// share a key value adds partial sums, one a node, so it can differ in the last digits from
/// adding the rows in turn, and values near the float limit can overflow where that order did
/// not. An `Int` `sum` is exact, and its range is checked on the total alone.
pub(crate) fn key_variable(items: &[AggregateItem]) -> Option<&str> {
    let mut variable = None;
    for item in items {
        if item.is_aggregate {
            match &item.expr.kind {
                ExprKind::FunctionCall { name, .. }
                    if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") => {}
                _ => return None,
            }
        } else {
            let ExprKind::PropertyAccess(base, _) = &item.expr.kind else {
                return None;
            };
            let ExprKind::Variable(name) = &base.kind else {
                return None;
            };
            if variable.replace(name.as_str()).is_some_and(|v| v != name) {
                return None;
            }
        }
    }
    variable
}

/// The labels `plan` makes sure of on `slot` in every row: the scan that binds it, and the tests
/// that the steps reaching it make.
pub(crate) fn checked_labels(plan: &PhysicalPlan, slot: Slot) -> Vec<LabelId> {
    let mut labels = Vec::new();
    match plan {
        PhysicalPlan::Scan(op) => op_checks(op, slot, &mut labels),
        PhysicalPlan::Selection { input, .. } => return checked_labels(input, slot),
        _ => {}
    }
    labels
}

fn op_checks(op: &PhysicalOp, slot: Slot, labels: &mut Vec<LabelId>) {
    match op {
        PhysicalOp::LabelScan {
            label,
            residual_labels,
            slot: at,
            ..
        } if *at == slot => {
            labels.push(*label);
            labels.extend(residual_labels);
        }
        PhysicalOp::IndexSeekScan {
            key,
            residual_labels,
            slot: at,
            ..
        } if *at == slot => {
            labels.push(key.label);
            labels.extend(residual_labels);
        }
        PhysicalOp::NodeByIdSeek {
            residual_labels,
            slot: at,
            ..
        } => {
            if *at == slot {
                labels.extend(residual_labels);
            }
        }
        PhysicalOp::Expand {
            child,
            to,
            to_labels,
            ..
        }
        | PhysicalOp::VarLengthExpand {
            child,
            to,
            to_labels,
            ..
        } => {
            if *to == slot {
                labels.extend(to_labels);
            }
            op_checks(child, slot, labels);
        }
        PhysicalOp::ExpandInto {
            child,
            target,
            to_labels,
            ..
        } => {
            if matches!(target, PhysicalCloseTarget::Slot(to) if *to == slot) {
                labels.extend(to_labels);
            }
            op_checks(child, slot, labels);
        }
        PhysicalOp::ResidualFilter {
            child,
            slot: at,
            labels: required,
            ..
        } => {
            if *at == slot {
                labels.extend(required);
            }
            op_checks(child, slot, labels);
        }
        PhysicalOp::ApplySeek { child, .. } => op_checks(child, slot, labels),
        _ => {}
    }
}

fn reached_by_expand(plan: &PhysicalPlan, slot: Slot) -> bool {
    match plan {
        PhysicalPlan::Scan(op) => op_reaches(op, slot),
        PhysicalPlan::Selection { input, .. } => reached_by_expand(input, slot),
        _ => false,
    }
}

fn op_reaches(op: &PhysicalOp, slot: Slot) -> bool {
    match op {
        PhysicalOp::Expand { child, to, .. } => *to == slot || op_reaches(child, slot),
        PhysicalOp::ExpandInto { child, .. }
        | PhysicalOp::VarLengthExpand { child, .. }
        | PhysicalOp::ResidualFilter { child, .. }
        | PhysicalOp::ApplySeek { child, .. } => op_reaches(child, slot),
        PhysicalOp::NodeByIdSeek { .. } => false,
        _ => false,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::Cell;
    use std::collections::HashMap;

    use grax_core::{MemoryGovernor, NodeId, PropKeyId, PropMap, Value};
    use grax_storage::{Database, IndexReadProduct, RefCatalog, SegmentOutcome};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_topology::StoreProductTopology;
    use grax_traverse::control_test::take_group_openings;

    use crate::{execute, parse_statement, prepare_statement, Caps};

    thread_local! {
        /// The key the last statement on this thread found to be unique.
        pub(crate) static PROVEN: Cell<Option<usize>> = const { Cell::new(None) };
    }

    /// The rows of `src`, sorted, and the key it found to be unique.
    fn run(db: &Database, src: &str) -> (Vec<String>, Option<usize>) {
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let prepared = prepare_statement(&parse_statement(src).unwrap(), topology.read()).unwrap();
        let catalog = RefCatalog::new(topology.read());
        let governor = MemoryGovernor::new(1 << 24);
        PROVEN.set(None);
        let result = execute(
            &prepared.physical,
            &prepared.scopes,
            &topology,
            &catalog,
            &HashMap::new(),
            db.database_id(),
            &governor,
            Caps::default(),
        )
        .unwrap();
        let mut rows: Vec<String> = result.rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort();
        (rows, PROVEN.get())
    }

    fn index(db: &Database) {
        let job = db.create_index_named("P", "k").unwrap().job_id;
        let outcome = db.run_index_job_segment(job, u64::MAX).unwrap();
        assert_eq!(outcome, SegmentOutcome::Completed);
    }

    /// The entries and the different values the index of `:P(k)` counts.
    fn counts(db: &Database) -> (u64, u64) {
        let view = db.snapshot_read().unwrap();
        let catalog = RefCatalog::new(&view);
        let label = grax_storage::Catalog::label_id(&catalog, "P").unwrap();
        let prop = grax_storage::Catalog::propkey_id(&catalog, "k").unwrap();
        let (id, generation) = view
            .index_definition(label.unwrap().get(), prop.unwrap().get())
            .unwrap()
            .unwrap();
        (
            view.index_entry_count(id.get(), generation.get()).unwrap(),
            view.index_distinct_count(id.get(), generation.get())
                .unwrap(),
        )
    }

    fn set(db: &Database, node: NodeId, prop: PropKeyId, value: Option<i64>) {
        let write = db.begin_write().unwrap();
        match value {
            Some(value) => write.set_node_prop(node, prop, Value::Int(value)).unwrap(),
            None => write.remove_node_prop(node, prop).unwrap(),
        }
        write.commit().unwrap();
    }

    #[test]
    fn a_key_is_unique_only_while_its_index_holds_each_value_once() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unique-key").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let write = db.begin_write().unwrap();
        let s = write.intern_label("S").unwrap();
        let p = write.intern_label("P").unwrap();
        let k = write.intern_propkey("k").unwrap();
        let q = write.intern_propkey("q").unwrap();
        let r = write.intern_reltype("R").unwrap();
        let from = write.create_node(vec![s], PropMap::new()).unwrap();
        // Twenty nodes with a `k` of their own and four without; `q` repeats.
        let (nodes, edges): (Vec<_>, Vec<_>) = (0..24)
            .map(|i| {
                let mut props = PropMap::from([(q, Value::Int(i % 2))]);
                if i < 20 {
                    props.insert(k, Value::Int(i));
                }
                let node = write.create_node(vec![p], props).unwrap();
                let edge = write.create_edge(from, node, r, PropMap::new()).unwrap();
                (node, edge)
            })
            .unzip();
        write.commit().unwrap();

        let by_k = "MATCH (:S)-[:R]->(p:P) WITH p.k AS k, count(*) AS c RETURN k, c";
        let by_q_and_k =
            "MATCH (:S)-[:R]->(p:P) WITH p.q AS q, p.k AS k, count(*) AS c RETURN q, k, c";
        let unlabelled = "MATCH (:S)-[:R]->(p) WITH p.k AS k, count(*) AS c RETURN k, c";
        let by_q = "MATCH (:S)-[:R]->(p:P) WITH p.q AS q, count(*) AS c RETURN q, c";

        let (plain, proven) = run(db, by_k);
        assert_eq!((plain.len(), proven), (21, None));
        let (plain_two, _) = run(db, by_q_and_k);
        index(db);
        assert_eq!(counts(db), (20, 20));
        take_group_openings();
        assert_eq!(run(db, by_k), (plain.clone(), Some(0)));
        // Twenty groups opened directly; the four nodes without `k` looked for theirs.
        assert_eq!(take_group_openings(), (20, 4));
        // One unique key is enough, and nodes without it still come together by the others.
        assert_eq!(run(db, by_q_and_k), (plain_two, Some(1)));
        assert_eq!(run(db, unlabelled), (plain, None));
        assert_eq!(run(db, by_q).1, None);

        set(db, nodes[1], k, Some(0));
        assert_eq!(counts(db), (20, 19));
        let (rows, proven) = run(db, by_k);
        assert_eq!((rows.len(), proven), (20, None));
        set(db, nodes[1], k, Some(100));
        assert_eq!(counts(db), (20, 20));
        assert_eq!(run(db, by_k).1, Some(0));
        set(db, nodes[2], k, None);
        assert_eq!(counts(db), (19, 19));

        set(db, nodes[3], k, Some(4));
        let write = db.begin_write().unwrap();
        write.delete_edge(edges[4]).unwrap();
        write.delete_node(nodes[4]).unwrap();
        write.commit().unwrap();
        assert_eq!(counts(db), (18, 18));
        assert_eq!(run(db, by_k).1, Some(0));

        db.drop_index_named("P", "k").unwrap();
        assert_eq!(run(db, by_k).1, None);
        set(db, nodes[5], k, Some(6));
        index(db);
        assert_eq!(counts(db), (18, 17));
        assert_eq!(run(db, by_k).1, None);
    }
}
