//! An index write reads no range: it opens no traversal of the index, whatever it removes or adds.

use super::*;

fn walks_of_the_index<B: MutationBatch>(probe: &Probe<'_, B>) -> usize {
    let walk = |event: &Event| matches!(event, Event::Opened(CfId::PropIndex, _));
    probe.events().iter().filter(|event| walk(event)).count()
}

fn total_was_written<B: MutationBatch>(probe: &Probe<'_, B>, since: usize) -> bool {
    probe.events()[since..]
        .iter()
        .any(|event| matches!(event, Event::Wrote(CfId::StatIndexDistinctCount, _, _)))
}

/// Runs `$body` with a probe over a maintenance batch that is rolled back afterwards.
macro_rules! probing {
    ($db:expr, $probe:ident, $body:block) => {{
        let w = $db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let mut tables = w.session().mutation_batch().unwrap();
        let mut over = Probe::over(&mut tables, CfId::PropIndex);
        let $probe = &mut over;
        $body
    }};
}

#[test]
fn adding_and_removing_an_entry_opens_no_traversal() {
    let f = building("no-search-entry");
    probing!(f.owned.handle(), probe, {
        let value = order_key::encode(&Value::Int(7)).unwrap();
        // A new value, another of the same value, one that leaves an entry, and the last.
        let steps = [
            (false, 1, true),
            (false, 2, false),
            (true, 2, false),
            (true, 1, true),
        ];
        for (removes, node, moves_the_total) in steps {
            let since = probe.events().len();
            if removes {
                batch_apply_prop_index_remove(probe, 900, 1, &value, node, Removal::Write).unwrap();
            } else {
                batch_apply_prop_index_insert(probe, 900, 1, &value, node).unwrap();
            }
            assert_eq!(
                total_was_written(probe, since),
                moves_the_total,
                "{removes} {node}"
            );
        }
        assert_eq!(probe.opened.get(), 0);
    });
}

#[test]
fn many_entries_of_one_value_created_and_removed_in_one_transaction_open_no_traversal() {
    const ENTRIES: u64 = 500;
    let f = building("no-search-many");
    probing!(f.owned.handle(), probe, {
        let value = order_key::encode(&Value::Int(7)).unwrap();
        for node in 0..ENTRIES {
            batch_apply_prop_index_insert(probe, 900, 1, &value, node).unwrap();
        }
        for node in 0..ENTRIES {
            batch_apply_prop_index_remove(probe, 900, 1, &value, node, Removal::Write).unwrap();
        }
        assert_eq!(probe.opened.get(), 0);
    });
}

#[test]
fn deleting_a_node_and_changing_an_indexed_property_walk_no_index_range() {
    let f = building("no-search-node");
    let db = f.owned.handle();
    let job = f.job;
    while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
    let node = db
        .create_node(vec![LABEL], PropMap::from([(PROP, Value::Int(7))]))
        .unwrap();
    probing!(db, probe, {
        batch_maintain_prop_index_entry(
            probe,
            LABEL.get(),
            PROP.get(),
            node.get(),
            Some(&Value::Int(7)),
            Some(&Value::Int(8)),
        )
        .unwrap();
        assert!(total_was_written(probe, 0), "the index was maintained");
        assert_eq!(probe.opened.get(), 0);
    });
    probing!(db, probe, {
        batch_apply_delete_node(probe, node).unwrap();
        assert!(total_was_written(probe, 0), "the index was maintained");
        assert_eq!(walks_of_the_index(probe), 0);
    });
}
