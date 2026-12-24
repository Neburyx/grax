//! Reads over composite keys through the public surface: cursor order, type filters, the pair
//! lookup and the degree counts, on whichever backend is selected.

use grax_core::{LabelId, PropMap, RelTypeId};
use grax_storage::{tables, Database, IndexReadProduct, TopologyReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn composite_key_consumers_preserve_prefix_order_and_counts() {
    assert_eq!(tables::SCHEMA_VERSION, 5);
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("fixed-consumers").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let database = owned.handle();
    let a = database
        .create_node(vec![LabelId(7)], PropMap::new())
        .unwrap();
    let b = database
        .create_node(vec![LabelId(7)], PropMap::new())
        .unwrap();
    let c = database
        .create_node(vec![LabelId(8)], PropMap::new())
        .unwrap();
    let d = database
        .create_node(vec![LabelId(7)], PropMap::new())
        .unwrap();

    let ab_type_2 = database
        .create_edge(a, b, RelTypeId(2), PropMap::new())
        .unwrap();
    let ab_type_1a = database
        .create_edge(a, b, RelTypeId(1), PropMap::new())
        .unwrap();
    let ab_type_1b = database
        .create_edge(a, b, RelTypeId(1), PropMap::new())
        .unwrap();
    let ba_type_3 = database
        .create_edge(b, a, RelTypeId(3), PropMap::new())
        .unwrap();
    let ac_type_1 = database
        .create_edge(a, c, RelTypeId(1), PropMap::new())
        .unwrap();
    let cb_type_1 = database
        .create_edge(c, b, RelTypeId(1), PropMap::new())
        .unwrap();
    let aa_type_2 = database
        .create_edge(a, a, RelTypeId(2), PropMap::new())
        .unwrap();

    let view = database.snapshot_read().unwrap();
    assert_eq!(
        view.out_cursor(a.get(), None, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        vec![
            (ab_type_1a.get(), b.get(), 1),
            (ab_type_1b.get(), b.get(), 1),
            (ac_type_1.get(), c.get(), 1),
            (ab_type_2.get(), b.get(), 2),
            (aa_type_2.get(), a.get(), 2),
        ]
    );
    assert_eq!(
        view.out_cursor(a.get(), Some(1), None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        vec![
            (ab_type_1a.get(), b.get(), 1),
            (ab_type_1b.get(), b.get(), 1),
            (ac_type_1.get(), c.get(), 1),
        ]
    );
    assert_eq!(
        view.in_cursor(b.get(), None, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        vec![
            (ab_type_1a.get(), a.get(), 1),
            (ab_type_1b.get(), a.get(), 1),
            (cb_type_1.get(), c.get(), 1),
            (ab_type_2.get(), a.get(), 2),
        ]
    );

    assert_eq!(
        view.pair(a.get(), b.get(), None, true).unwrap(),
        vec![
            (ab_type_1a.get(), 1),
            (ab_type_1b.get(), 1),
            (ab_type_2.get(), 2),
        ]
    );
    assert_eq!(
        view.pair(a.get(), b.get(), Some(1), true).unwrap(),
        vec![(ab_type_1a.get(), 1), (ab_type_1b.get(), 1)]
    );
    assert_eq!(
        view.pair(a.get(), b.get(), None, false).unwrap(),
        vec![(ba_type_3.get(), 3)]
    );

    assert_eq!(
        view.label_cursor(7, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        vec![a.get(), b.get(), d.get()]
    );
    assert_eq!(
        view.label_cursor(8, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        vec![c.get()]
    );

    assert_eq!(view.degree(a.get(), 0, None).unwrap(), 5);
    assert_eq!(view.degree(a.get(), 0, Some(1)).unwrap(), 3);
    assert_eq!(view.degree(a.get(), 0, Some(2)).unwrap(), 2);
    assert_eq!(view.degree(a.get(), 1, None).unwrap(), 2);
    assert_eq!(view.degree(a.get(), 1, Some(2)).unwrap(), 1);
    assert_eq!(view.degree(a.get(), 1, Some(3)).unwrap(), 1);
    assert_eq!(view.self_loop_degree(a.get(), None).unwrap(), 1);
    assert_eq!(view.self_loop_degree(a.get(), Some(2)).unwrap(), 1);
    assert_eq!(view.self_loop_degree(a.get(), Some(1)).unwrap(), 0);

    drop(view);
    owned.close().unwrap();
}
