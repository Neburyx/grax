//! P1 oracle-parity gate (ADR-062): a fixed, deterministic sequence of ops applied to both the
//! `grax-testkit` `ModelGraph` oracle and a real `Database`, asserting the two report identical
//! exact graph statistics. This is a focused, hand-driven check on stats specifically — a fully
//! generalized proptest oracle harness (with op-id remapping between the model's chosen ids and
//! `Database`'s own sequential allocation) is a separate, bigger piece of infrastructure left for
//! the P1 gate-building slice (alongside the SIGKILL/crash and full-CRUD oracle gates).

use grax_storage::Database;
use grax_testkit::{
    oracle::{ModelGraph, Op},
    OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};

/// Apply the same op sequence to both the oracle and a real `Database`. Node/edge ids are chosen
/// by the driver in creation order so the model's ids and `Database`'s sequential allocation match
/// (this fixed, non-adversarial sequence never deletes-then-recreates in a way that would diverge).
#[test]
fn oracle_stats_match_database_stats() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("stats-parity").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    {
        let mut model = ModelGraph::new();

        let ops = vec![
            Op::AddNode {
                id: 0,
                labels: vec![1, 2],
            },
            Op::AddNode {
                id: 1,
                labels: vec![1],
            },
            Op::AddNode {
                id: 2,
                labels: vec![],
            },
            Op::AddEdge {
                id: 0,
                src: 0,
                dst: 1,
                ty: 7,
            },
            Op::AddEdge {
                id: 1,
                src: 1,
                dst: 2,
                ty: 7,
            },
            Op::AddEdge {
                id: 2,
                src: 0,
                dst: 2,
                ty: 9,
            },
            Op::RemoveLabel { node: 0, label: 2 },
            Op::DeleteEdge { id: 2 },
        ];

        // node/edge id -> what Database actually allocated, in the SAME creation order as `ops`.
        let mut db_node_id = std::collections::HashMap::new();
        let mut db_edge_id = std::collections::HashMap::new();

        for op in &ops {
            model.apply(op);
            match op {
                Op::AddNode { id, labels } => {
                    let real = db
                        .create_node(
                            labels.iter().map(|l| grax_core::LabelId(*l)).collect(),
                            Default::default(),
                        )
                        .unwrap();
                    db_node_id.insert(*id, real);
                }
                Op::AddEdge { id, src, dst, ty } => {
                    let real = db
                        .create_edge(
                            db_node_id[src],
                            db_node_id[dst],
                            grax_core::RelTypeId(*ty),
                            Default::default(),
                        )
                        .unwrap();
                    db_edge_id.insert(*id, real);
                }
                Op::RemoveLabel { node, label } => {
                    db.remove_label(db_node_id[node], grax_core::LabelId(*label))
                        .unwrap();
                }
                Op::DeleteEdge { id } => {
                    db.delete_edge(db_edge_id[id]).unwrap();
                }
                Op::SetProp { .. }
                | Op::RemoveProp { .. }
                | Op::AddLabel { .. }
                | Op::DeleteNode { .. } => {
                    unreachable!("not used in this fixed sequence")
                }
            }
        }

        assert_eq!(db.node_count().unwrap(), model.node_count(), "node_count");
        assert_eq!(db.edge_count().unwrap(), model.edge_count(), "edge_count");
        for label in [1u32, 2, 99] {
            assert_eq!(
                db.label_cardinality(grax_core::LabelId(label)).unwrap(),
                model.label_cardinality(label),
                "label_cardinality({label})"
            );
        }
        for ty in [7u32, 9, 123] {
            assert_eq!(
                db.reltype_count(grax_core::RelTypeId(ty)).unwrap(),
                model.reltype_count(ty),
                "reltype_count({ty})"
            );
        }
    }

    owned.close().unwrap();
}
