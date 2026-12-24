//! A write transaction reads its own pending writes over the rows already stored: for every family
//! and every writer that can reach it, each reader the family supports agrees with an ordered map
//! that applies the same writes to the same stored rows. The map, not the engine, is the oracle.
//!
//! Cells that do not exist are left out on purpose. No neutral deleter exists for the seven
//! families outside the batch, and the session deletes only two families, so a writer that cannot
//! delete skips the delete and insert-then-delete operations. The three unit-valued families have
//! no distinguishable overwrite. Point reads of the adjacency, pair, label and property indexes go
//! through a batch only, and the pair, degree and self-loop families are scanned by the local
//! cursor only.

use std::{collections::BTreeMap, iter};

use grax_core::Value;

use crate::{
    kv::{
        batch::MutationBatch,
        codec::Codec,
        family::CfId,
        owner::DatabaseOwner,
        point::{PointRead, ValueGuard},
        traversal::{BorrowingCursor, BorrowingTraversal, TraversalBound, TraversalBounds},
        write::WriteSession,
    },
    order_key, tables,
};

use super::{
    fixtures::{
        commit_changes, fresh_owner, Owned, BATCH_EXTENDED, BATCH_FAMILIES, BATCH_TRAVERSAL,
        LOCAL_POINT_UNSUPPORTED, LOCAL_TRAVERSAL, SESSION_BLIND_DELETE, SESSION_BLIND_PUT,
    },
    scratch::ScratchDir,
    write::RocksWriteSession,
};

pub(super) type Entries = Vec<(Vec<u8>, Vec<u8>)>;
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Sorted positions that are stored before the transaction starts; the rest are pending only.
pub(super) const STORED: [usize; 4] = [1, 2, 3, 6];

const WORDS: [&str; 8] = ["a", "ab", "b", "ba", "c", "ca", "d", "e"];
const SMALL: [u32; 8] = [1, 255, 256, 65_535, 65_536, 1 << 24, u32::MAX - 1, u32::MAX];
const WIDE: [u64; 8] = [
    1,
    255,
    256,
    65_535,
    65_536,
    u32::MAX as u64,
    1 << 32,
    u64::MAX,
];
/// `(first, second)` pairs whose components carry into each other.
const PAIRS: [(u32, u32); 8] = [
    (1, 255),
    (1, 256),
    (255, 1),
    (256, 1),
    (65_535, 1),
    (65_536, 1),
    (u32::MAX, 0),
    (u32::MAX, u32::MAX),
];

fn bytes(key: &[u8]) -> Owned {
    Owned::Bytes(key.to_vec())
}

/// How many key sets `family` is run with: PropIndex repeats its roles across the index-id carry.
pub(super) fn sets(family: CfId) -> usize {
    1 + usize::from(family == CfId::PropIndex)
}

pub(super) fn keys(family: CfId, set: usize) -> Vec<Owned> {
    let prop = |index, generation, value: Value, node| {
        let order = order_key::encode(&value).unwrap();
        bytes(&tables::k_prop_index(index, generation, &order, node))
    };
    let mut keys: Vec<Owned> = match family {
        CfId::Meta | CfId::LabelFwd | CfId::ReltypeFwd | CfId::PropkeyFwd => {
            WORDS.map(Owned::Utf8).to_vec()
        }
        CfId::Nodes | CfId::Edges => WIDE.map(Owned::U64).to_vec(),
        CfId::LabelRev
        | CfId::ReltypeRev
        | CfId::PropkeyRev
        | CfId::StatLabelCount
        | CfId::StatReltypeCount
        | CfId::IndexNextGeneration
        | CfId::IndexJobs => SMALL.map(Owned::U32).to_vec(),
        CfId::OutAdj | CfId::InAdj => [
            (1, 1, 255),
            (1, 1, 256),
            (1, 255, u64::MAX),
            (1, 256, 0),
            (255, u32::MAX, u64::MAX),
            (256, 0, 0),
            (65_535, 1, 1),
            (65_536, 1, 1),
        ]
        .map(|(src, ty, edge)| bytes(&tables::k_out(src, ty, edge)))
        .to_vec(),
        CfId::OutPair => [
            (1, 1, 1, 255),
            (1, 1, 1, 256),
            (1, 1, 256, 0),
            (1, 256, 1, 1),
            (255, u64::MAX, 1, 1),
            (256, 0, 0, 0),
            (65_535, 1, 1, 1),
            (65_536, 1, 1, 1),
        ]
        .map(|(a, b, ty, edge)| bytes(&tables::k_pair(a, b, ty, edge)))
        .to_vec(),
        CfId::LabelIndex => [
            (1, 255),
            (1, 256),
            (1, u64::MAX),
            (255, 1),
            (256, 1),
            (65_535, 1),
            (65_536, 1),
            (u32::MAX, u64::MAX),
        ]
        .map(|(label, node)| bytes(&tables::k_label(label, node)))
        .to_vec(),
        CfId::SelfLoopDegree => [
            (1, 255),
            (1, 256),
            (255, u32::MAX),
            (256, 0),
            (65_535, 1),
            (65_536, 1),
            (u32::MAX as u64, 1),
            (u64::MAX, u32::MAX),
        ]
        .map(|(node, ty)| bytes(&tables::k_node_ty(node, ty)))
        .to_vec(),
        CfId::Degree => [
            (1, 0, 255),
            (1, 0, 256),
            (1, 1, 0),
            (255, 1, u32::MAX),
            (256, 0, 0),
            (65_535, 0, 1),
            (65_536, 1, 1),
            (u64::MAX, 1, u32::MAX),
        ]
        .map(|(node, dir, ty)| bytes(&tables::k_degree(node, dir, ty)))
        .to_vec(),
        CfId::IndexByDefinition => PAIRS
            .map(|(label, prop)| bytes(&tables::k_index_def(label, prop)))
            .to_vec(),
        CfId::IndexCatalog | CfId::StatIndexEntryCount | CfId::StatIndexDistinctCount => PAIRS
            .map(|(index, generation)| bytes(&tables::k_gen(index, generation)))
            .to_vec(),
        CfId::StatIndexValueCount => [
            (1, 1, 5),
            (1, 1, 300),
            (1, 2, 5),
            (1, 255, 5),
            (1, 256, 5),
            (255, 1, 5),
            (256, 1, 5),
            (65_536, 1, 5),
        ]
        .map(|(index, generation, value)| {
            let order = order_key::encode(&Value::Int(value)).unwrap();
            bytes(&[&tables::k_gen(index, generation)[..], &order].concat())
        })
        .to_vec(),
        // Sorted, the roles land so that live rows sit on both sides of each generation
        // boundary: tied order keys (nodes 1 and 256) in generations 1 and 2, a differing order
        // key in generation 2, and a pending insert in generation 256 right after a stored
        // generation 255 row.
        CfId::PropIndex if set == 1 => vec![
            prop(255, 1, Value::Int(5), 1),
            prop(255, 1, Value::Int(5), 256),
            prop(255, 255, Value::Int(5), 1),
            prop(255, 255, Value::Int(5), 256),
            prop(255, 256, Value::Int(5), 1),
            prop(255, 256, Value::Int(300), 2),
            prop(256, 1, Value::Int(5), 1),
            prop(256, 1, Value::Int(5), 256),
        ],
        CfId::PropIndex => vec![
            prop(1, 1, Value::Int(5), 1),
            prop(1, 1, Value::Int(5), 256),
            prop(1, 2, Value::Int(5), 1),
            prop(1, 2, Value::Int(5), 256),
            prop(1, 2, Value::Int(300), 2),
            prop(1, 255, Value::Int(5), 1),
            prop(1, 255, Value::Str("a".into()), 1),
            prop(1, 256, Value::Int(5), 1),
        ],
    };
    keys.sort_by_key(Owned::expected_bytes);
    assert!(
        keys.windows(2)
            .all(|pair| pair[0].expected_bytes() < pair[1].expected_bytes()),
        "{family:?}: keys are not distinct"
    );
    keys
}

pub(super) fn value(family: CfId, tag: u8) -> Owned {
    let n = u32::from(tag) + 1;
    match family.descriptor().value {
        Codec::U32 => Owned::U32(n * 1000),
        Codec::U64 => Owned::U64(u64::from(n) << 33),
        Codec::Utf8 => Owned::Utf8(["alpha", "beta", "gamma"][usize::from(tag)]),
        Codec::Unit => Owned::Unit,
        Codec::Fixed8 => bytes(&tables::k_gen(n, n)),
        Codec::Bytes => Owned::Bytes(vec![tag; 3 + usize::from(tag)]),
        other => unreachable!("{family:?} has a {other:?} value"),
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Writer {
    Session,
    Batch,
    CoreBatch,
}

fn is_core(family: CfId) -> bool {
    BATCH_FAMILIES.contains(&family) && !BATCH_EXTENDED.contains(&family)
}

pub(super) fn writers(family: CfId) -> Vec<Writer> {
    [
        (Writer::Session, SESSION_BLIND_PUT.contains(&family)),
        (Writer::Batch, BATCH_FAMILIES.contains(&family)),
        (Writer::CoreBatch, is_core(family)),
    ]
    .into_iter()
    .filter_map(|(writer, reaches)| reaches.then_some(writer))
    .collect()
}

#[derive(Clone, Copy)]
pub(super) enum Op {
    Put(usize, u8),
    Delete(usize),
}

pub(super) fn ops(family: CfId, writer: Writer) -> Vec<Op> {
    let mut ops = vec![Op::Put(0, 2), Op::Put(4, 2), Op::Put(7, 2)];
    if family.descriptor().value != Codec::Unit {
        ops.push(Op::Put(2, 1));
    }
    let deletes = match writer {
        Writer::Session => SESSION_BLIND_DELETE.contains(&family),
        Writer::Batch | Writer::CoreBatch => true,
    };
    if deletes {
        ops.extend([Op::Delete(3), Op::Put(5, 2), Op::Delete(5)]);
    }
    ops
}

pub(super) fn apply(
    session: &RocksWriteSession<'_>,
    writer: Writer,
    family: CfId,
    keys: &[Owned],
    ops: &[Op],
) {
    let mut batch = match writer {
        Writer::Session => None,
        Writer::Batch => Some(session.mutation_batch().unwrap()),
        Writer::CoreBatch => Some(session.mutation_batch_core_only().unwrap()),
    };
    for op in ops {
        match (*op, batch.as_mut()) {
            (Op::Put(at, tag), Some(batch)) => batch
                .blind_put(family, keys[at].logical(), value(family, tag).logical())
                .unwrap(),
            (Op::Put(at, tag), None) => session
                .blind_put(family, keys[at].logical(), value(family, tag).logical())
                .unwrap(),
            (Op::Delete(at), Some(batch)) => {
                batch.blind_delete(family, keys[at].logical()).unwrap()
            }
            (Op::Delete(at), None) => session.blind_delete(family, keys[at].logical()).unwrap(),
        }
    }
}

pub(super) fn model(family: CfId, keys: &[Owned], ops: &[Op]) -> Model {
    let mut rows: Model = STORED
        .iter()
        .map(|&at| (keys[at].expected_bytes(), value(family, 0).expected_bytes()))
        .collect();
    for op in ops {
        match *op {
            Op::Put(at, tag) => {
                rows.insert(
                    keys[at].expected_bytes(),
                    value(family, tag).expected_bytes(),
                );
            }
            Op::Delete(at) => {
                rows.remove(&keys[at].expected_bytes());
            }
        }
    }
    rows
}

fn scenario(
    family: CfId,
    writer: Writer,
    mut check: impl FnMut(&RocksWriteSession<'_>, &[Owned], &Model),
) {
    for set in 0..sets(family) {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let keys = keys(family, set);
        let stored: Vec<_> = STORED
            .iter()
            .map(|&at| (family, keys[at].clone(), value(family, 0)))
            .collect();
        commit_changes(&owner, &stored, &[]);

        let ops = ops(family, writer);
        let session = owner.begin_write().unwrap();
        apply(&session, writer, family, &keys, &ops);
        check(&session, &keys, &model(family, &keys, &ops));
        session.rollback();
    }
}

/// Up to three valid keys that were never written, each strictly between two written ones: the
/// key plus one as a big-endian integer, or for PropIndex (variable length) the key and a zero
/// byte. Where that lands on the next written key the position is skipped.
fn gaps(family: CfId, keys: &[Owned]) -> Vec<Owned> {
    let after = |key: &Owned| match key {
        Owned::U32(value) => value.checked_add(1).map(Owned::U32),
        Owned::U64(value) => value.checked_add(1).map(Owned::U64),
        Owned::Bytes(bytes) if family == CfId::PropIndex => {
            Some(Owned::Bytes([bytes.as_slice(), &[0]].concat()))
        }
        Owned::Bytes(bytes) => {
            let mut next = bytes.clone();
            let carried = next.iter_mut().rev().find(|byte| **byte != 0xFF)?;
            *carried += 1;
            let at = next.len() - bytes.iter().rev().take_while(|byte| **byte == 0xFF).count();
            next[at..].fill(0);
            Some(Owned::Bytes(next))
        }
        _ => None,
    };
    let valid: Vec<Owned> = keys
        .windows(2)
        .filter_map(|pair| {
            after(&pair[0]).filter(|gap| gap.expected_bytes() < pair[1].expected_bytes())
        })
        .collect();
    let mut picks = vec![0, valid.len() / 2, valid.len().saturating_sub(1)];
    picks.dedup();
    picks
        .iter()
        .filter_map(|&at| valid.get(at).cloned())
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum End {
    Open,
    In(usize),
    Ex(usize),
}

fn bound(end: End, keys: &[Owned]) -> TraversalBound<'_> {
    match end {
        End::Open => TraversalBound::Unbounded,
        End::In(at) => TraversalBound::Included(keys[at].logical()),
        End::Ex(at) => TraversalBound::Excluded(keys[at].logical()),
    }
}

fn between(rows: &Model, raw: &[Vec<u8>], start: End, end: End) -> Entries {
    rows.iter()
        .filter(|(key, _)| match start {
            End::Open => true,
            End::In(at) => **key >= raw[at],
            End::Ex(at) => **key > raw[at],
        })
        .filter(|(key, _)| match end {
            End::Open => true,
            End::In(at) => **key <= raw[at],
            End::Ex(at) => **key < raw[at],
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

pub(super) fn collect(cursor: &mut impl BorrowingCursor) -> Entries {
    let mut rows = Vec::new();
    while let Some(entry) = cursor.next_entry().unwrap() {
        rows.push((entry.key().to_vec(), entry.value().to_vec()));
    }
    rows
}

pub(super) fn present(guard: Option<impl ValueGuard>) -> Option<Vec<u8>> {
    guard.map(|guard| guard.as_bytes().to_vec())
}

#[test]
fn range_reads_show_pending_inserts_overwrites_and_deletes_over_persisted_rows_in_key_order() {
    let scanned = [
        CfId::Nodes,
        CfId::OutAdj,
        CfId::InAdj,
        CfId::LabelIndex,
        CfId::PropIndex,
        CfId::IndexCatalog,
        CfId::IndexJobs,
        CfId::OutPair,
        CfId::Degree,
        CfId::SelfLoopDegree,
    ];
    for family in scanned {
        for writer in writers(family) {
            scenario(family, writer, |session, written, rows| {
                let keys: Vec<Owned> = written
                    .iter()
                    .cloned()
                    .chain(gaps(family, written))
                    .collect();
                assert!(keys.len() > written.len(), "{family:?}: no gap key");
                let keys = keys.as_slice();
                let ends: Vec<End> = iter::once(End::Open)
                    .chain((0..keys.len()).flat_map(|at| [End::In(at), End::Ex(at)]))
                    .collect();
                let raw: Vec<_> = keys.iter().map(Owned::expected_bytes).collect();
                let batch = BATCH_TRAVERSAL
                    .contains(&family)
                    .then(|| session.mutation_batch().unwrap());
                let core_batch = (BATCH_TRAVERSAL.contains(&family) && is_core(family))
                    .then(|| session.mutation_batch_core_only().unwrap());
                let local = session.local_read();
                for &start in &ends {
                    for &end in &ends {
                        let bounds = TraversalBounds {
                            start: bound(start, keys),
                            end: bound(end, keys),
                        };
                        let expected = between(rows, &raw, start, end);
                        let case = format!("{family:?} {writer:?} {start:?}..{end:?}");
                        if let Some(batch) = &batch {
                            let mut cursor = batch.traverse(family, bounds).unwrap();
                            assert_eq!(collect(&mut cursor), expected, "{case}: batch");
                        }
                        if let Some(batch) = &core_batch {
                            let mut cursor = batch.traverse(family, bounds).unwrap();
                            assert_eq!(collect(&mut cursor), expected, "{case}: core-only batch");
                        }
                        if LOCAL_TRAVERSAL.contains(&family) {
                            let mut cursor = local.borrowing_traversal(family, bounds).unwrap();
                            assert_eq!(collect(&mut cursor), expected, "{case}: local");
                        }
                    }
                }
            });
        }
    }
}

#[test]
fn point_reads_show_pending_overwrites_and_deletes_over_persisted_rows() {
    for family in CfId::ALL {
        for writer in writers(family) {
            scenario(family, writer, |session, keys, rows| {
                let batch = BATCH_FAMILIES
                    .contains(&family)
                    .then(|| session.mutation_batch().unwrap());
                let core_batch =
                    is_core(family).then(|| session.mutation_batch_core_only().unwrap());
                let local = session.local_read();
                for key in keys {
                    let want = rows.get(&key.expected_bytes()).cloned();
                    let case = format!("{family:?} {writer:?} {:?}", key.expected_bytes());
                    if family == CfId::Nodes {
                        let got = session.point_get(family, key.logical()).unwrap();
                        assert_eq!(present(got), want, "{case}: session");
                    }
                    if !LOCAL_POINT_UNSUPPORTED.contains(&family) {
                        let got = local
                            .inspect_point(family, key.logical(), |value| {
                                Ok(value.map(<[u8]>::to_vec))
                            })
                            .unwrap();
                        assert_eq!(got, want, "{case}: local");
                    }
                    if let Some(batch) = &batch {
                        let got = batch.point_get(family, key.logical()).unwrap();
                        assert_eq!(present(got), want, "{case}: batch");
                    }
                    if let Some(batch) = &core_batch {
                        let got = batch.point_get(family, key.logical()).unwrap();
                        assert_eq!(present(got), want, "{case}: core-only batch");
                    }
                }
            });
        }
    }
}
