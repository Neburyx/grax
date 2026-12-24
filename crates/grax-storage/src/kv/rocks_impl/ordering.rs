//! Ordering evidence for all 25 families under the RocksDB selection.
//!
//! Each family's keys are written in an order that is not sorted, committed, and read back after a
//! reopen: through the neutral snapshot traversal for the families it exposes and through a raw
//! column-family iteration for the rest. The persisted keys must equal bytes built here without the
//! engine and without the codec, in an order defined by the keys' values, never by their bytes.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use grax_core::Value;
use proptest::prelude::*;
use proptest::test_runner::TestRunner;

use crate::kv::{
    batch::MutationBatch,
    codec::LogicalValue,
    family::CfId,
    ordering_cases::{
        check_frozen_order_keys, check_frozen_prop_index_keys, complete_ordering_proof_mapping,
        directed_fixed_pairs, directed_variable_pairs, expected_ordering_proof, frozen_order_keys,
        frozen_prop_index_keys, generated_fixed_key, validate_ordering_proof_mapping, FixedKey,
        FixedShape, OrderingProof, ScalarTextKind, VariableKey, FIXED_COMPOSITE_FAMILIES,
        SCALAR_TEXT_FAMILIES, U32_TRANSITIONS, U64_TRANSITIONS,
    },
    owner::DatabaseOwner,
    traversal::{SnapshotTraversal, TraversalBound, TraversalBounds},
    write::WriteSession,
};
use crate::{order_key, tables, StorageError};

use super::{
    definitions::column_family_name,
    fixtures::{
        collect_owned, fresh_owner, raw_rows, reopen, samples, Owned, SESSION_BLIND_PUT,
        SNAPSHOT_TRAVERSAL,
    },
    scratch::ScratchDir,
    traversal::Scan,
    RocksDatabaseOwner,
};

/// The nine families whose keys are `u32` or `u64`, spelled out independently of the descriptors.
const INTEGER_KEY_FAMILIES: [CfId; 9] = [
    CfId::Nodes,
    CfId::Edges,
    CfId::LabelRev,
    CfId::ReltypeRev,
    CfId::PropkeyRev,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::IndexNextGeneration,
    CfId::IndexJobs,
];

const TEXT_KEY_FAMILIES: [CfId; 4] = [
    CfId::Meta,
    CfId::LabelFwd,
    CfId::ReltypeFwd,
    CfId::PropkeyFwd,
];

/// The families the neutral snapshot traversal does not expose.
const RAW_ONLY_FAMILIES: [CfId; 7] = [
    CfId::LabelFwd,
    CfId::ReltypeFwd,
    CfId::PropkeyFwd,
    CfId::StatLabelCount,
    CfId::StatIndexEntryCount,
    CfId::StatIndexDistinctCount,
    CfId::IndexNextGeneration,
];

/// Prefixes of one another, different lengths and one to four byte scalars, so byte order and
/// scalar order can only agree if the bytes are UTF-8.
const TEXT_KEYS: [&str; 12] = [
    "",
    "a",
    "a\u{0}",
    "aa",
    "gra",
    "grax",
    "gráx",
    "z",
    "é",
    "\u{ffff}",
    "\u{10000}",
    "Z",
];

/// Big-endian bytes of the low `width` bytes of `value`, built by shifting rather than by the
/// standard conversions the codec uses.
fn be(value: u64, width: usize) -> Vec<u8> {
    (0..width)
        .map(|index| (value >> (8 * (width - 1 - index))) as u8)
        .collect()
}

/// One key of a family. `logical` is `None` for a row the engine's own commit writes.
struct Row {
    logical: Option<Owned>,
    key: Vec<u8>,
}

/// A family's rows in ascending key order.
struct Case {
    family: CfId,
    rows: Vec<Row>,
}

impl Case {
    fn expected(&self) -> Vec<Vec<u8>> {
        self.rows.iter().map(|row| row.key.clone()).collect()
    }
}

fn integer_case(family: CfId, kind: ScalarTextKind) -> Case {
    let mut values: Vec<u64> = match kind {
        ScalarTextKind::U32 => U32_TRANSITIONS
            .iter()
            .flat_map(|(low, high)| [u64::from(*low), u64::from(*high)])
            .chain([1, 0x0102_0304, 0x0403_0201])
            .collect(),
        _ => U64_TRANSITIONS
            .iter()
            .flat_map(|(low, high)| [*low, *high])
            .chain([1, 0x0102_0304_0506_0708, 0x0807_0605_0403_0201])
            .collect(),
    };
    values.sort_unstable();
    values.dedup();
    let wide = kind == ScalarTextKind::U64;
    Case {
        family,
        rows: values
            .into_iter()
            .map(|value| Row {
                logical: Some(if wide {
                    Owned::U64(value)
                } else {
                    Owned::U32(value as u32)
                }),
                key: be(value, if wide { 8 } else { 4 }),
            })
            .collect(),
    }
}

fn text_case(family: CfId) -> Case {
    let mut keys: Vec<(&'static str, bool)> = TEXT_KEYS.iter().map(|key| (*key, true)).collect();
    if family == CfId::Meta {
        keys.push((tables::M_COMMIT_SEQ, false));
    }
    keys.sort_by_key(|(key, _)| key.chars().collect::<Vec<char>>());
    Case {
        family,
        rows: keys
            .into_iter()
            .map(|(key, written)| Row {
                logical: written.then_some(Owned::Utf8(key)),
                key: key.as_bytes().to_vec(),
            })
            .collect(),
    }
}

/// The bytes of a fixed composite key, field by field, without the shared layout functions.
fn fixed_bytes(key: FixedKey) -> Vec<u8> {
    let fields: Vec<(u64, usize)> = match key {
        FixedKey::Out { node, ty, edge } => vec![(node, 8), (ty.into(), 4), (edge, 8)],
        FixedKey::Pair { src, dst, ty, edge } => {
            vec![(src, 8), (dst, 8), (ty.into(), 4), (edge, 8)]
        }
        FixedKey::Label { label, node } => vec![(label.into(), 4), (node, 8)],
        FixedKey::Degree { node, dir, ty } => vec![(node, 8), (dir.into(), 1), (ty.into(), 4)],
        FixedKey::NodeTy { node, ty } => vec![(node, 8), (ty.into(), 4)],
        FixedKey::IndexDef { label, prop } => vec![(label.into(), 4), (prop.into(), 4)],
        FixedKey::Generation { index, generation } => {
            vec![(index.into(), 4), (generation.into(), 4)]
        }
    };
    fields
        .into_iter()
        .flat_map(|(value, width)| be(value, width))
        .collect()
}

fn fixed_case(family: CfId, shape: FixedShape, keys: Vec<FixedKey>) -> Case {
    let mut keys = keys;
    assert!(keys.iter().all(|key| key.shape() == shape), "{family:?}");
    keys.sort_by(|left, right| left.semantic_compare(*right).unwrap());
    keys.dedup_by(|left, right| left.semantic_compare(*right).unwrap() == Ordering::Equal);
    Case {
        family,
        rows: keys
            .into_iter()
            .map(|key| {
                let bytes = fixed_bytes(key);
                assert_eq!(
                    key.bytes().as_slice(),
                    bytes.as_slice(),
                    "{family:?}: the shared layout function disagrees with the field-wise bytes for {key:?}"
                );
                Row {
                    logical: Some(Owned::Bytes(bytes.clone())),
                    key: bytes,
                }
            })
            .collect(),
    }
}

fn prop_index_case() -> Case {
    let mut keys: Vec<VariableKey> = directed_variable_pairs()
        .into_iter()
        .flat_map(|(left, right)| [left, right])
        .chain(frozen_prop_index_keys().into_iter().map(|(key, _)| key))
        .collect();
    keys.sort_by(VariableKey::semantic_compare);
    keys.dedup_by(|left, right| left.semantic_compare(right) == Ordering::Equal);
    let rows: Vec<Row> = keys
        .into_iter()
        .map(|key| {
            let order_key = crate::order_key::encode(&key.value).unwrap();
            let bytes: Vec<u8> = [
                be(key.index.into(), 4),
                be(key.generation.into(), 4),
                order_key,
                be(key.node, 8),
            ]
            .concat();
            assert_eq!(
                key.bytes().unwrap(),
                bytes,
                "prop_index: the shared layout function disagrees with the field-wise bytes for {key:?}"
            );
            Row {
                logical: Some(Owned::Bytes(bytes.clone())),
                key: bytes,
            }
        })
        .collect();
    assert!(
        rows.windows(2).all(|pair| pair[0].key < pair[1].key),
        "prop_index: semantically distinct keys must have strictly ascending distinct bytes"
    );
    for (key, frozen) in frozen_prop_index_keys() {
        assert!(
            rows.iter().any(|row| row.key == frozen),
            "prop_index: the frozen bytes for {key:?} are not among the expected rows"
        );
    }
    Case {
        family: CfId::PropIndex,
        rows,
    }
}

/// The `prop_index` keys without their node, one row for each index, generation and value.
fn value_count_case() -> Case {
    let mut keys: Vec<VariableKey> = directed_variable_pairs()
        .into_iter()
        .flat_map(|(left, right)| [left, right])
        .map(|key| VariableKey { node: 0, ..key })
        .collect();
    keys.sort_by(VariableKey::semantic_compare);
    keys.dedup_by(|left, right| left.semantic_compare(right) == Ordering::Equal);
    let rows = keys
        .into_iter()
        .map(|key| {
            let bytes = [
                be(key.index.into(), 4),
                be(key.generation.into(), 4),
                crate::order_key::encode(&key.value).unwrap(),
            ]
            .concat();
            Row {
                logical: Some(Owned::Bytes(bytes.clone())),
                key: bytes,
            }
        })
        .collect();
    Case {
        family: CfId::StatIndexValueCount,
        rows,
    }
}

fn case(family: CfId) -> Case {
    match expected_ordering_proof(family).expect("every family has an ordering disposition") {
        OrderingProof::ScalarText(ScalarTextKind::Utf8) => text_case(family),
        OrderingProof::ScalarText(kind) => integer_case(family, kind),
        OrderingProof::FixedComposite(shape) => fixed_case(
            family,
            shape,
            directed_fixed_pairs(shape)
                .into_iter()
                .flat_map(|(left, right)| [left, right])
                .collect(),
        ),
        OrderingProof::VariablePropertyIndex => prop_index_case(),
        OrderingProof::VariableValueCount => value_count_case(),
    }
}

/// Indices into a sorted list in an order that is neither ascending nor descending: alternately the
/// last and the first of what remains.
fn insertion_order(len: usize) -> Vec<usize> {
    let (mut low, mut high) = (0, len);
    let mut order = Vec::with_capacity(len);
    while low < high {
        high -= 1;
        order.push(high);
        if low < high {
            order.push(low);
            low += 1;
        }
    }
    order
}

/// The first mismatch between the keys the engine returned and the expected ascending keys.
fn check_order(family: CfId, persisted: &[Vec<u8>], expected: &[Vec<u8>]) -> Result<(), String> {
    if let Some(at) =
        (0..persisted.len().max(expected.len())).find(|at| persisted.get(*at) != expected.get(*at))
    {
        return Err(format!(
            "{family:?}: persisted key {at} is {:?}, expected {:?} ({} persisted, {} expected)",
            persisted.get(at),
            expected.get(at),
            persisted.len(),
            expected.len()
        ));
    }
    if !persisted.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err(format!("{family:?}: keys are not strictly ascending bytes"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReadPath {
    Neutral,
    Raw,
}

fn sample_value(family: CfId) -> Owned {
    samples()
        .into_iter()
        .find(|sample| sample.family == family)
        .unwrap()
        .value
}

fn write_cases(owner: &RocksDatabaseOwner, cases: &[Case]) {
    let session = owner.begin_write().unwrap();
    for case in cases {
        for index in insertion_order(case.rows.len()) {
            let Some(key) = &case.rows[index].logical else {
                continue;
            };
            let value = sample_value(case.family);
            if SESSION_BLIND_PUT.contains(&case.family) {
                session
                    .blind_put(case.family, key.logical(), value.logical())
                    .unwrap();
            } else {
                session
                    .mutation_batch()
                    .unwrap()
                    .blind_put(case.family, key.logical(), value.logical())
                    .unwrap();
            }
        }
    }
    session.commit().unwrap();
}

/// Writes the families' keys unsorted, reopens the store, reads each family back and checks its
/// order against the expectation. Returns the read path each family took.
fn prove(families: &[CfId]) -> Vec<(CfId, ReadPath)> {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let cases: Vec<Case> = families.iter().map(|family| case(*family)).collect();
    for case in &cases {
        let len = case.rows.len();
        assert!(
            len >= 3,
            "{:?} needs three keys to be unsorted",
            case.family
        );
        let order = insertion_order(len);
        assert_ne!(order, (0..len).collect::<Vec<_>>(), "{:?}", case.family);
        assert_ne!(
            order,
            (0..len).rev().collect::<Vec<_>>(),
            "{:?}",
            case.family
        );
    }
    write_cases(&owner, &cases);
    drop(owner);

    let owner = reopen(&dir);
    let snapshot = owner.begin_read().unwrap();
    cases
        .iter()
        .map(|case| {
            let raw: Vec<Vec<u8>> = raw_rows(&owner.inner, case.family)
                .into_iter()
                .map(|(key, _)| key)
                .collect();
            let expected = case.expected();
            let path = match snapshot.traverse(case.family, TraversalBounds::UNBOUNDED) {
                Ok(mut cursor) => {
                    let neutral: Vec<Vec<u8>> = collect_owned(&mut cursor)
                        .into_iter()
                        .map(|(key, _)| key)
                        .collect();
                    assert_eq!(neutral, raw, "{:?}: traversal and raw order", case.family);
                    ReadPath::Neutral
                }
                Err(StorageError::Codec(text)) => {
                    assert_eq!(
                        text,
                        format!(
                            "snapshot traversal is unsupported for family {}",
                            case.family.descriptor().name
                        )
                    );
                    ReadPath::Raw
                }
                Err(other) => panic!("{:?}: unexpected traversal error {other:?}", case.family),
            };
            check_order(case.family, &raw, &expected).unwrap_or_else(|error| panic!("{error}"));
            (case.family, path)
        })
        .collect()
}

#[test]
fn ordering_inventory_closes_all_25_families_with_the_18_and_7_split() {
    validate_ordering_proof_mapping(&complete_ordering_proof_mapping(), &CfId::ALL).unwrap();

    let fixed: Vec<CfId> = FIXED_COMPOSITE_FAMILIES
        .iter()
        .map(|(family, _, _)| *family)
        .collect();
    let groups: [&[CfId]; 5] = [
        &INTEGER_KEY_FAMILIES,
        &TEXT_KEY_FAMILIES,
        &fixed,
        &[CfId::PropIndex],
        &[CfId::StatIndexValueCount],
    ];
    let mut grouped: Vec<CfId> = groups.concat();
    assert_eq!(grouped.len(), 25);
    grouped.sort_by_key(|family| CfId::ALL.iter().position(|each| each == family));
    assert_eq!(grouped, CfId::ALL);

    let integer_by_descriptor: Vec<CfId> = CfId::ALL
        .into_iter()
        .filter(|family| {
            matches!(
                family.descriptor().key,
                crate::kv::codec::Codec::U32 | crate::kv::codec::Codec::U64
            )
        })
        .collect();
    assert_eq!(integer_by_descriptor.len(), 9);
    assert!(integer_by_descriptor
        .iter()
        .all(|family| INTEGER_KEY_FAMILIES.contains(family)));

    let paths = prove(&CfId::ALL);
    assert_eq!(paths.len(), 25);
    let neutral: Vec<CfId> = paths
        .iter()
        .filter(|(_, path)| *path == ReadPath::Neutral)
        .map(|(family, _)| *family)
        .collect();
    let raw: Vec<CfId> = paths
        .iter()
        .filter(|(_, path)| *path == ReadPath::Raw)
        .map(|(family, _)| *family)
        .collect();
    assert_eq!(neutral.len(), 18);
    assert!(neutral
        .iter()
        .all(|family| SNAPSHOT_TRAVERSAL.contains(family)));
    assert_eq!(raw.len(), 7);
    assert!(raw.iter().all(|family| RAW_ONLY_FAMILIES.contains(family)));
    assert_eq!(
        INTEGER_KEY_FAMILIES
            .iter()
            .filter(|family| neutral.contains(family))
            .count(),
        7
    );
}

#[test]
fn ordering_nine_integer_key_families_are_big_endian_in_numeric_order() {
    prove(&INTEGER_KEY_FAMILIES);
}

#[test]
fn ordering_text_key_families_follow_utf8_scalar_order() {
    prove(&TEXT_KEY_FAMILIES);
}

#[test]
fn ordering_fixed_composite_families_match_field_order_and_the_shared_layout() {
    let fixed: Vec<CfId> = FIXED_COMPOSITE_FAMILIES
        .iter()
        .map(|(family, _, _)| *family)
        .collect();
    prove(&fixed);
}

#[test]
fn ordering_prop_index_follows_value_order_and_the_shared_layout() {
    prove(&[CfId::PropIndex]);
}

#[test]
fn ordering_value_count_keys_follow_value_order() {
    prove(&[CfId::StatIndexValueCount]);
}

#[test]
fn ordering_prop_index_frozen_bytes_are_the_persisted_keys() {
    check_frozen_order_keys(&frozen_order_keys()).unwrap();
    check_frozen_prop_index_keys(&frozen_prop_index_keys()).unwrap();

    let persisted_case = case(CfId::PropIndex);
    for (_, frozen) in frozen_prop_index_keys() {
        assert!(persisted_case.rows.iter().any(|row| row.key == frozen));
    }
    prove(&[CfId::PropIndex]);
}

/// The key `step` away in the last field, if that field does not overflow.
fn neighbour(key: FixedKey, step: i8) -> Option<FixedKey> {
    let wide = |value: u64| value.checked_add_signed(step.into());
    let narrow = |value: u32| value.checked_add_signed(step.into());
    Some(match key {
        FixedKey::Out { node, ty, edge } => FixedKey::Out {
            node,
            ty,
            edge: wide(edge)?,
        },
        FixedKey::Pair { src, dst, ty, edge } => FixedKey::Pair {
            src,
            dst,
            ty,
            edge: wide(edge)?,
        },
        FixedKey::Label { label, node } => FixedKey::Label {
            label,
            node: wide(node)?,
        },
        FixedKey::Degree { node, dir, ty } => FixedKey::Degree {
            node,
            dir,
            ty: narrow(ty)?,
        },
        FixedKey::NodeTy { node, ty } => FixedKey::NodeTy {
            node,
            ty: narrow(ty)?,
        },
        FixedKey::IndexDef { label, prop } => FixedKey::IndexDef {
            label,
            prop: narrow(prop)?,
        },
        FixedKey::Generation { index, generation } => FixedKey::Generation {
            index,
            generation: narrow(generation)?,
        },
    })
}

fn semantic(left: FixedKey, right: FixedKey) -> Ordering {
    left.semantic_compare(right).unwrap()
}

/// A range end: the key, and whether the range includes it. `None` is unbounded.
type End = Option<(FixedKey, bool)>;

fn traversal_bound(end: Option<&(Vec<u8>, bool)>) -> TraversalBound<'_> {
    match end {
        None => TraversalBound::Unbounded,
        Some((bytes, true)) => TraversalBound::Included(LogicalValue::Bytes(bytes)),
        Some((bytes, false)) => TraversalBound::Excluded(LogicalValue::Bytes(bytes)),
    }
}

/// The keys one bounded read yields. A family without a snapshot traversal is read by the
/// adapter's scan over a raw iterator, which encodes and enforces the ends the same way.
fn range_keys(owner: &RocksDatabaseOwner, family: CfId, start: End, end: End) -> Vec<Vec<u8>> {
    let encoded = |end: End| end.map(|(key, included)| (fixed_bytes(key), included));
    let (start, end) = (encoded(start), encoded(end));
    let bounds = TraversalBounds {
        start: traversal_bound(start.as_ref()),
        end: traversal_bound(end.as_ref()),
    };
    let mut keys = Vec::new();
    if SNAPSHOT_TRAVERSAL.contains(&family) {
        let snapshot = owner.begin_read().unwrap();
        let mut cursor = snapshot.traverse(family, bounds).unwrap();
        keys.extend(collect_owned(&mut cursor).into_iter().map(|(key, _)| key));
    } else {
        let handle = owner.inner.cf_handle(column_family_name(family)).unwrap();
        let mut iter = owner.inner.raw_iterator_cf(&handle);
        let mut scan = Scan::new(family, bounds, std::sync::Arc::default()).unwrap();
        while let Some(entry) = scan.step(&mut iter).unwrap() {
            keys.push(entry.key().to_vec());
        }
    }
    keys
}

#[test]
fn ordering_fixed_composite_ranges_hold_for_every_bound_kind() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let stored: Vec<(CfId, FixedShape, Vec<FixedKey>)> = FIXED_COMPOSITE_FAMILIES
        .iter()
        .map(|(family, shape, _)| {
            let mut keys: Vec<FixedKey> = directed_fixed_pairs(*shape)
                .into_iter()
                .flat_map(|(left, right)| [left, right])
                .collect();
            keys.sort_by(|left, right| semantic(*left, *right));
            keys.dedup_by(|left, right| semantic(*left, *right) == Ordering::Equal);
            (*family, *shape, keys)
        })
        .collect();
    let cases: Vec<Case> = stored
        .iter()
        .map(|(family, shape, keys)| fixed_case(*family, *shape, keys.clone()))
        .collect();
    write_cases(&owner, &cases);
    drop(owner);
    let owner = reopen(&dir);

    let mut scanned = Vec::new();
    for (family, shape, keys) in &stored {
        let (family, count) = (*family, keys.len());
        if !SNAPSHOT_TRAVERSAL.contains(&family) {
            assert!(matches!(
                owner
                    .begin_read()
                    .unwrap()
                    .traverse(family, TraversalBounds::UNBOUNDED),
                Err(StorageError::Codec(_))
            ));
            scanned.push(family);
        }
        let middle = [keys[count / 2], keys[count / 2 + 1]];
        let mut ends = vec![
            keys[0],
            keys[1],
            middle[0],
            middle[1],
            keys[count - 2],
            keys[count - 1],
            generated_fixed_key(*shape, 7, 0, 0, 7, 0, 0),
            generated_fixed_key(*shape, 7, u64::MAX, u64::MAX, 7, u32::MAX, 1),
        ];
        ends.extend(
            middle
                .into_iter()
                .flat_map(|key| [neighbour(key, -1), neighbour(key, 1)])
                .flatten(),
        );
        ends.sort_by(|left, right| semantic(*left, *right));
        ends.dedup_by(|left, right| semantic(*left, *right) == Ordering::Equal);
        assert!(
            ends.iter().any(|end| keys
                .iter()
                .all(|key| semantic(*key, *end) != Ordering::Equal)),
            "{family:?}: every endpoint is a stored key"
        );

        let choices: Vec<End> = std::iter::once(None)
            .chain(
                ends.iter()
                    .flat_map(|key| [Some((*key, true)), Some((*key, false))]),
            )
            .collect();
        let mut ranges: Vec<(End, End)> = choices
            .iter()
            .flat_map(|start| choices.iter().map(|end| (*start, *end)))
            .collect();
        ranges.extend(keys.iter().flat_map(|key| {
            [true, false].into_iter().flat_map(|included| {
                let end = Some((*key, included));
                [(end, None), (None, end)]
            })
        }));

        for (start, end) in ranges {
            let after_start = |key: FixedKey| match start {
                None => true,
                Some((from, true)) => semantic(key, from) != Ordering::Less,
                Some((from, false)) => semantic(key, from) == Ordering::Greater,
            };
            let before_end = |key: FixedKey| match end {
                None => true,
                Some((to, true)) => semantic(key, to) != Ordering::Greater,
                Some((to, false)) => semantic(key, to) == Ordering::Less,
            };
            let expected: Vec<Vec<u8>> = keys
                .iter()
                .filter(|key| after_start(**key) && before_end(**key))
                .map(|key| fixed_bytes(*key))
                .collect();
            assert_eq!(
                range_keys(&owner, family, start, end),
                expected,
                "{family:?}: start {start:?}, end {end:?}"
            );
        }
    }
    assert_eq!(
        scanned,
        [CfId::StatIndexEntryCount, CfId::StatIndexDistinctCount]
    );
}

/// Mostly boundary values, so two generated keys often agree on their leading fields.
fn wide_field() -> impl Strategy<Value = u64> {
    prop_oneof![
        Just(0),
        Just(0xff),
        Just(0x100),
        Just(u64::MAX),
        any::<u64>()
    ]
}

fn narrow_field() -> impl Strategy<Value = u32> {
    prop_oneof![
        Just(0),
        Just(0xff),
        Just(0x100),
        Just(u32::MAX),
        any::<u32>()
    ]
}

/// The fields every shape picks its key from.
fn key_fields() -> impl Strategy<Value = (u64, u64, u64, u32, u32, u8)> {
    (
        wide_field(),
        wide_field(),
        wide_field(),
        narrow_field(),
        narrow_field(),
        0_u8..=1,
    )
}

#[test]
fn ordering_generated_composite_pairs_are_persisted_in_field_order() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let mut runner = TestRunner::new(ProptestConfig::with_cases(64));
    runner
        .run(&(key_fields(), key_fields()), |(left, right)| {
            let pairs = FIXED_COMPOSITE_FAMILIES.map(|(family, shape, _)| {
                let key = |f: (u64, u64, u64, u32, u32, u8)| {
                    generated_fixed_key(shape, f.0, f.1, f.2, f.3, f.4, f.5)
                };
                (family, [key(left), key(right)])
            });
            let written = |keys: &[FixedKey; 2]| -> BTreeSet<Vec<u8>> {
                keys.iter()
                    .map(|key| key.bytes().as_slice().to_vec())
                    .collect()
            };

            let session = owner.begin_write().unwrap();
            for (family, keys) in &pairs {
                for bytes in written(keys) {
                    session
                        .mutation_batch()
                        .unwrap()
                        .blind_put(
                            *family,
                            LogicalValue::Bytes(&bytes),
                            sample_value(*family).logical(),
                        )
                        .unwrap();
                }
            }
            session.commit().unwrap();

            let persisted: Vec<Vec<Vec<u8>>> = pairs
                .iter()
                .map(|(family, _)| {
                    raw_rows(&owner.inner, *family)
                        .into_iter()
                        .map(|(key, _)| key)
                        .collect()
                })
                .collect();

            let session = owner.begin_write().unwrap();
            for (family, keys) in &pairs {
                for bytes in written(keys) {
                    session
                        .mutation_batch()
                        .unwrap()
                        .blind_delete(*family, LogicalValue::Bytes(&bytes))
                        .unwrap();
                }
            }
            session.commit().unwrap();

            for ((family, keys), persisted) in pairs.iter().zip(persisted) {
                let mut ordered = keys.to_vec();
                ordered.sort_by(|left, right| semantic(*left, *right));
                ordered.dedup_by(|left, right| semantic(*left, *right) == Ordering::Equal);
                let expected: Vec<Vec<u8>> = ordered.into_iter().map(fixed_bytes).collect();
                prop_assert_eq!(persisted, expected, "{:?}: {:?}", family, keys);
            }
            Ok(())
        })
        .unwrap();
}

/// Writes each family's keys in one commit and returns, per family, those keys in the order the
/// engine holds them. Rows of other writes are left out, so one store serves many generated cases.
fn persisted_order(
    owner: &RocksDatabaseOwner,
    writes: &[(CfId, Vec<LogicalValue<'_>>)],
) -> Vec<Vec<Vec<u8>>> {
    let session = owner.begin_write().unwrap();
    for (family, keys) in writes {
        let value = sample_value(*family);
        for key in keys {
            if SESSION_BLIND_PUT.contains(family) {
                session.blind_put(*family, *key, value.logical()).unwrap();
            } else {
                session
                    .mutation_batch()
                    .unwrap()
                    .blind_put(*family, *key, value.logical())
                    .unwrap();
            }
        }
    }
    session.commit().unwrap();

    writes
        .iter()
        .map(|(family, keys)| {
            let codec = family.descriptor().key;
            let written: BTreeSet<Vec<u8>> = keys
                .iter()
                .map(|key| codec.encode(*key).unwrap().as_bytes().to_vec())
                .collect();
            raw_rows(&owner.inner, *family)
                .into_iter()
                .map(|(key, _)| key)
                .filter(|key| written.contains(key))
                .collect()
        })
        .collect()
}

fn indexed_value() -> impl Strategy<Value = Value> {
    let finite = any::<f64>().prop_filter("finite", |value| value.is_finite());
    prop_oneof![
        any::<bool>().prop_map(Value::Bool),
        Just(Value::Int(1)),
        Just(Value::Float(1.0)),
        any::<i64>().prop_map(Value::Int),
        finite.prop_map(Value::Float),
        "[a\u{0}]{0,3}".prop_map(Value::Str),
        ".{0,24}".prop_map(Value::Str),
    ]
}

fn variable_key() -> impl Strategy<Value = VariableKey> {
    (
        narrow_field(),
        narrow_field(),
        indexed_value(),
        wide_field(),
    )
        .prop_map(|(index, generation, value, node)| VariableKey {
            index,
            generation,
            value,
            node,
        })
}

#[test]
fn ordering_generated_prop_index_pairs_are_persisted_in_value_order() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let mut runner = TestRunner::new(ProptestConfig::with_cases(96));
    runner
        .run(&(variable_key(), variable_key()), |(left, right)| {
            let bytes = [left.bytes().unwrap(), right.bytes().unwrap()];
            let writes = [(
                CfId::PropIndex,
                bytes.iter().map(|key| LogicalValue::Bytes(key)).collect(),
            )];
            let persisted = persisted_order(&owner, &writes);

            let expected = match left.semantic_compare(&right) {
                Ordering::Less => vec![bytes[0].clone(), bytes[1].clone()],
                Ordering::Equal => vec![bytes[0].clone()],
                Ordering::Greater => vec![bytes[1].clone(), bytes[0].clone()],
            };
            prop_assert_eq!(&persisted[0], &expected, "{:?} and {:?}", left, right);
            Ok(())
        })
        .unwrap();
}

fn scalar_text() -> impl Strategy<Value = String> {
    prop_oneof![Just(String::new()), "[a\u{0}é]{0,3}", ".{0,24}"]
        .prop_filter("the engine's own key", |text| text != tables::M_COMMIT_SEQ)
}

#[test]
fn ordering_generated_scalar_and_text_pairs_are_persisted_in_value_order() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let mut runner = TestRunner::new(ProptestConfig::with_cases(64));
    let strategy = (
        (narrow_field(), narrow_field()),
        (wide_field(), wide_field()),
        (scalar_text(), scalar_text()),
    );
    runner
        .run(&strategy, |(narrow, wide, text)| {
            let writes = SCALAR_TEXT_FAMILIES.map(|(family, kind, _)| {
                let keys = match kind {
                    ScalarTextKind::U32 => {
                        vec![LogicalValue::U32(narrow.0), LogicalValue::U32(narrow.1)]
                    }
                    ScalarTextKind::U64 => {
                        vec![LogicalValue::U64(wide.0), LogicalValue::U64(wide.1)]
                    }
                    ScalarTextKind::Utf8 => {
                        vec![LogicalValue::Utf8(&text.0), LogicalValue::Utf8(&text.1)]
                    }
                };
                (family, keys)
            });
            let persisted = persisted_order(&owner, &writes);

            for ((family, kind, _), persisted) in SCALAR_TEXT_FAMILIES.into_iter().zip(persisted) {
                let expected: Vec<Vec<u8>> = match kind {
                    ScalarTextKind::U32 => BTreeSet::from([narrow.0, narrow.1])
                        .into_iter()
                        .map(|value| be(value.into(), 4))
                        .collect(),
                    ScalarTextKind::U64 => BTreeSet::from([wide.0, wide.1])
                        .into_iter()
                        .map(|value| be(value, 8))
                        .collect(),
                    ScalarTextKind::Utf8 => {
                        let mut ordered = vec![&text.0, &text.1];
                        ordered.sort_by_key(|value| value.chars().collect::<Vec<char>>());
                        ordered.dedup();
                        ordered
                            .into_iter()
                            .map(|value| value.as_bytes().to_vec())
                            .collect()
                    }
                };
                prop_assert_eq!(persisted, expected, "{:?}", family);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordering_prop_index_prefix_bounds_sort_around_a_complete_key() {
    let complete = VariableKey {
        index: 7,
        generation: 9,
        value: Value::Str("a\0b".into()),
        node: 11,
    }
    .bytes()
    .unwrap();
    let generation = |generation| tables::k_gen(7, generation).to_vec();
    let under = |prefix: Vec<u8>| [generation(9), prefix].concat();
    let string_domain = under(order_key::type_domain_lower(&Value::Str(String::new())).unwrap());
    let string_prefix = under(order_key::encode_string_prefix("a"));
    let nul_prefix = under(order_key::encode_string_prefix("a\0"));
    let past_prefix = order_key::successor(&string_prefix).unwrap();
    let expected = vec![
        generation(9),
        string_domain,
        string_prefix,
        nul_prefix,
        complete,
        past_prefix,
        generation(10),
    ];

    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let writes = [(
        CfId::PropIndex,
        insertion_order(expected.len())
            .into_iter()
            .map(|at| LogicalValue::Bytes(&expected[at]))
            .collect(),
    )];
    assert_eq!(persisted_order(&owner, &writes)[0], expected);
}

/// The keys a snapshot traversal of `family` yields between the two ends.
fn traversed(
    owner: &RocksDatabaseOwner,
    family: CfId,
    start: TraversalBound<'_>,
    end: TraversalBound<'_>,
) -> Vec<Vec<u8>> {
    let snapshot = owner.begin_read().unwrap();
    let mut cursor = snapshot
        .traverse(family, TraversalBounds { start, end })
        .unwrap();
    collect_owned(&mut cursor)
        .into_iter()
        .map(|(key, _)| key)
        .collect()
}

#[test]
fn ordering_prop_index_ranges_return_the_listed_keys() {
    use Value::{Bool, Float, Int};
    let key = |generation, value, node| VariableKey {
        index: 7,
        generation,
        value,
        node,
    };
    let text = |value: &str| Value::Str(value.into());
    // In semantic order, so each range below is a span of positions in this list.
    let keys = vec![
        key(8, text("z"), u64::MAX),
        key(9, Bool(false), 0),
        key(9, Bool(false), 2),
        key(9, Bool(true), u64::MAX),
        key(9, Float(f64::NEG_INFINITY), 0),
        key(9, Int(i64::MIN), 0),
        key(9, Int(-1), 0),
        key(9, Int(0), 0),
        key(9, Int(0), u64::MAX),
        key(9, Int(1), 0),
        key(9, Int(i64::MAX), u64::MAX),
        key(9, Float(f64::INFINITY), 0),
        key(9, Float(f64::NAN), u64::MAX),
        key(9, text(""), 0),
        key(9, text("a"), 0),
        key(9, text("a"), u64::MAX),
        key(9, text("a\0"), 0),
        key(9, text("aa"), 0),
        key(9, text("b"), 0),
        key(9, text("carry"), 0xff),
        key(9, text("carry"), 0x100),
        key(10, Bool(false), 0),
        key(u32::MAX, text("x"), 0),
        VariableKey {
            index: 8,
            generation: 0,
            value: Bool(false),
            node: 0,
        },
    ];
    assert!(keys
        .windows(2)
        .all(|pair| pair[0].semantic_compare(&pair[1]) == Ordering::Less));
    let stored: Vec<Vec<u8>> = keys.iter().map(|key| key.bytes().unwrap()).collect();

    let complete = |value, node| key(9, value, node).bytes().unwrap();
    let generation = |index, generation| tables::k_gen(index, generation).to_vec();
    let under = |prefix: Vec<u8>| [generation(7, 9), prefix].concat();
    let domain = |value: Value| {
        (
            under(order_key::type_domain_lower(&value).unwrap()),
            under(order_key::type_domain_upper(&value).unwrap()),
        )
    };
    let (bool_lo, bool_hi) = domain(Bool(false));
    let (number_lo, number_hi) = domain(Int(0));
    let (string_lo, string_hi) = domain(text(""));
    let prefix_lo = under(order_key::encode_string_prefix("a"));
    let prefix_hi = order_key::successor(&prefix_lo).unwrap();
    let (generation_lo, generation_hi) = (generation(7, 9), generation(7, 10));
    let (rollover_lo, rollover_hi) = (generation(7, u32::MAX), generation(8, 0));
    let zero_lo = complete(Int(0), 0);
    let zero_hi = complete(Float(-0.0), u64::MAX);
    let false_lo = complete(Bool(false), 0);
    let false_hi = complete(Bool(false), 2);
    let nul = complete(text("a\0"), 0);
    let carry_lo = complete(text("carry"), 0xff);
    let carry_hi = complete(text("carry"), 0x100);

    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let writes = [(
        CfId::PropIndex,
        insertion_order(stored.len())
            .into_iter()
            .map(|at| LogicalValue::Bytes(&stored[at]))
            .collect(),
    )];
    persisted_order(&owner, &writes);
    drop(owner);
    let owner = reopen(&dir);

    use TraversalBound::Unbounded as Un;
    fn incl(key: &[u8]) -> TraversalBound<'_> {
        TraversalBound::Included(LogicalValue::Bytes(key))
    }
    fn excl(key: &[u8]) -> TraversalBound<'_> {
        TraversalBound::Excluded(LogicalValue::Bytes(key))
    }
    let cases = [
        ("unbounded", Un, Un, 0..24),
        (
            "target generation",
            incl(&generation_lo),
            excl(&generation_hi),
            1..21,
        ),
        ("bool type domain", incl(&bool_lo), excl(&bool_hi), 1..4),
        (
            "number type domain",
            incl(&number_lo),
            excl(&number_hi),
            4..13,
        ),
        (
            "string type domain",
            incl(&string_lo),
            excl(&string_hi),
            13..21,
        ),
        ("string prefix", incl(&prefix_lo), excl(&prefix_hi), 14..18),
        (
            "numeric equality node extrema",
            incl(&zero_lo),
            incl(&zero_hi),
            7..9,
        ),
        ("exclusive endpoints", excl(&zero_lo), excl(&zero_hi), 0..0),
        ("lower only included", incl(&zero_lo), Un, 7..24),
        ("lower only excluded", excl(&zero_lo), Un, 8..24),
        ("upper only included", Un, incl(&zero_hi), 0..9),
        ("upper only excluded", Un, excl(&zero_hi), 0..8),
        ("singleton embedded NUL", incl(&nul), incl(&nul), 16..17),
        ("equal excluded empty", excl(&nul), incl(&nul), 0..0),
        ("adjacent-node gap", excl(&false_lo), excl(&false_hi), 0..0),
        ("node byte carry", incl(&carry_lo), incl(&carry_hi), 19..21),
        ("reversed", incl(&zero_hi), incl(&zero_lo), 0..0),
        (
            "adjacent generation rollover",
            incl(&rollover_lo),
            excl(&rollover_hi),
            22..23,
        ),
    ];
    for (name, start, end, span) in cases {
        assert_eq!(
            traversed(&owner, CfId::PropIndex, start, end),
            stored[span],
            "{name}"
        );
    }
}

/// An integer family: how a value becomes its key, the key length, a pair either side of a byte
/// carry, and the largest value.
type Width = (CfId, fn(u64) -> LogicalValue<'static>, usize, u64, u64, u64);

#[test]
fn ordering_scalar_ranges_carry_and_exclude_at_both_widths() {
    let dir = ScratchDir::new();
    let owner = fresh_owner(&dir);
    let widths: [Width; 2] = [
        (
            CfId::IndexJobs,
            |value| LogicalValue::U32(value.try_into().unwrap()),
            4,
            0xff,
            0x100,
            u32::MAX.into(),
        ),
        (
            CfId::Nodes,
            LogicalValue::U64,
            8,
            0xffff,
            0x1_0000,
            u64::MAX,
        ),
    ];
    for (family, logical, width, low, high, max) in widths {
        let sorted = [0, 1, low, high, max - 1, max];
        let writes = [(
            family,
            insertion_order(sorted.len())
                .into_iter()
                .map(|at| logical(sorted[at]))
                .collect(),
        )];
        persisted_order(&owner, &writes);

        use TraversalBound::Unbounded as Un;
        let incl = |value| TraversalBound::Included(logical(value));
        let excl = |value| TraversalBound::Excluded(logical(value));
        let cases = [
            ("unbounded", Un, Un, 0..6),
            ("included carry", incl(low), incl(high), 2..4),
            ("excluded lower", excl(low), incl(high), 3..4),
            ("excluded upper", incl(low), excl(high), 2..3),
            ("lower only", incl(max - 1), Un, 4..6),
            ("upper only", Un, excl(1), 0..1),
            ("singleton", incl(low), incl(low), 2..3),
            ("equal excluded empty", excl(low), incl(low), 0..0),
            ("reversed", incl(high), incl(low), 0..0),
        ];
        for (name, start, end, span) in cases {
            let expected: Vec<Vec<u8>> =
                sorted[span].iter().map(|value| be(*value, width)).collect();
            assert_eq!(
                traversed(&owner, family, start, end),
                expected,
                "{family:?}, {name}"
            );
        }
    }
}

#[test]
fn ordering_check_rejects_little_endian_and_unsorted_rows() {
    assert_eq!(be(256, 4), [0, 0, 1, 0]);
    assert_eq!(be(65_536, 8), [0, 0, 0, 0, 0, 1, 0, 0]);
    assert_eq!(be(0x0102_0304, 4), [1, 2, 3, 4]);

    let nodes = case(CfId::Nodes);
    let expected = nodes.expected();
    check_order(CfId::Nodes, &expected, &expected).unwrap();

    let mut little: Vec<Vec<u8>> = nodes
        .rows
        .iter()
        .map(|row| row.key.iter().rev().copied().collect())
        .collect();
    little.sort();
    assert_ne!(little, expected);
    assert!(check_order(CfId::Nodes, &little, &expected).is_err());

    let inserted: Vec<Vec<u8>> = insertion_order(expected.len())
        .into_iter()
        .map(|index| expected[index].clone())
        .collect();
    assert!(check_order(CfId::Nodes, &inserted, &expected).is_err());

    assert!(check_order(CfId::Nodes, &expected[1..], &expected).is_err());
    let mut off_by_one = expected.clone();
    *off_by_one[3].last_mut().unwrap() ^= 1;
    assert!(check_order(CfId::Nodes, &off_by_one, &expected).is_err());

    let degree = case(CfId::Degree);
    let mut swapped = degree.expected();
    swapped.swap(0, 1);
    assert!(check_order(CfId::Degree, &swapped, &degree.expected()).is_err());
}
