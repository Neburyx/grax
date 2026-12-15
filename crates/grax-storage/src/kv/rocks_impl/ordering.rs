//! Ordering evidence for all 24 families under the RocksDB selection.
//!
//! Each family's keys are written in an order that is not sorted, committed, and read back after a
//! reopen: through the neutral snapshot traversal for the families it exposes and through a raw
//! column-family iteration for the rest. The persisted keys must equal bytes built here without the
//! engine and without the codec, in an order defined by the keys' values, never by their bytes.

use std::cmp::Ordering;

use crate::kv::{
    batch::MutationBatch,
    family::CfId,
    ordering_cases::{
        check_frozen_order_keys, check_frozen_prop_index_keys, complete_ordering_proof_mapping,
        directed_fixed_pairs, directed_variable_pairs, expected_ordering_proof, frozen_order_keys,
        frozen_prop_index_keys, validate_ordering_proof_mapping, FixedKey, FixedShape,
        OrderingProof, ScalarTextKind, VariableKey, FIXED_COMPOSITE_FAMILIES, U32_TRANSITIONS,
        U64_TRANSITIONS,
    },
    owner::DatabaseOwner,
    traversal::{SnapshotTraversal, TraversalBounds},
    write::WriteSession,
};
use crate::{tables, StorageError};

use super::{
    fixtures::{
        collect_owned, fresh_owner, raw_rows, reopen, samples, Owned, SESSION_BLIND_PUT,
        SNAPSHOT_TRAVERSAL,
    },
    scratch::ScratchDir,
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
fn ordering_inventory_closes_all_24_families_with_the_17_and_7_split() {
    validate_ordering_proof_mapping(&complete_ordering_proof_mapping(), &CfId::ALL).unwrap();

    let fixed: Vec<CfId> = FIXED_COMPOSITE_FAMILIES
        .iter()
        .map(|(family, _, _)| *family)
        .collect();
    let groups: [&[CfId]; 4] = [
        &INTEGER_KEY_FAMILIES,
        &TEXT_KEY_FAMILIES,
        &fixed,
        &[CfId::PropIndex],
    ];
    let mut grouped: Vec<CfId> = groups.concat();
    assert_eq!(grouped.len(), 24);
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
    assert_eq!(paths.len(), 24);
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
    assert_eq!(neutral.len(), 17);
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
fn ordering_prop_index_frozen_bytes_are_the_persisted_keys() {
    check_frozen_order_keys(&frozen_order_keys()).unwrap();
    check_frozen_prop_index_keys(&frozen_prop_index_keys()).unwrap();

    let persisted_case = case(CfId::PropIndex);
    for (_, frozen) in frozen_prop_index_keys() {
        assert!(persisted_case.rows.iter().any(|row| row.key == frozen));
    }
    prove(&[CfId::PropIndex]);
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
