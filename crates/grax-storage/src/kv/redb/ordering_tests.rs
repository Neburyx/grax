use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::Bound;

use grax_core::{cmp::total_cmp, LabelId, PropMap, RelTypeId, Value as CoreValue};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use proptest::prelude::*;
use redb::{Key, ReadableDatabase, Value};

use super::definitions;
use crate::kv::codec::{Codec, LogicalValue};
use crate::kv::family::CfId;
use crate::{tables, IndexReadProduct, TopologyReadProduct};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScalarTextKind {
    U32,
    U64,
    Utf8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScalarTextKey<'a> {
    U32(u32),
    U64(u64),
    Utf8(&'a str),
}

const SCALAR_TEXT_FAMILIES: [(CfId, ScalarTextKind, &str); 13] = [
    (CfId::Nodes, ScalarTextKind::U64, "nodes"),
    (CfId::Edges, ScalarTextKind::U64, "edges"),
    (CfId::LabelRev, ScalarTextKind::U32, "label_rev"),
    (CfId::ReltypeRev, ScalarTextKind::U32, "reltype_rev"),
    (CfId::PropkeyRev, ScalarTextKind::U32, "propkey_rev"),
    (
        CfId::StatLabelCount,
        ScalarTextKind::U32,
        "stat_label_count",
    ),
    (
        CfId::StatReltypeCount,
        ScalarTextKind::U32,
        "stat_reltype_count",
    ),
    (
        CfId::IndexNextGeneration,
        ScalarTextKind::U32,
        "index_next_generation",
    ),
    (CfId::IndexJobs, ScalarTextKind::U32, "index_jobs"),
    (CfId::Meta, ScalarTextKind::Utf8, "meta"),
    (CfId::LabelFwd, ScalarTextKind::Utf8, "label_fwd"),
    (CfId::ReltypeFwd, ScalarTextKind::Utf8, "reltype_fwd"),
    (CfId::PropkeyFwd, ScalarTextKind::Utf8, "propkey_fwd"),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FixedShape {
    Out,
    Pair,
    Label,
    Degree,
    NodeTy,
    IndexDef,
    Generation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FixedKey {
    Out {
        node: u64,
        ty: u32,
        edge: u64,
    },
    Pair {
        src: u64,
        dst: u64,
        ty: u32,
        edge: u64,
    },
    Label {
        label: u32,
        node: u64,
    },
    Degree {
        node: u64,
        dir: u8,
        ty: u32,
    },
    NodeTy {
        node: u64,
        ty: u32,
    },
    IndexDef {
        label: u32,
        prop: u32,
    },
    Generation {
        index: u32,
        generation: u32,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FixedBytes {
    B8([u8; 8]),
    B12([u8; 12]),
    B13([u8; 13]),
    B20([u8; 20]),
    B28([u8; 28]),
}

const FIXED_COMPOSITE_FAMILIES: [(CfId, FixedShape, &str); 10] = [
    (CfId::OutAdj, FixedShape::Out, "out_adj"),
    (CfId::InAdj, FixedShape::Out, "in_adj"),
    (CfId::OutPair, FixedShape::Pair, "out_pair"),
    (CfId::LabelIndex, FixedShape::Label, "label_index"),
    (CfId::Degree, FixedShape::Degree, "degree"),
    (CfId::SelfLoopDegree, FixedShape::NodeTy, "self_loop_degree"),
    (
        CfId::IndexByDefinition,
        FixedShape::IndexDef,
        "index_by_definition",
    ),
    (CfId::IndexCatalog, FixedShape::Generation, "index_catalog"),
    (
        CfId::StatIndexEntryCount,
        FixedShape::Generation,
        "stat_index_entry_count",
    ),
    (
        CfId::StatIndexDistinctCount,
        FixedShape::Generation,
        "stat_index_distinct_count",
    ),
];

const EXPECTED_FAMILY_NAME_ORDER: [&str; 24] = [
    "meta",
    "nodes",
    "edges",
    "label_fwd",
    "label_rev",
    "reltype_fwd",
    "reltype_rev",
    "propkey_fwd",
    "propkey_rev",
    "out_adj",
    "in_adj",
    "out_pair",
    "label_index",
    "degree",
    "stat_label_count",
    "stat_reltype_count",
    "self_loop_degree",
    "index_by_definition",
    "index_catalog",
    "prop_index",
    "index_next_generation",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_jobs",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OrderingProof {
    ScalarText(ScalarTextKind),
    FixedComposite(FixedShape),
    VariablePropertyIndex,
}

impl OrderingProof {
    const fn key_codec(self) -> Codec {
        match self {
            Self::ScalarText(ScalarTextKind::U32) => Codec::U32,
            Self::ScalarText(ScalarTextKind::U64) => Codec::U64,
            Self::ScalarText(ScalarTextKind::Utf8) => Codec::Utf8,
            Self::FixedComposite(shape) => shape.codec(),
            Self::VariablePropertyIndex => Codec::Bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct OrderingProofEntry {
    family: CfId,
    proof: OrderingProof,
    expected_name: &'static str,
    expected_codec: Codec,
}

fn complete_ordering_proof_mapping() -> Vec<OrderingProofEntry> {
    SCALAR_TEXT_FAMILIES
        .into_iter()
        .map(|(family, kind, expected_name)| OrderingProofEntry {
            family,
            proof: OrderingProof::ScalarText(kind),
            expected_name,
            expected_codec: OrderingProof::ScalarText(kind).key_codec(),
        })
        .chain(
            FIXED_COMPOSITE_FAMILIES
                .into_iter()
                .map(|(family, shape, expected_name)| OrderingProofEntry {
                    family,
                    proof: OrderingProof::FixedComposite(shape),
                    expected_name,
                    expected_codec: OrderingProof::FixedComposite(shape).key_codec(),
                }),
        )
        .chain([OrderingProofEntry {
            family: CfId::PropIndex,
            proof: OrderingProof::VariablePropertyIndex,
            expected_name: "prop_index",
            expected_codec: Codec::Bytes,
        }])
        .collect()
}

fn expected_ordering_proof(family: CfId) -> Option<OrderingProof> {
    SCALAR_TEXT_FAMILIES
        .iter()
        .find_map(|(candidate, kind, _name)| {
            (*candidate == family).then_some(OrderingProof::ScalarText(*kind))
        })
        .or_else(|| {
            FIXED_COMPOSITE_FAMILIES
                .iter()
                .find_map(|(candidate, shape, _name)| {
                    (*candidate == family).then_some(OrderingProof::FixedComposite(*shape))
                })
        })
        .or_else(|| (family == CfId::PropIndex).then_some(OrderingProof::VariablePropertyIndex))
}

fn ordering_inventory_error(class: &str, detail: impl std::fmt::Display) -> String {
    format!(
        "ordering proof inventory divergence blocks Slice 2 acceptance under RD-005/RD-013; \
         proof or family normalization is forbidden: class={class}, {detail}"
    )
}

fn validate_ordering_proof_mapping(
    mapping: &[OrderingProofEntry],
    inventory: &[CfId],
) -> Result<(), String> {
    let mut inventory_families = HashSet::new();
    let mut inventory_names = HashSet::new();
    for family in inventory {
        if !inventory_families.insert(*family) {
            return Err(ordering_inventory_error(
                "duplicate-inventory-family",
                format_args!("family={family:?}"),
            ));
        }
        let name = family.descriptor().name;
        if name.is_empty() || !inventory_names.insert(name) {
            return Err(ordering_inventory_error(
                "duplicate-or-empty-inventory-name",
                format_args!("family={family:?}, name={name:?}"),
            ));
        }
    }
    let actual_name_order = inventory
        .iter()
        .map(|family| family.descriptor().name)
        .collect::<Vec<_>>();
    if inventory.len() == EXPECTED_FAMILY_NAME_ORDER.len()
        && actual_name_order.as_slice() != EXPECTED_FAMILY_NAME_ORDER
    {
        return Err(ordering_inventory_error(
            "inventory-membership-or-order-drift",
            format_args!(
                "expected_names={EXPECTED_FAMILY_NAME_ORDER:?}, actual_names={actual_name_order:?}"
            ),
        ));
    }

    let mut seen = Vec::<OrderingProofEntry>::new();
    for entry in mapping {
        if !inventory_families.contains(&entry.family) {
            return Err(ordering_inventory_error(
                "unexpected-family",
                format_args!("entry={entry:?}"),
            ));
        }
        if let Some(previous) = seen.iter().find(|prior| prior.family == entry.family) {
            let class = if previous.proof == entry.proof {
                "duplicate-disposition"
            } else {
                "conflicting-disposition"
            };
            return Err(ordering_inventory_error(
                class,
                format_args!(
                    "family={:?}, first={:?}, next={:?}",
                    entry.family, previous.proof, entry.proof
                ),
            ));
        }
        let descriptor = entry.family.descriptor();
        if descriptor.name != entry.expected_name {
            return Err(ordering_inventory_error(
                "name-mismatch",
                format_args!(
                    "family={:?}, expected={:?}, actual={:?}",
                    entry.family, entry.expected_name, descriptor.name
                ),
            ));
        }
        if descriptor.key != entry.expected_codec || entry.expected_codec != entry.proof.key_codec()
        {
            return Err(ordering_inventory_error(
                "codec-mismatch",
                format_args!(
                    "family={:?}, proof={:?}, expected={:?}, actual={:?}",
                    entry.family, entry.proof, entry.expected_codec, descriptor.key
                ),
            ));
        }
        let expected = expected_ordering_proof(entry.family).ok_or_else(|| {
            ordering_inventory_error(
                "missing-proof-definition",
                format_args!("family={:?}", entry.family),
            )
        })?;
        if entry.proof != expected {
            return Err(ordering_inventory_error(
                "wrong-disposition",
                format_args!(
                    "family={:?}, expected={expected:?}, actual={:?}",
                    entry.family, entry.proof
                ),
            ));
        }
        seen.push(*entry);
    }

    if let Some(family) = inventory
        .iter()
        .find(|family| !seen.iter().any(|entry| entry.family == **family))
    {
        return Err(ordering_inventory_error(
            "missing-disposition",
            format_args!("family={family:?}"),
        ));
    }
    if inventory.len() != 24 {
        return Err(ordering_inventory_error(
            "family-total-drift",
            format_args!("expected=24, actual={}", inventory.len()),
        ));
    }
    let scalar_count = mapping
        .iter()
        .filter(|entry| matches!(entry.proof, OrderingProof::ScalarText(_)))
        .count();
    let fixed_count = mapping
        .iter()
        .filter(|entry| matches!(entry.proof, OrderingProof::FixedComposite(_)))
        .count();
    let variable_count = mapping
        .iter()
        .filter(|entry| matches!(entry.proof, OrderingProof::VariablePropertyIndex))
        .count();
    if (scalar_count, fixed_count, variable_count, mapping.len()) != (13, 10, 1, 24) {
        return Err(ordering_inventory_error(
            "proof-group-arithmetic-drift",
            format_args!(
                "expected=13+10+1=24, actual={scalar_count}+{fixed_count}+{variable_count}={}",
                mapping.len()
            ),
        ));
    }
    Ok(())
}

impl FixedShape {
    const fn codec(self) -> Codec {
        match self {
            Self::IndexDef | Self::Generation => Codec::Fixed8,
            Self::Label | Self::NodeTy => Codec::Fixed12,
            Self::Degree => Codec::Fixed13,
            Self::Out => Codec::Fixed20,
            Self::Pair => Codec::Fixed28,
        }
    }
}

impl FixedKey {
    const fn shape(self) -> FixedShape {
        match self {
            Self::Out { .. } => FixedShape::Out,
            Self::Pair { .. } => FixedShape::Pair,
            Self::Label { .. } => FixedShape::Label,
            Self::Degree { .. } => FixedShape::Degree,
            Self::NodeTy { .. } => FixedShape::NodeTy,
            Self::IndexDef { .. } => FixedShape::IndexDef,
            Self::Generation { .. } => FixedShape::Generation,
        }
    }

    fn bytes(self) -> FixedBytes {
        match self {
            Self::Out { node, ty, edge } => FixedBytes::B20(tables::k_out(node, ty, edge)),
            Self::Pair { src, dst, ty, edge } => {
                FixedBytes::B28(tables::k_pair(src, dst, ty, edge))
            }
            Self::Label { label, node } => FixedBytes::B12(tables::k_label(label, node)),
            Self::Degree { node, dir, ty } => FixedBytes::B13(tables::k_degree(node, dir, ty)),
            Self::NodeTy { node, ty } => FixedBytes::B12(tables::k_node_ty(node, ty)),
            Self::IndexDef { label, prop } => FixedBytes::B8(tables::k_index_def(label, prop)),
            Self::Generation { index, generation } => {
                FixedBytes::B8(tables::k_gen(index, generation))
            }
        }
    }

    fn semantic_compare(self, other: Self) -> Result<Ordering, String> {
        match (self, other) {
            (
                Self::Out {
                    node: left_node,
                    ty: left_ty,
                    edge: left_edge,
                },
                Self::Out {
                    node: right_node,
                    ty: right_ty,
                    edge: right_edge,
                },
            ) => Ok((left_node, left_ty, left_edge).cmp(&(right_node, right_ty, right_edge))),
            (
                Self::Pair {
                    src: left_src,
                    dst: left_dst,
                    ty: left_ty,
                    edge: left_edge,
                },
                Self::Pair {
                    src: right_src,
                    dst: right_dst,
                    ty: right_ty,
                    edge: right_edge,
                },
            ) => Ok((left_src, left_dst, left_ty, left_edge)
                .cmp(&(right_src, right_dst, right_ty, right_edge))),
            (
                Self::Label {
                    label: left_label,
                    node: left_node,
                },
                Self::Label {
                    label: right_label,
                    node: right_node,
                },
            ) => Ok((left_label, left_node).cmp(&(right_label, right_node))),
            (
                Self::Degree {
                    node: left_node,
                    dir: left_dir,
                    ty: left_ty,
                },
                Self::Degree {
                    node: right_node,
                    dir: right_dir,
                    ty: right_ty,
                },
            ) => Ok((left_node, left_dir, left_ty).cmp(&(right_node, right_dir, right_ty))),
            (
                Self::NodeTy {
                    node: left_node,
                    ty: left_ty,
                },
                Self::NodeTy {
                    node: right_node,
                    ty: right_ty,
                },
            ) => Ok((left_node, left_ty).cmp(&(right_node, right_ty))),
            (
                Self::IndexDef {
                    label: left_label,
                    prop: left_prop,
                },
                Self::IndexDef {
                    label: right_label,
                    prop: right_prop,
                },
            ) => Ok((left_label, left_prop).cmp(&(right_label, right_prop))),
            (
                Self::Generation {
                    index: left_index,
                    generation: left_generation,
                },
                Self::Generation {
                    index: right_index,
                    generation: right_generation,
                },
            ) => Ok((left_index, left_generation).cmp(&(right_index, right_generation))),
            pair => Err(format!(
                "semantic comparator received mismatched key shapes: {pair:?}"
            )),
        }
    }
}

impl FixedBytes {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::B8(value) => value,
            Self::B12(value) => value,
            Self::B13(value) => value,
            Self::B20(value) => value,
            Self::B28(value) => value,
        }
    }

    fn redb_compare(self, other: Self) -> Result<Ordering, String> {
        match (self, other) {
            (Self::B8(left), Self::B8(right)) => Ok(<&[u8; 8] as Key>::compare(&left, &right)),
            (Self::B12(left), Self::B12(right)) => Ok(<&[u8; 12] as Key>::compare(&left, &right)),
            (Self::B13(left), Self::B13(right)) => Ok(<&[u8; 13] as Key>::compare(&left, &right)),
            (Self::B20(left), Self::B20(right)) => Ok(<&[u8; 20] as Key>::compare(&left, &right)),
            (Self::B28(left), Self::B28(right)) => Ok(<&[u8; 28] as Key>::compare(&left, &right)),
            pair => Err(format!(
                "fixed-width comparator received mismatched bytes: {pair:?}"
            )),
        }
    }
}

fn compare_pair(
    family: CfId,
    left: ScalarTextKey<'_>,
    right: ScalarTextKey<'_>,
) -> Result<(), String> {
    let left_logical = format!("{left:?}");
    let right_logical = format!("{right:?}");

    let (expected_codec, redb_order, left_value, right_value) = match (left, right) {
        (ScalarTextKey::U32(left), ScalarTextKey::U32(right)) => {
            let left_bytes = <u32 as Value>::as_bytes(&left);
            let right_bytes = <u32 as Value>::as_bytes(&right);
            (
                Codec::U32,
                <u32 as Key>::compare(left_bytes.as_ref(), right_bytes.as_ref()),
                LogicalValue::U32(left),
                LogicalValue::U32(right),
            )
        }
        (ScalarTextKey::U64(left), ScalarTextKey::U64(right)) => {
            let left_bytes = <u64 as Value>::as_bytes(&left);
            let right_bytes = <u64 as Value>::as_bytes(&right);
            (
                Codec::U64,
                <u64 as Key>::compare(left_bytes.as_ref(), right_bytes.as_ref()),
                LogicalValue::U64(left),
                LogicalValue::U64(right),
            )
        }
        (ScalarTextKey::Utf8(left), ScalarTextKey::Utf8(right)) => {
            let left_bytes = <&str as Value>::as_bytes(&left);
            let right_bytes = <&str as Value>::as_bytes(&right);
            (
                Codec::Utf8,
                <&str as Key>::compare(left_bytes.as_bytes(), right_bytes.as_bytes()),
                LogicalValue::Utf8(left),
                LogicalValue::Utf8(right),
            )
        }
        pair => {
            return Err(format!(
                "family {family:?} received mismatched scalar/text key kinds: {pair:?}"
            ));
        }
    };

    let actual_codec = family.descriptor().key;
    if actual_codec != expected_codec {
        return Err(format!(
            "family {family:?} ({}) declares {actual_codec:?}, but the ordering oracle received \
             {expected_codec:?} keys",
            family.descriptor().name
        ));
    }

    let left_encoded = actual_codec.encode(left_value).map_err(|error| {
        format!(
            "family {family:?} ({}) could not encode left key {left_logical}: {error:?}",
            family.descriptor().name
        )
    })?;
    let right_encoded = actual_codec.encode(right_value).map_err(|error| {
        format!(
            "family {family:?} ({}) could not encode right key {right_logical}: {error:?}",
            family.descriptor().name
        )
    })?;
    let neutral_order = left_encoded.as_bytes().cmp(right_encoded.as_bytes());

    require_equivalent(
        family,
        &left_logical,
        &right_logical,
        redb_order,
        neutral_order,
        left_encoded.as_bytes(),
        right_encoded.as_bytes(),
    )
}

#[allow(clippy::too_many_arguments)]
fn require_equivalent(
    family: CfId,
    left_logical: &str,
    right_logical: &str,
    redb_order: Ordering,
    neutral_order: Ordering,
    left_neutral: &[u8],
    right_neutral: &[u8],
) -> Result<(), String> {
    if redb_order == neutral_order {
        return Ok(());
    }

    Err(format!(
        "ordering divergence blocks acceptance under RD-005/RD-013; layout, codec, and \
         expected-result normalization are forbidden: family={family:?} ({name}), \
         left={left_logical}, right={right_logical}, redb_order={redb_order:?}, \
         neutral_order={neutral_order:?}, left_neutral={left_neutral:?}, \
         right_neutral={right_neutral:?}",
        name = family.descriptor().name,
    ))
}

fn representative_pair(kind: ScalarTextKind) -> (ScalarTextKey<'static>, ScalarTextKey<'static>) {
    match kind {
        ScalarTextKind::U32 => (ScalarTextKey::U32(0xff), ScalarTextKey::U32(0x100)),
        ScalarTextKind::U64 => (ScalarTextKey::U64(0xffff), ScalarTextKey::U64(0x1_0000)),
        ScalarTextKind::Utf8 => (ScalarTextKey::Utf8("grax"), ScalarTextKey::Utf8("gráx")),
    }
}

fn compare_all_relations(
    family: CfId,
    left: ScalarTextKey<'_>,
    right: ScalarTextKey<'_>,
) -> Result<(), String> {
    compare_pair(family, left, right)?;
    compare_pair(family, right, left)?;
    compare_pair(family, left, left)
}

fn compare_fixed_pair(
    family: CfId,
    expected_shape: FixedShape,
    left: FixedKey,
    right: FixedKey,
) -> Result<(), String> {
    if left.shape() != expected_shape || right.shape() != expected_shape {
        return Err(format!(
            "family {family:?} ({}) expects {expected_shape:?}, but received left={left:?}, right={right:?}",
            family.descriptor().name
        ));
    }

    let actual_codec = family.descriptor().key;
    let expected_codec = expected_shape.codec();
    if actual_codec != expected_codec {
        return Err(format!(
            "family {family:?} ({}) declares {actual_codec:?}, but semantic shape {expected_shape:?} requires {expected_codec:?}",
            family.descriptor().name
        ));
    }

    let left_bytes = left.bytes();
    let right_bytes = right.bytes();
    let semantic_order = left.semantic_compare(right)?;
    let redb_order = left_bytes.redb_compare(right_bytes)?;
    let left_encoded = actual_codec
        .encode(LogicalValue::Bytes(left_bytes.as_slice()))
        .map_err(|error| {
            format!(
                "family {family:?} ({}) could not encode left key {left:?}: {error:?}",
                family.descriptor().name
            )
        })?;
    let right_encoded = actual_codec
        .encode(LogicalValue::Bytes(right_bytes.as_slice()))
        .map_err(|error| {
            format!(
                "family {family:?} ({}) could not encode right key {right:?}: {error:?}",
                family.descriptor().name
            )
        })?;
    let neutral_order = left_encoded.as_bytes().cmp(right_encoded.as_bytes());

    if semantic_order != redb_order || semantic_order != neutral_order {
        return Err(format!(
            "tuple-order divergence blocks acceptance under RD-005/RD-013; layout, codec, and \
             expected-result normalization are forbidden: family={family:?} ({name}), \
             left={left:?}, right={right:?}, semantic_order={semantic_order:?}, \
             redb_order={redb_order:?}, neutral_order={neutral_order:?}, \
             left_neutral={left_neutral:?}, right_neutral={right_neutral:?}",
            name = family.descriptor().name,
            left_neutral = left_encoded.as_bytes(),
            right_neutral = right_encoded.as_bytes(),
        ));
    }

    require_equivalent(
        family,
        &format!("{left:?}"),
        &format!("{right:?}"),
        redb_order,
        neutral_order,
        left_encoded.as_bytes(),
        right_encoded.as_bytes(),
    )
}

fn compare_all_fixed_relations(
    family: CfId,
    shape: FixedShape,
    left: FixedKey,
    right: FixedKey,
) -> Result<(), String> {
    compare_fixed_pair(family, shape, left, right)?;
    compare_fixed_pair(family, shape, right, left)?;
    compare_fixed_pair(family, shape, left, left)
}

fn generated_fixed_key(
    shape: FixedShape,
    first_u64: u64,
    second_u64: u64,
    third_u64: u64,
    first_u32: u32,
    second_u32: u32,
    dir: u8,
) -> FixedKey {
    match shape {
        FixedShape::Out => FixedKey::Out {
            node: first_u64,
            ty: first_u32,
            edge: third_u64,
        },
        FixedShape::Pair => FixedKey::Pair {
            src: first_u64,
            dst: second_u64,
            ty: first_u32,
            edge: third_u64,
        },
        FixedShape::Label => FixedKey::Label {
            label: first_u32,
            node: first_u64,
        },
        FixedShape::Degree => FixedKey::Degree {
            node: first_u64,
            dir,
            ty: first_u32,
        },
        FixedShape::NodeTy => FixedKey::NodeTy {
            node: first_u64,
            ty: first_u32,
        },
        FixedShape::IndexDef => FixedKey::IndexDef {
            label: first_u32,
            prop: second_u32,
        },
        FixedShape::Generation => FixedKey::Generation {
            index: first_u32,
            generation: second_u32,
        },
    }
}

const U32_TRANSITIONS: [(u32, u32); 4] = [
    (0, u32::MAX),
    (0xff, 0x100),
    (0xffff, 0x1_0000),
    (0xff_ffff, 0x100_0000),
];

const U64_TRANSITIONS: [(u64, u64); 8] = [
    (0, u64::MAX),
    (0xff, 0x100),
    (0xffff, 0x1_0000),
    (0xff_ffff, 0x100_0000),
    (0xffff_ffff, 0x1_0000_0000),
    (0xff_ffff_ffff, 0x100_0000_0000),
    (0xffff_ffff_ffff, 0x1_0000_0000_0000),
    (0xff_ffff_ffff_ffff, 0x100_0000_0000_0000),
];

fn directed_fixed_pairs(shape: FixedShape) -> Vec<(FixedKey, FixedKey)> {
    let mut pairs = Vec::new();
    match shape {
        FixedShape::Out => {
            for (left, right) in U64_TRANSITIONS {
                pairs.push((
                    FixedKey::Out {
                        node: left,
                        ty: u32::MAX,
                        edge: u64::MAX,
                    },
                    FixedKey::Out {
                        node: right,
                        ty: 0,
                        edge: 0,
                    },
                ));
                pairs.push((
                    FixedKey::Out {
                        node: 7,
                        ty: 11,
                        edge: left,
                    },
                    FixedKey::Out {
                        node: 7,
                        ty: 11,
                        edge: right,
                    },
                ));
            }
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::Out {
                        node: 7,
                        ty: left,
                        edge: u64::MAX,
                    },
                    FixedKey::Out {
                        node: 7,
                        ty: right,
                        edge: 0,
                    },
                ));
            }
        }
        FixedShape::Pair => {
            for (left, right) in U64_TRANSITIONS {
                pairs.push((
                    FixedKey::Pair {
                        src: left,
                        dst: u64::MAX,
                        ty: u32::MAX,
                        edge: u64::MAX,
                    },
                    FixedKey::Pair {
                        src: right,
                        dst: 0,
                        ty: 0,
                        edge: 0,
                    },
                ));
                pairs.push((
                    FixedKey::Pair {
                        src: 7,
                        dst: left,
                        ty: u32::MAX,
                        edge: u64::MAX,
                    },
                    FixedKey::Pair {
                        src: 7,
                        dst: right,
                        ty: 0,
                        edge: 0,
                    },
                ));
                pairs.push((
                    FixedKey::Pair {
                        src: 7,
                        dst: 11,
                        ty: 13,
                        edge: left,
                    },
                    FixedKey::Pair {
                        src: 7,
                        dst: 11,
                        ty: 13,
                        edge: right,
                    },
                ));
            }
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::Pair {
                        src: 7,
                        dst: 11,
                        ty: left,
                        edge: u64::MAX,
                    },
                    FixedKey::Pair {
                        src: 7,
                        dst: 11,
                        ty: right,
                        edge: 0,
                    },
                ));
            }
        }
        FixedShape::Label => {
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::Label {
                        label: left,
                        node: u64::MAX,
                    },
                    FixedKey::Label {
                        label: right,
                        node: 0,
                    },
                ));
            }
            for (left, right) in U64_TRANSITIONS {
                pairs.push((
                    FixedKey::Label {
                        label: 7,
                        node: left,
                    },
                    FixedKey::Label {
                        label: 7,
                        node: right,
                    },
                ));
            }
        }
        FixedShape::Degree => {
            for (left, right) in U64_TRANSITIONS {
                pairs.push((
                    FixedKey::Degree {
                        node: left,
                        dir: 1,
                        ty: u32::MAX,
                    },
                    FixedKey::Degree {
                        node: right,
                        dir: 0,
                        ty: 0,
                    },
                ));
            }
            pairs.push((
                FixedKey::Degree {
                    node: 7,
                    dir: 0,
                    ty: u32::MAX,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 1,
                    ty: 0,
                },
            ));
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::Degree {
                        node: 7,
                        dir: 1,
                        ty: left,
                    },
                    FixedKey::Degree {
                        node: 7,
                        dir: 1,
                        ty: right,
                    },
                ));
            }
        }
        FixedShape::NodeTy => {
            for (left, right) in U64_TRANSITIONS {
                pairs.push((
                    FixedKey::NodeTy {
                        node: left,
                        ty: u32::MAX,
                    },
                    FixedKey::NodeTy { node: right, ty: 0 },
                ));
            }
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::NodeTy { node: 7, ty: left },
                    FixedKey::NodeTy { node: 7, ty: right },
                ));
            }
        }
        FixedShape::IndexDef => {
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::IndexDef {
                        label: left,
                        prop: u32::MAX,
                    },
                    FixedKey::IndexDef {
                        label: right,
                        prop: 0,
                    },
                ));
                pairs.push((
                    FixedKey::IndexDef {
                        label: 7,
                        prop: left,
                    },
                    FixedKey::IndexDef {
                        label: 7,
                        prop: right,
                    },
                ));
            }
        }
        FixedShape::Generation => {
            for (left, right) in U32_TRANSITIONS {
                pairs.push((
                    FixedKey::Generation {
                        index: left,
                        generation: u32::MAX,
                    },
                    FixedKey::Generation {
                        index: right,
                        generation: 0,
                    },
                ));
                pairs.push((
                    FixedKey::Generation {
                        index: 7,
                        generation: left,
                    },
                    FixedKey::Generation {
                        index: 7,
                        generation: right,
                    },
                ));
            }
        }
    }
    pairs.push((
        generated_fixed_key(shape, 0, 0, 0, 0, 0, 0),
        generated_fixed_key(shape, u64::MAX, u64::MAX, u64::MAX, u32::MAX, u32::MAX, 1),
    ));
    pairs
}

#[derive(Debug)]
struct FixedRangeFixture {
    keys: Vec<FixedKey>,
    prefix_lo: FixedKey,
    prefix_hi: FixedKey,
    gap_hi: FixedKey,
    typed: Option<(FixedKey, FixedKey)>,
}

fn fixed_range_fixture(shape: FixedShape) -> FixedRangeFixture {
    let (keys, prefix_lo, prefix_hi, gap_hi, typed) = match shape {
        FixedShape::Out => (
            vec![
                FixedKey::Out {
                    node: 6,
                    ty: u32::MAX,
                    edge: u64::MAX,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: 0,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: 1,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: 0xff,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: 0x100,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: u64::MAX,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0xff,
                    edge: u64::MAX,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0x100,
                    edge: 0,
                },
                FixedKey::Out {
                    node: 7,
                    ty: u32::MAX,
                    edge: u64::MAX,
                },
                FixedKey::Out {
                    node: 8,
                    ty: 0,
                    edge: 0,
                },
            ],
            FixedKey::Out {
                node: 7,
                ty: 0,
                edge: 0,
            },
            FixedKey::Out {
                node: 7,
                ty: u32::MAX,
                edge: u64::MAX,
            },
            FixedKey::Out {
                node: 7,
                ty: 0,
                edge: 1,
            },
            Some((
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: 0,
                },
                FixedKey::Out {
                    node: 7,
                    ty: 0,
                    edge: u64::MAX,
                },
            )),
        ),
        FixedShape::Pair => (
            vec![
                FixedKey::Pair {
                    src: 6,
                    dst: u64::MAX,
                    ty: u32::MAX,
                    edge: u64::MAX,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 10,
                    ty: u32::MAX,
                    edge: u64::MAX,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: 0,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: 1,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: 0xff,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: 0x100,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: u64::MAX,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0xff,
                    edge: u64::MAX,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0x100,
                    edge: 0,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: u32::MAX,
                    edge: u64::MAX,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 12,
                    ty: 0,
                    edge: 0,
                },
                FixedKey::Pair {
                    src: 8,
                    dst: 0,
                    ty: 0,
                    edge: 0,
                },
            ],
            FixedKey::Pair {
                src: 7,
                dst: 11,
                ty: 0,
                edge: 0,
            },
            FixedKey::Pair {
                src: 7,
                dst: 11,
                ty: u32::MAX,
                edge: u64::MAX,
            },
            FixedKey::Pair {
                src: 7,
                dst: 11,
                ty: 0,
                edge: 1,
            },
            Some((
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: 0,
                },
                FixedKey::Pair {
                    src: 7,
                    dst: 11,
                    ty: 0,
                    edge: u64::MAX,
                },
            )),
        ),
        FixedShape::Label => fixed_two_field_fixture(|first, second| FixedKey::Label {
            label: first,
            node: second,
        }),
        FixedShape::NodeTy => fixed_two_u32_fixture(|first, second| FixedKey::NodeTy {
            node: u64::from(first),
            ty: second,
        }),
        FixedShape::IndexDef => fixed_two_u32_fixture(|first, second| FixedKey::IndexDef {
            label: first,
            prop: second,
        }),
        FixedShape::Generation => fixed_two_u32_fixture(|first, second| FixedKey::Generation {
            index: first,
            generation: second,
        }),
        FixedShape::Degree => (
            vec![
                FixedKey::Degree {
                    node: 6,
                    dir: 1,
                    ty: u32::MAX,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 0,
                    ty: 0,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 0,
                    ty: 1,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 0,
                    ty: 0xff,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 0,
                    ty: 0x100,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 0,
                    ty: u32::MAX,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 1,
                    ty: 0,
                },
                FixedKey::Degree {
                    node: 7,
                    dir: 1,
                    ty: u32::MAX,
                },
                FixedKey::Degree {
                    node: 8,
                    dir: 0,
                    ty: 0,
                },
            ],
            FixedKey::Degree {
                node: 7,
                dir: 0,
                ty: 0,
            },
            FixedKey::Degree {
                node: 7,
                dir: 0,
                ty: u32::MAX,
            },
            FixedKey::Degree {
                node: 7,
                dir: 0,
                ty: 1,
            },
            None,
        ),
    };
    FixedRangeFixture {
        keys,
        prefix_lo,
        prefix_hi,
        gap_hi,
        typed,
    }
}

fn fixed_two_field_fixture<F>(
    make: F,
) -> (
    Vec<FixedKey>,
    FixedKey,
    FixedKey,
    FixedKey,
    Option<(FixedKey, FixedKey)>,
)
where
    F: Fn(u32, u64) -> FixedKey,
{
    (
        vec![
            make(6, u64::MAX),
            make(7, 0),
            make(7, 1),
            make(7, 0xff),
            make(7, 0x100),
            make(7, u64::MAX),
            make(8, 0),
        ],
        make(7, 0),
        make(7, u64::MAX),
        make(7, 1),
        None,
    )
}

fn fixed_two_u32_fixture<F>(
    make: F,
) -> (
    Vec<FixedKey>,
    FixedKey,
    FixedKey,
    FixedKey,
    Option<(FixedKey, FixedKey)>,
)
where
    F: Fn(u32, u32) -> FixedKey,
{
    (
        vec![
            make(6, u32::MAX),
            make(7, 0),
            make(7, 1),
            make(7, 0xff),
            make(7, 0x100),
            make(7, u32::MAX),
            make(8, 0),
        ],
        make(7, 0),
        make(7, u32::MAX),
        make(7, 1),
        None,
    )
}

fn encode_fixed_key(family: CfId, shape: FixedShape, key: FixedKey) -> Result<Vec<u8>, String> {
    if key.shape() != shape || family.descriptor().key != shape.codec() {
        return Err(format!(
            "fixed range shape mismatch: family={family:?} ({}), shape={shape:?}, key={key:?}",
            family.descriptor().name
        ));
    }
    let bytes = key.bytes();
    family
        .descriptor()
        .key
        .encode(LogicalValue::Bytes(bytes.as_slice()))
        .map(|encoded| encoded.as_bytes().to_vec())
        .map_err(|error| {
            format!(
                "fixed range encoding failed: family={family:?} ({}), key={key:?}, error={error:?}",
                family.descriptor().name
            )
        })
}

fn encode_fixed_bound(
    family: CfId,
    shape: FixedShape,
    bound: &Bound<FixedKey>,
) -> Result<Bound<Vec<u8>>, String> {
    match bound {
        Bound::Included(key) => encode_fixed_key(family, shape, *key).map(Bound::Included),
        Bound::Excluded(key) => encode_fixed_key(family, shape, *key).map(Bound::Excluded),
        Bound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn fixed_array_bound<const N: usize>(bound: &Bound<Vec<u8>>) -> Bound<&[u8; N]> {
    match bound {
        Bound::Included(bytes) => Bound::Included(bytes.as_slice().try_into().unwrap()),
        Bound::Excluded(bytes) => Bound::Excluded(bytes.as_slice().try_into().unwrap()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn fixed_range_cases(
    fixture: &FixedRangeFixture,
) -> Vec<(&'static str, Bound<FixedKey>, Bound<FixedKey>)> {
    let lo = fixture.prefix_lo;
    let hi = fixture.prefix_hi;
    let mut cases = vec![
        ("unbounded", Bound::Unbounded, Bound::Unbounded),
        ("inclusive prefix", Bound::Included(lo), Bound::Included(hi)),
        ("excluded lower", Bound::Excluded(lo), Bound::Included(hi)),
        ("excluded upper", Bound::Included(lo), Bound::Excluded(hi)),
        ("lower only included", Bound::Included(lo), Bound::Unbounded),
        ("lower only excluded", Bound::Excluded(lo), Bound::Unbounded),
        ("upper only included", Bound::Unbounded, Bound::Included(hi)),
        ("upper only excluded", Bound::Unbounded, Bound::Excluded(hi)),
        ("singleton", Bound::Included(lo), Bound::Included(lo)),
        (
            "equal excluded empty",
            Bound::Excluded(lo),
            Bound::Included(lo),
        ),
        (
            "adjacent-key gap",
            Bound::Excluded(lo),
            Bound::Excluded(fixture.gap_hi),
        ),
        ("reversed", Bound::Included(hi), Bound::Included(lo)),
    ];
    if let Some((typed_lo, typed_hi)) = fixture.typed {
        cases.push((
            "typed prefix",
            Bound::Included(typed_lo),
            Bound::Included(typed_hi),
        ));
    }
    cases
}

fn expected_fixed_range(
    family: CfId,
    shape: FixedShape,
    keys: &[FixedKey],
    start: &Bound<FixedKey>,
    end: &Bound<FixedKey>,
) -> Result<Vec<Vec<u8>>, String> {
    let start = encode_fixed_bound(family, shape, start)?;
    let end = encode_fixed_bound(family, shape, end)?;
    let mut encoded = keys
        .iter()
        .map(|key| encode_fixed_key(family, shape, *key))
        .collect::<Result<Vec<_>, _>>()?;
    encoded.sort();
    Ok(encoded
        .into_iter()
        .filter(|bytes| within_encoded_bounds(bytes, &start, &end))
        .collect())
}

#[derive(Clone, Debug)]
struct VariableKey {
    index: u32,
    generation: u32,
    value: CoreValue,
    node: u64,
}

impl VariableKey {
    fn bytes(&self) -> Result<Vec<u8>, String> {
        let order_key = crate::order_key::encode(&self.value).map_err(|error| {
            format!(
                "canonical prop_index key rejected value {:?}: {error}",
                self.value
            )
        })?;
        Ok(tables::k_prop_index(
            self.index,
            self.generation,
            &order_key,
            self.node,
        ))
    }

    fn semantic_compare(&self, other: &Self) -> Ordering {
        self.index
            .cmp(&other.index)
            .then_with(|| self.generation.cmp(&other.generation))
            .then_with(|| total_cmp(&self.value, &other.value))
            .then_with(|| self.node.cmp(&other.node))
    }
}

fn compare_variable_pair(left: &VariableKey, right: &VariableKey) -> Result<(), String> {
    let family = CfId::PropIndex;
    let codec = family.descriptor().key;
    if codec != Codec::Bytes {
        return Err(format!(
            "prop_index ordering proof requires Bytes, found {codec:?}"
        ));
    }

    let left_bytes = left.bytes()?;
    let right_bytes = right.bytes()?;
    let semantic_order = left.semantic_compare(right);
    let redb_order = <&[u8] as Key>::compare(&left_bytes, &right_bytes);
    let left_neutral = codec
        .encode(LogicalValue::Bytes(&left_bytes))
        .map_err(|error| format!("prop_index neutral left encode failed: {error:?}"))?;
    let right_neutral = codec
        .encode(LogicalValue::Bytes(&right_bytes))
        .map_err(|error| format!("prop_index neutral right encode failed: {error:?}"))?;
    let neutral_order = left_neutral.as_bytes().cmp(right_neutral.as_bytes());

    if semantic_order != redb_order || semantic_order != neutral_order {
        return Err(format!(
            "prop_index ordering divergence blocks acceptance under RD-005/RD-013; layout, \
             OrderKey, generation layout, and expected-result normalization are forbidden: \
             family={family:?} ({name}), left={left:?}, right={right:?}, \
             semantic_order={semantic_order:?}, redb_order={redb_order:?}, \
             neutral_order={neutral_order:?}, left_neutral={left_bytes:?}, \
             right_neutral={right_bytes:?}",
            name = family.descriptor().name,
        ));
    }
    Ok(())
}

fn compare_all_variable_relations(left: &VariableKey, right: &VariableKey) -> Result<(), String> {
    compare_variable_pair(left, right)?;
    compare_variable_pair(right, left)?;
    compare_variable_pair(left, left)
}

fn indexable_value_strategy() -> impl Strategy<Value = CoreValue> {
    prop_oneof![
        any::<bool>().prop_map(CoreValue::Bool),
        any::<i64>().prop_map(CoreValue::Int),
        any::<f64>()
            .prop_filter("generated property-index floats must be finite", |value| {
                value.is_finite()
            })
            .prop_map(CoreValue::Float),
        ".{0,24}".prop_map(CoreValue::Str),
    ]
}

fn prop_index_boundary(prefix: &[u8]) -> Result<Vec<u8>, String> {
    CfId::PropIndex
        .descriptor()
        .key
        .encode(LogicalValue::Bytes(prefix))
        .map(|encoded| encoded.as_bytes().to_vec())
        .map_err(|error| format!("prop_index boundary encoding failed: {error:?}"))
}

fn compare_variable_boundary(
    name: &str,
    boundary: &[u8],
    complete: &VariableKey,
    expected: Ordering,
) -> Result<(), String> {
    let complete_bytes = complete.bytes()?;
    let redb_order = <&[u8] as Key>::compare(boundary, &complete_bytes);
    let boundary_neutral = prop_index_boundary(boundary)?;
    let complete_neutral = prop_index_boundary(&complete_bytes)?;
    let neutral_order = boundary_neutral.cmp(&complete_neutral);
    if redb_order != expected || neutral_order != expected {
        return Err(format!(
            "prop_index prefix-boundary divergence blocks acceptance under RD-005/RD-013: \
             case={name}, complete={complete:?}, expected={expected:?}, redb_order={redb_order:?}, \
             neutral_order={neutral_order:?}, boundary={boundary_neutral:?}, \
             complete_bytes={complete_neutral:?}"
        ));
    }
    Ok(())
}

fn generation_boundary(index: u32, generation: u32) -> Vec<u8> {
    tables::k_gen(index, generation).to_vec()
}

fn value_boundary(index: u32, generation: u32, order_prefix: &[u8]) -> Vec<u8> {
    let mut bytes = generation_boundary(index, generation);
    bytes.extend_from_slice(order_prefix);
    bytes
}

fn variable_bound_as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match bound {
        Bound::Included(bytes) => Bound::Included(bytes),
        Bound::Excluded(bytes) => Bound::Excluded(bytes),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn encode_variable_bound(bound: &Bound<Vec<u8>>) -> Result<Bound<Vec<u8>>, String> {
    match bound {
        Bound::Included(bytes) => Ok(Bound::Included(prop_index_boundary(bytes)?)),
        Bound::Excluded(bytes) => Ok(Bound::Excluded(prop_index_boundary(bytes)?)),
        Bound::Unbounded => Ok(Bound::Unbounded),
    }
}

fn expected_variable_range(
    keys: &[VariableKey],
    start: &Bound<Vec<u8>>,
    end: &Bound<Vec<u8>>,
) -> Result<Vec<Vec<u8>>, String> {
    let start = encode_variable_bound(start)?;
    let end = encode_variable_bound(end)?;
    let mut encoded = keys
        .iter()
        .map(VariableKey::bytes)
        .map(|result| result.and_then(|bytes| prop_index_boundary(&bytes)))
        .collect::<Result<Vec<_>, _>>()?;
    encoded.sort();
    Ok(encoded
        .into_iter()
        .filter(|bytes| within_encoded_bounds(bytes, &start, &end))
        .collect())
}

fn encoded_u32(family: CfId, value: u32) -> Vec<u8> {
    family
        .descriptor()
        .key
        .encode(LogicalValue::U32(value))
        .unwrap()
        .as_bytes()
        .to_vec()
}

fn encoded_u64(family: CfId, value: u64) -> Vec<u8> {
    family
        .descriptor()
        .key
        .encode(LogicalValue::U64(value))
        .unwrap()
        .as_bytes()
        .to_vec()
}

fn encode_u32_bound(family: CfId, bound: &Bound<u32>) -> Bound<Vec<u8>> {
    match bound {
        Bound::Included(value) => Bound::Included(encoded_u32(family, *value)),
        Bound::Excluded(value) => Bound::Excluded(encoded_u32(family, *value)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn encode_u64_bound(family: CfId, bound: &Bound<u64>) -> Bound<Vec<u8>> {
    match bound {
        Bound::Included(value) => Bound::Included(encoded_u64(family, *value)),
        Bound::Excluded(value) => Bound::Excluded(encoded_u64(family, *value)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn within_encoded_bounds(key: &[u8], start: &Bound<Vec<u8>>, end: &Bound<Vec<u8>>) -> bool {
    let after_start = match start {
        Bound::Included(value) => key >= value.as_slice(),
        Bound::Excluded(value) => key > value.as_slice(),
        Bound::Unbounded => true,
    };
    let before_end = match end {
        Bound::Included(value) => key <= value.as_slice(),
        Bound::Excluded(value) => key < value.as_slice(),
        Bound::Unbounded => true,
    };
    after_start && before_end
}

fn expected_u32(family: CfId, keys: &[u32], start: &Bound<u32>, end: &Bound<u32>) -> Vec<u32> {
    let start = encode_u32_bound(family, start);
    let end = encode_u32_bound(family, end);
    let mut encoded = keys
        .iter()
        .map(|value| (*value, encoded_u32(family, *value)))
        .collect::<Vec<_>>();
    encoded.sort_by(|left, right| left.1.cmp(&right.1));
    encoded
        .into_iter()
        .filter_map(|(value, bytes)| within_encoded_bounds(&bytes, &start, &end).then_some(value))
        .collect()
}

fn expected_u64(family: CfId, keys: &[u64], start: &Bound<u64>, end: &Bound<u64>) -> Vec<u64> {
    let start = encode_u64_bound(family, start);
    let end = encode_u64_bound(family, end);
    let mut encoded = keys
        .iter()
        .map(|value| (*value, encoded_u64(family, *value)))
        .collect::<Vec<_>>();
    encoded.sort_by(|left, right| left.1.cmp(&right.1));
    encoded
        .into_iter()
        .filter_map(|(value, bytes)| within_encoded_bounds(&bytes, &start, &end).then_some(value))
        .collect()
}

#[test]
fn divergence_is_a_blocking_actionable_failure() {
    let error = require_equivalent(
        CfId::Nodes,
        "U64(255)",
        "U64(256)",
        Ordering::Less,
        Ordering::Greater,
        &[0, 0, 0, 0, 0, 0, 0, 255],
        &[0, 0, 0, 0, 0, 0, 1, 0],
    )
    .unwrap_err();

    for required in [
        "ordering divergence blocks acceptance",
        "RD-005/RD-013",
        "normalization are forbidden",
        "Nodes (nodes)",
        "U64(255)",
        "U64(256)",
        "redb_order=Less",
        "neutral_order=Greater",
        "left_neutral=",
        "right_neutral=",
    ] {
        assert!(error.contains(required), "missing {required:?} in {error}");
    }
}

#[test]
fn exhaustive_ordering_proof_mapping_closes_exactly_all_24_families() {
    let mapping = complete_ordering_proof_mapping();
    validate_ordering_proof_mapping(&mapping, &CfId::ALL)
        .unwrap_or_else(|error| panic!("exhaustive ordering proof failed: {error}"));

    assert_eq!(SCALAR_TEXT_FAMILIES.len(), 13);
    assert_eq!(FIXED_COMPOSITE_FAMILIES.len(), 10);
    assert_eq!(mapping.len(), 13 + 10 + 1);
    assert_eq!(
        CfId::ALL.map(|family| family.descriptor().name),
        EXPECTED_FAMILY_NAME_ORDER
    );
    assert_eq!(
        mapping
            .iter()
            .map(|entry| entry.family)
            .collect::<HashSet<_>>()
            .len(),
        24
    );
    assert_eq!(
        mapping
            .iter()
            .map(|entry| entry.family.descriptor().name)
            .collect::<HashSet<_>>()
            .len(),
        24
    );
}

#[test]
fn exhaustive_ordering_proof_mapping_rejects_every_coverage_drift_class() {
    let complete = complete_ordering_proof_mapping();

    let mut missing = complete.clone();
    missing.remove(0);

    let mut unexpected_inventory = CfId::ALL.to_vec();
    unexpected_inventory.retain(|family| *family != complete[0].family);

    let mut duplicate = complete.clone();
    duplicate.push(complete[0]);

    let mut conflicting = complete.clone();
    conflicting.push(OrderingProofEntry {
        proof: OrderingProof::VariablePropertyIndex,
        ..complete[0]
    });

    let mut wrong = complete.clone();
    let label_index = wrong
        .iter()
        .position(|entry| entry.family == CfId::LabelIndex)
        .unwrap();
    wrong[label_index].proof = OrderingProof::FixedComposite(FixedShape::NodeTy);

    let mut wrong_name = complete.clone();
    wrong_name[0].expected_name = "renamed_nodes";

    let mut wrong_codec = complete.clone();
    wrong_codec[0].expected_codec = Codec::U32;

    let mut short_inventory = CfId::ALL.to_vec();
    let removed = short_inventory.remove(0);
    let mut short_mapping = complete.clone();
    short_mapping.retain(|entry| entry.family != removed);

    let mut reordered_inventory = CfId::ALL;
    reordered_inventory.swap(0, 1);

    let mut duplicate_inventory = CfId::ALL;
    duplicate_inventory[1] = duplicate_inventory[0];

    for (name, mapping, inventory, class) in [
        (
            "missing mapping entry",
            missing.as_slice(),
            CfId::ALL.as_slice(),
            "class=missing-disposition",
        ),
        (
            "unexpected mapping entry",
            complete.as_slice(),
            unexpected_inventory.as_slice(),
            "class=unexpected-family",
        ),
        (
            "duplicate mapping entry",
            duplicate.as_slice(),
            CfId::ALL.as_slice(),
            "class=duplicate-disposition",
        ),
        (
            "conflicting mapping entry",
            conflicting.as_slice(),
            CfId::ALL.as_slice(),
            "class=conflicting-disposition",
        ),
        (
            "wrong proof disposition",
            wrong.as_slice(),
            CfId::ALL.as_slice(),
            "class=wrong-disposition",
        ),
        (
            "stable persisted name drift",
            wrong_name.as_slice(),
            CfId::ALL.as_slice(),
            "class=name-mismatch",
        ),
        (
            "neutral key codec drift",
            wrong_codec.as_slice(),
            CfId::ALL.as_slice(),
            "class=codec-mismatch",
        ),
        (
            "family total drift",
            short_mapping.as_slice(),
            short_inventory.as_slice(),
            "class=family-total-drift",
        ),
        (
            "inventory order drift",
            complete.as_slice(),
            reordered_inventory.as_slice(),
            "class=inventory-membership-or-order-drift",
        ),
        (
            "duplicate inventory identity",
            complete.as_slice(),
            duplicate_inventory.as_slice(),
            "class=duplicate-inventory-family",
        ),
    ] {
        let error = validate_ordering_proof_mapping(mapping, inventory).expect_err(name);
        assert!(
            error.contains(class),
            "{name}: missing {class:?} in {error}"
        );
        for required in [
            "ordering proof inventory divergence blocks Slice 2 acceptance",
            "RD-005/RD-013",
            "normalization is forbidden",
        ] {
            assert!(
                error.contains(required),
                "{name}: missing {required:?} in {error}"
            );
        }
    }
}

#[test]
fn directed_prop_index_keys_match_semantic_redb_and_neutral_ordering() {
    let key = |index, generation, value, node| VariableKey {
        index,
        generation,
        value,
        node,
    };
    let pairs = vec![
        (
            key(0, u32::MAX, CoreValue::Str("z".into()), u64::MAX),
            key(1, 0, CoreValue::Bool(false), 0),
        ),
        (
            key(7, 8, CoreValue::Str("z".into()), u64::MAX),
            key(7, 9, CoreValue::Bool(false), 0),
        ),
        (
            key(7, 9, CoreValue::Bool(true), u64::MAX),
            key(7, 9, CoreValue::Int(i64::MIN), 0),
        ),
        (
            key(7, 9, CoreValue::Int(i64::MAX), u64::MAX),
            key(7, 9, CoreValue::Str(String::new()), 0),
        ),
        (
            key(7, 9, CoreValue::Float(f64::NEG_INFINITY), u64::MAX),
            key(7, 9, CoreValue::Int(i64::MIN), 0),
        ),
        (
            key(7, 9, CoreValue::Int(i64::MAX), u64::MAX),
            key(7, 9, CoreValue::Float(f64::INFINITY), 0),
        ),
        (
            key(7, 9, CoreValue::Float(f64::INFINITY), u64::MAX),
            key(7, 9, CoreValue::Float(f64::NAN), 0),
        ),
        (
            key(7, 9, CoreValue::Int(1), 10),
            key(7, 9, CoreValue::Float(1.0), 11),
        ),
        (
            key(7, 9, CoreValue::Float(-0.0), 10),
            key(7, 9, CoreValue::Int(0), 11),
        ),
        (
            key(7, 9, CoreValue::Int(1), 10),
            key(7, 9, CoreValue::Float(1.0), 10),
        ),
        (
            key(7, 9, CoreValue::Float(-0.0), 10),
            key(7, 9, CoreValue::Float(0.0), 10),
        ),
        (
            key(7, 9, CoreValue::Str("a".into()), u64::MAX),
            key(7, 9, CoreValue::Str("a\0".into()), 0),
        ),
        (
            key(7, 9, CoreValue::Str("a\0".into()), u64::MAX),
            key(7, 9, CoreValue::Str("aa".into()), 0),
        ),
        (
            key(7, 9, CoreValue::Str("same".into()), u64::MAX - 1),
            key(7, 9, CoreValue::Str("same".into()), u64::MAX),
        ),
        (
            key(7, u32::MAX - 1, CoreValue::Str("z".into()), u64::MAX),
            key(7, u32::MAX, CoreValue::Bool(false), 0),
        ),
        (
            key(7, 0xff, CoreValue::Str("z".into()), u64::MAX),
            key(7, 0x100, CoreValue::Bool(false), 0),
        ),
        (
            key(7, 9, CoreValue::Str("same".into()), 0xff),
            key(7, 9, CoreValue::Str("same".into()), 0x100),
        ),
    ];

    for (left, right) in pairs {
        compare_all_variable_relations(&left, &right)
            .unwrap_or_else(|error| panic!("directed prop_index proof failed: {error}"));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn generated_prop_index_keys_match_semantic_redb_and_neutral_ordering(
        left_index in any::<u32>(),
        left_generation in any::<u32>(),
        left_value in indexable_value_strategy(),
        left_node in any::<u64>(),
        right_index in any::<u32>(),
        right_generation in any::<u32>(),
        right_value in indexable_value_strategy(),
        right_node in any::<u64>(),
    ) {
        let left = VariableKey {
            index: left_index,
            generation: left_generation,
            value: left_value,
            node: left_node,
        };
        let right = VariableKey {
            index: right_index,
            generation: right_generation,
            value: right_value,
            node: right_node,
        };
        if let Err(error) = compare_all_variable_relations(&left, &right) {
            return Err(TestCaseError::fail(error));
        }
    }
}

#[test]
fn prop_index_prefix_boundaries_match_real_redb_and_neutral_ordering() {
    let complete = VariableKey {
        index: 7,
        generation: 9,
        value: CoreValue::Str("a\0b".into()),
        node: 11,
    };
    let generation = generation_boundary(7, 9);
    let string_domain = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_lower(&CoreValue::Str(String::new())).unwrap(),
    );
    let string_prefix = value_boundary(7, 9, &crate::order_key::encode_string_prefix("a"));
    let string_prefix_upper = crate::order_key::successor(&string_prefix).unwrap();

    for (name, boundary, expected) in [
        ("generation prefix", generation, Ordering::Less),
        ("string-domain prefix", string_domain, Ordering::Less),
        ("embedded-NUL string prefix", string_prefix, Ordering::Less),
        (
            "embedded-NUL string-prefix successor",
            string_prefix_upper,
            Ordering::Greater,
        ),
        (
            "adjacent generation",
            generation_boundary(7, 10),
            Ordering::Greater,
        ),
    ] {
        compare_variable_boundary(name, &boundary, &complete, expected)
            .unwrap_or_else(|error| panic!("prop_index boundary proof failed: {error}"));
    }
}

#[test]
fn real_redb_prop_index_ranges_match_neutral_encoded_bounds() {
    let key = |index, generation, value, node| VariableKey {
        index,
        generation,
        value,
        node,
    };
    let keys = vec![
        key(7, 8, CoreValue::Str("z".into()), u64::MAX),
        key(7, 9, CoreValue::Bool(false), 0),
        key(7, 9, CoreValue::Bool(false), 2),
        key(7, 9, CoreValue::Bool(true), u64::MAX),
        key(7, 9, CoreValue::Float(f64::NEG_INFINITY), 0),
        key(7, 9, CoreValue::Int(i64::MIN), 0),
        key(7, 9, CoreValue::Int(-1), 0),
        key(7, 9, CoreValue::Int(0), 0),
        key(7, 9, CoreValue::Int(0), u64::MAX),
        key(7, 9, CoreValue::Int(1), 0),
        key(7, 9, CoreValue::Int(i64::MAX), u64::MAX),
        key(7, 9, CoreValue::Float(f64::INFINITY), 0),
        key(7, 9, CoreValue::Float(f64::NAN), u64::MAX),
        key(7, 9, CoreValue::Str(String::new()), 0),
        key(7, 9, CoreValue::Str("a".into()), 0),
        key(7, 9, CoreValue::Str("a".into()), u64::MAX),
        key(7, 9, CoreValue::Str("a\0".into()), 0),
        key(7, 9, CoreValue::Str("aa".into()), 0),
        key(7, 9, CoreValue::Str("b".into()), 0),
        key(7, 9, CoreValue::Str("carry".into()), 0xff),
        key(7, 9, CoreValue::Str("carry".into()), 0x100),
        key(7, 10, CoreValue::Bool(false), 0),
        key(7, u32::MAX, CoreValue::Str("x".into()), 0),
        key(8, 0, CoreValue::Bool(false), 0),
    ];
    let complete = |value: CoreValue, node| key(7, 9, value, node).bytes().unwrap();
    let generation_lo = generation_boundary(7, 9);
    let generation_hi = generation_boundary(7, 10);
    let bool_lo = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_lower(&CoreValue::Bool(false)).unwrap(),
    );
    let bool_hi = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_upper(&CoreValue::Bool(false)).unwrap(),
    );
    let number_lo = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_lower(&CoreValue::Int(0)).unwrap(),
    );
    let number_hi = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_upper(&CoreValue::Int(0)).unwrap(),
    );
    let string_lo = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_lower(&CoreValue::Str(String::new())).unwrap(),
    );
    let string_hi = value_boundary(
        7,
        9,
        &crate::order_key::type_domain_upper(&CoreValue::Str(String::new())).unwrap(),
    );
    let prefix_lo = value_boundary(7, 9, &crate::order_key::encode_string_prefix("a"));
    let prefix_hi = crate::order_key::successor(&prefix_lo).unwrap();
    let zero_lo = complete(CoreValue::Int(0), 0);
    let zero_hi = complete(CoreValue::Float(-0.0), u64::MAX);
    let false_lo = complete(CoreValue::Bool(false), 0);
    let false_hi = complete(CoreValue::Bool(false), 2);
    let nul = complete(CoreValue::Str("a\0".into()), 0);
    let carry_lo = complete(CoreValue::Str("carry".into()), 0xff);
    let carry_hi = complete(CoreValue::Str("carry".into()), 0x100);
    let cases = vec![
        ("unbounded", Bound::Unbounded, Bound::Unbounded),
        (
            "target generation",
            Bound::Included(generation_lo.clone()),
            Bound::Excluded(generation_hi.clone()),
        ),
        (
            "bool type domain",
            Bound::Included(bool_lo),
            Bound::Excluded(bool_hi),
        ),
        (
            "number type domain",
            Bound::Included(number_lo),
            Bound::Excluded(number_hi),
        ),
        (
            "string type domain",
            Bound::Included(string_lo),
            Bound::Excluded(string_hi),
        ),
        (
            "string prefix",
            Bound::Included(prefix_lo),
            Bound::Excluded(prefix_hi),
        ),
        (
            "numeric equality node extrema",
            Bound::Included(zero_lo.clone()),
            Bound::Included(zero_hi.clone()),
        ),
        (
            "exclusive endpoints",
            Bound::Excluded(zero_lo.clone()),
            Bound::Excluded(zero_hi.clone()),
        ),
        (
            "lower only included",
            Bound::Included(zero_lo.clone()),
            Bound::Unbounded,
        ),
        (
            "lower only excluded",
            Bound::Excluded(zero_lo.clone()),
            Bound::Unbounded,
        ),
        (
            "upper only included",
            Bound::Unbounded,
            Bound::Included(zero_hi.clone()),
        ),
        (
            "upper only excluded",
            Bound::Unbounded,
            Bound::Excluded(zero_hi.clone()),
        ),
        (
            "singleton embedded NUL",
            Bound::Included(nul.clone()),
            Bound::Included(nul.clone()),
        ),
        (
            "equal excluded empty",
            Bound::Excluded(nul.clone()),
            Bound::Included(nul),
        ),
        (
            "adjacent-node gap",
            Bound::Excluded(false_lo),
            Bound::Excluded(false_hi),
        ),
        (
            "node byte carry",
            Bound::Included(carry_lo),
            Bound::Included(carry_hi),
        ),
        (
            "reversed",
            Bound::Included(zero_hi),
            Bound::Included(zero_lo),
        ),
        (
            "adjacent generation rollover",
            Bound::Included(generation_boundary(7, u32::MAX)),
            Bound::Excluded(generation_boundary(8, 0)),
        ),
    ];

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-index-ranges").unwrap(),
    );
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path)).unwrap();
    let database = owned.handle();
    let write = database.begin_write().unwrap();
    {
        let mut table = write.open_table(definitions::PROP_INDEX).unwrap();
        for semantic_key in &keys {
            table
                .insert(semantic_key.bytes().unwrap().as_slice(), ())
                .unwrap();
        }
    }
    write.commit().unwrap();

    let read = database.begin_read().unwrap();
    let table = read.open_table(definitions::PROP_INDEX).unwrap();
    for (name, start, end) in cases {
        let actual = table
            .range::<&[u8]>((
                variable_bound_as_slice(&start),
                variable_bound_as_slice(&end),
            ))
            .unwrap()
            .map(|entry| entry.map(|(key, _value)| key.value().to_vec()))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let expected = expected_variable_range(&keys, &start, &end).unwrap();
        assert_eq!(
            actual, expected,
            "prop_index range divergence blocks acceptance under RD-005/RD-013: case={name}, start={start:?}, end={end:?}"
        );
    }

    drop(table);
    drop(read);
    owned.close().unwrap();
}

#[test]
fn fixed_registry_is_exactly_the_10_composite_families() {
    let expected = [
        (CfId::OutAdj, FixedShape::Out, "out_adj"),
        (CfId::InAdj, FixedShape::Out, "in_adj"),
        (CfId::OutPair, FixedShape::Pair, "out_pair"),
        (CfId::LabelIndex, FixedShape::Label, "label_index"),
        (CfId::Degree, FixedShape::Degree, "degree"),
        (CfId::SelfLoopDegree, FixedShape::NodeTy, "self_loop_degree"),
        (
            CfId::IndexByDefinition,
            FixedShape::IndexDef,
            "index_by_definition",
        ),
        (CfId::IndexCatalog, FixedShape::Generation, "index_catalog"),
        (
            CfId::StatIndexEntryCount,
            FixedShape::Generation,
            "stat_index_entry_count",
        ),
        (
            CfId::StatIndexDistinctCount,
            FixedShape::Generation,
            "stat_index_distinct_count",
        ),
    ];

    assert_eq!(FIXED_COMPOSITE_FAMILIES.len(), 10);
    assert_eq!(
        FIXED_COMPOSITE_FAMILIES
            .iter()
            .map(|(family, _shape, _name)| *family)
            .collect::<HashSet<_>>()
            .len(),
        10
    );

    for ((family, shape, name), (expected_family, expected_shape, expected_name)) in
        FIXED_COMPOSITE_FAMILIES.into_iter().zip(expected)
    {
        assert_eq!(family, expected_family);
        assert_eq!(shape, expected_shape);
        assert_eq!(name, expected_name);
        assert_eq!(family.descriptor().name, expected_name);
        assert_eq!(family.descriptor().key, shape.codec());

        let left = generated_fixed_key(shape, 0, 0, 0, 0, 0, 0);
        let right = generated_fixed_key(shape, 1, 1, 1, 1, 1, 1);
        compare_all_fixed_relations(family, shape, left, right)
            .unwrap_or_else(|error| panic!("fixed registry proof failed: {error}"));
    }
}

#[test]
fn directed_fixed_composite_boundaries_cover_every_tuple_position() {
    for (family, shape, _name) in FIXED_COMPOSITE_FAMILIES {
        for (left, right) in directed_fixed_pairs(shape) {
            compare_all_fixed_relations(family, shape, left, right)
                .unwrap_or_else(|error| panic!("directed fixed ordering proof failed: {error}"));
        }
    }
}

#[test]
fn real_redb_fixed_ranges_match_neutral_bounds_for_all_10_families() {
    macro_rules! insert_fixture {
        ($write:expr, $definition:expr, $shape:expr, $variant:ident, $value:expr) => {{
            let fixture = fixed_range_fixture($shape);
            let mut table = $write.open_table($definition).unwrap();
            for key in fixture.keys {
                let FixedBytes::$variant(bytes) = key.bytes() else {
                    panic!("wrong fixed width for {key:?}");
                };
                table.insert(&bytes, $value).unwrap();
            }
        }};
    }

    macro_rules! assert_ranges {
        ($read:expr, $definition:expr, $family:expr, $shape:expr, $width:literal) => {{
            let family = $family;
            let shape = $shape;
            let fixture = fixed_range_fixture(shape);
            let table = $read.open_table($definition).unwrap();
            for (name, start, end) in fixed_range_cases(&fixture) {
                let encoded_start = encode_fixed_bound(family, shape, &start).unwrap();
                let encoded_end = encode_fixed_bound(family, shape, &end).unwrap();
                let actual = table
                    .range::<&[u8; $width]>((
                        fixed_array_bound::<$width>(&encoded_start),
                        fixed_array_bound::<$width>(&encoded_end),
                    ))
                    .unwrap()
                    .map(|entry| {
                        entry.map(|(key, _value)| key.value().as_slice().to_vec())
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                let expected =
                    expected_fixed_range(family, shape, &fixture.keys, &start, &end).unwrap();
                assert_eq!(
                    actual,
                    expected,
                    "fixed range divergence blocks acceptance under RD-005/RD-013: family={family:?} ({}), case={name}, semantic_start={start:?}, semantic_end={end:?}, encoded_start={encoded_start:?}, encoded_end={encoded_end:?}",
                    family.descriptor().name,
                );
            }
        }};
    }

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("fixed-ranges").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path)).unwrap();
    let database = owned.handle();
    let write = database.begin_write().unwrap();
    insert_fixture!(write, definitions::OUT_ADJ, FixedShape::Out, B20, 1);
    insert_fixture!(write, definitions::IN_ADJ, FixedShape::Out, B20, 2);
    insert_fixture!(write, definitions::OUT_PAIR, FixedShape::Pair, B28, ());
    insert_fixture!(write, definitions::LABEL_INDEX, FixedShape::Label, B12, ());
    insert_fixture!(write, definitions::DEGREE, FixedShape::Degree, B13, 3);
    insert_fixture!(
        write,
        definitions::SELF_LOOP_DEGREE,
        FixedShape::NodeTy,
        B12,
        4
    );
    insert_fixture!(
        write,
        definitions::INDEX_BY_DEFINITION,
        FixedShape::IndexDef,
        B8,
        &[9; 8]
    );
    insert_fixture!(
        write,
        definitions::INDEX_CATALOG,
        FixedShape::Generation,
        B8,
        b"catalog".as_slice()
    );
    insert_fixture!(
        write,
        definitions::STAT_INDEX_ENTRY_COUNT,
        FixedShape::Generation,
        B8,
        5
    );
    insert_fixture!(
        write,
        definitions::STAT_INDEX_DISTINCT_COUNT,
        FixedShape::Generation,
        B8,
        6
    );
    write.commit().unwrap();

    let read = database.begin_read().unwrap();
    assert_ranges!(
        read,
        definitions::OUT_ADJ,
        CfId::OutAdj,
        FixedShape::Out,
        20
    );
    assert_ranges!(read, definitions::IN_ADJ, CfId::InAdj, FixedShape::Out, 20);
    assert_ranges!(
        read,
        definitions::OUT_PAIR,
        CfId::OutPair,
        FixedShape::Pair,
        28
    );
    assert_ranges!(
        read,
        definitions::LABEL_INDEX,
        CfId::LabelIndex,
        FixedShape::Label,
        12
    );
    assert_ranges!(
        read,
        definitions::DEGREE,
        CfId::Degree,
        FixedShape::Degree,
        13
    );
    assert_ranges!(
        read,
        definitions::SELF_LOOP_DEGREE,
        CfId::SelfLoopDegree,
        FixedShape::NodeTy,
        12
    );
    assert_ranges!(
        read,
        definitions::INDEX_BY_DEFINITION,
        CfId::IndexByDefinition,
        FixedShape::IndexDef,
        8
    );
    assert_ranges!(
        read,
        definitions::INDEX_CATALOG,
        CfId::IndexCatalog,
        FixedShape::Generation,
        8
    );
    assert_ranges!(
        read,
        definitions::STAT_INDEX_ENTRY_COUNT,
        CfId::StatIndexEntryCount,
        FixedShape::Generation,
        8
    );
    assert_ranges!(
        read,
        definitions::STAT_INDEX_DISTINCT_COUNT,
        CfId::StatIndexDistinctCount,
        FixedShape::Generation,
        8
    );
    drop(read);
    owned.close().unwrap();
}

#[test]
fn schema_v2_consumers_preserve_prefixes_and_one_out_pair_family() {
    assert_eq!(tables::SCHEMA_VERSION, 2);
    assert_eq!(
        FIXED_COMPOSITE_FAMILIES
            .iter()
            .copied()
            .filter(|(_family, shape, _name)| *shape == FixedShape::Pair)
            .map(|(family, shape, _name)| (family, shape))
            .collect::<Vec<_>>(),
        vec![(CfId::OutPair, FixedShape::Pair)]
    );
    assert_eq!(CfId::OutPair.descriptor().name, "out_pair");

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("fixed-consumers").unwrap(),
    );
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| crate::Database::create(path)).unwrap();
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

#[test]
fn registry_is_exactly_the_13_scalar_and_text_families() {
    let expected = [
        CfId::Nodes,
        CfId::Edges,
        CfId::LabelRev,
        CfId::ReltypeRev,
        CfId::PropkeyRev,
        CfId::StatLabelCount,
        CfId::StatReltypeCount,
        CfId::IndexNextGeneration,
        CfId::IndexJobs,
        CfId::Meta,
        CfId::LabelFwd,
        CfId::ReltypeFwd,
        CfId::PropkeyFwd,
    ];

    assert_eq!(SCALAR_TEXT_FAMILIES.len(), 13);
    assert_eq!(
        SCALAR_TEXT_FAMILIES.map(|(family, _kind, _name)| family),
        expected
    );
    assert_eq!(
        SCALAR_TEXT_FAMILIES
            .iter()
            .map(|(family, _kind, _name)| *family)
            .collect::<HashSet<_>>()
            .len(),
        13
    );

    for (family, kind, name) in SCALAR_TEXT_FAMILIES {
        let expected_codec = match kind {
            ScalarTextKind::U32 => Codec::U32,
            ScalarTextKind::U64 => Codec::U64,
            ScalarTextKind::Utf8 => Codec::Utf8,
        };
        assert_eq!(
            family.descriptor().key,
            expected_codec,
            "{} has the wrong proof disposition",
            family.descriptor().name
        );
        assert_eq!(family.descriptor().name, name);

        let (left, right) = representative_pair(kind);
        compare_pair(family, left, right)
            .unwrap_or_else(|error| panic!("ordering proof failed: {error}"));
    }
}

#[test]
fn directed_scalar_and_text_boundaries_cover_equality_and_both_directions() {
    let u32_pairs = [
        (0, 0),
        (0, u32::MAX),
        (0xff, 0x100),
        (0xffff, 0x1_0000),
        (0xff_ffff, 0x100_0000),
    ];
    let u64_pairs = [
        (0, 0),
        (0, u64::MAX),
        (0xff, 0x100),
        (0xffff, 0x1_0000),
        (0xff_ffff, 0x100_0000),
        (0xffff_ffff, 0x1_0000_0000),
        (0xff_ffff_ffff, 0x100_0000_0000),
        (0xffff_ffff_ffff, 0x1_0000_0000_0000),
        (0xff_ffff_ffff_ffff, 0x100_0000_0000_0000),
    ];
    let utf8_pairs = [
        ("", ""),
        ("", "a"),
        ("a", "aa"),
        ("a\0", "a\0b"),
        ("é", "ê"),
        ("λ", "🦀"),
    ];

    for (family, kind, _name) in SCALAR_TEXT_FAMILIES {
        match kind {
            ScalarTextKind::U32 => {
                for (left, right) in u32_pairs {
                    compare_all_relations(
                        family,
                        ScalarTextKey::U32(left),
                        ScalarTextKey::U32(right),
                    )
                    .unwrap_or_else(|error| panic!("directed ordering proof failed: {error}"));
                }
            }
            ScalarTextKind::U64 => {
                for (left, right) in u64_pairs {
                    compare_all_relations(
                        family,
                        ScalarTextKey::U64(left),
                        ScalarTextKey::U64(right),
                    )
                    .unwrap_or_else(|error| panic!("directed ordering proof failed: {error}"));
                }
            }
            ScalarTextKind::Utf8 => {
                for (left, right) in utf8_pairs {
                    compare_all_relations(
                        family,
                        ScalarTextKey::Utf8(left),
                        ScalarTextKey::Utf8(right),
                    )
                    .unwrap_or_else(|error| panic!("directed ordering proof failed: {error}"));
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    #[test]
    fn generated_scalar_and_text_pairs_cover_every_registered_family(
        left_u32 in any::<u32>(),
        right_u32 in any::<u32>(),
        left_u64 in any::<u64>(),
        right_u64 in any::<u64>(),
        left_utf8 in ".{0,24}",
        right_utf8 in ".{0,24}",
    ) {
        for (family, kind, _name) in SCALAR_TEXT_FAMILIES {
            let result = match kind {
                ScalarTextKind::U32 => compare_all_relations(
                    family,
                    ScalarTextKey::U32(left_u32),
                    ScalarTextKey::U32(right_u32),
                ),
                ScalarTextKind::U64 => compare_all_relations(
                    family,
                    ScalarTextKey::U64(left_u64),
                    ScalarTextKey::U64(right_u64),
                ),
                ScalarTextKind::Utf8 => compare_all_relations(
                    family,
                    ScalarTextKey::Utf8(&left_utf8),
                    ScalarTextKey::Utf8(&right_utf8),
                ),
            };
            prop_assert!(result.is_ok(), "{}", result.unwrap_err());
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    #[test]
    fn generated_fixed_composite_pairs_cover_every_registered_family(
        left_first_u64 in any::<u64>(),
        left_second_u64 in any::<u64>(),
        left_third_u64 in any::<u64>(),
        right_first_u64 in any::<u64>(),
        right_second_u64 in any::<u64>(),
        right_third_u64 in any::<u64>(),
        left_first_u32 in any::<u32>(),
        left_second_u32 in any::<u32>(),
        right_first_u32 in any::<u32>(),
        right_second_u32 in any::<u32>(),
        left_dir in 0_u8..=1,
        right_dir in 0_u8..=1,
    ) {
        for (family, shape, _name) in FIXED_COMPOSITE_FAMILIES {
            let left = generated_fixed_key(
                shape,
                left_first_u64,
                left_second_u64,
                left_third_u64,
                left_first_u32,
                left_second_u32,
                left_dir,
            );
            let right = generated_fixed_key(
                shape,
                right_first_u64,
                right_second_u64,
                right_third_u64,
                right_first_u32,
                right_second_u32,
                right_dir,
            );
            let result = compare_all_fixed_relations(family, shape, left, right);
            prop_assert!(result.is_ok(), "{}", result.unwrap_err());
        }
    }
}

#[test]
fn real_redb_scalar_ranges_match_neutral_encoded_bounds() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("scalar-ranges").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| redb::Database::create(path)).unwrap();
    let database = owned.handle();
    let u32_keys = [u32::MAX, 0x100, 0, 0xff, u32::MAX - 1, 1];
    let u64_keys = [u64::MAX, 0x1_0000, 0, 0xffff, u64::MAX - 1, 1];

    let write = database.begin_write().unwrap();
    {
        let mut nodes = write.open_table(definitions::NODES).unwrap();
        for key in u64_keys {
            nodes.insert(key, b"node".as_slice()).unwrap();
        }
    }
    {
        let mut jobs = write.open_table(definitions::INDEX_JOBS).unwrap();
        for key in u32_keys {
            jobs.insert(key, b"job".as_slice()).unwrap();
        }
    }
    write.commit().unwrap();

    let u32_cases = [
        ("unbounded", Bound::Unbounded, Bound::Unbounded),
        (
            "included carry",
            Bound::Included(0xff),
            Bound::Included(0x100),
        ),
        (
            "excluded lower",
            Bound::Excluded(0xff),
            Bound::Included(0x100),
        ),
        (
            "excluded upper",
            Bound::Included(0xff),
            Bound::Excluded(0x100),
        ),
        (
            "lower only",
            Bound::Included(u32::MAX - 1),
            Bound::Unbounded,
        ),
        ("upper only", Bound::Unbounded, Bound::Excluded(1)),
        ("singleton", Bound::Included(0xff), Bound::Included(0xff)),
        (
            "equal excluded empty",
            Bound::Excluded(0xff),
            Bound::Included(0xff),
        ),
        ("reversed", Bound::Included(0x100), Bound::Included(0xff)),
    ];
    let u64_cases = [
        ("unbounded", Bound::Unbounded, Bound::Unbounded),
        (
            "included carry",
            Bound::Included(0xffff),
            Bound::Included(0x1_0000),
        ),
        (
            "excluded lower",
            Bound::Excluded(0xffff),
            Bound::Included(0x1_0000),
        ),
        (
            "excluded upper",
            Bound::Included(0xffff),
            Bound::Excluded(0x1_0000),
        ),
        (
            "lower only",
            Bound::Included(u64::MAX - 1),
            Bound::Unbounded,
        ),
        ("upper only", Bound::Unbounded, Bound::Excluded(1)),
        (
            "singleton",
            Bound::Included(0xffff),
            Bound::Included(0xffff),
        ),
        (
            "equal excluded empty",
            Bound::Excluded(0xffff),
            Bound::Included(0xffff),
        ),
        (
            "reversed",
            Bound::Included(0x1_0000),
            Bound::Included(0xffff),
        ),
    ];

    let read = database.begin_read().unwrap();
    {
        let jobs = read.open_table(definitions::INDEX_JOBS).unwrap();
        for (name, start, end) in u32_cases {
            let result = jobs.range::<u32>((start, end));
            let actual = result
                .unwrap()
                .map(|entry| entry.map(|(key, _value)| key.value()))
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let expected = expected_u32(CfId::IndexJobs, &u32_keys, &start, &end);
            let encoded_start = encode_u32_bound(CfId::IndexJobs, &start);
            let encoded_end = encode_u32_bound(CfId::IndexJobs, &end);
            let actual_encoded = actual
                .iter()
                .map(|value| encoded_u32(CfId::IndexJobs, *value))
                .collect::<Vec<_>>();
            let expected_encoded = expected
                .iter()
                .map(|value| encoded_u32(CfId::IndexJobs, *value))
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected,
                "blocking ordering divergence under RD-005/RD-013: family={:?}, case={name}, encoded_start={encoded_start:?}, encoded_end={encoded_end:?}, actual_encoded={actual_encoded:?}, expected_encoded={expected_encoded:?}",
                CfId::IndexJobs,
            );
        }
    }
    {
        let nodes = read.open_table(definitions::NODES).unwrap();
        for (name, start, end) in u64_cases {
            let result = nodes.range::<u64>((start, end));
            let actual = result
                .unwrap()
                .map(|entry| entry.map(|(key, _value)| key.value()))
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let expected = expected_u64(CfId::Nodes, &u64_keys, &start, &end);
            let encoded_start = encode_u64_bound(CfId::Nodes, &start);
            let encoded_end = encode_u64_bound(CfId::Nodes, &end);
            let actual_encoded = actual
                .iter()
                .map(|value| encoded_u64(CfId::Nodes, *value))
                .collect::<Vec<_>>();
            let expected_encoded = expected
                .iter()
                .map(|value| encoded_u64(CfId::Nodes, *value))
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected,
                "blocking ordering divergence under RD-005/RD-013: family={:?}, case={name}, encoded_start={encoded_start:?}, encoded_end={encoded_end:?}, actual_encoded={actual_encoded:?}, expected_encoded={expected_encoded:?}",
                CfId::Nodes,
            );
        }
    }
    drop(read);
    owned.close().unwrap();
}
