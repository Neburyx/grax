//! Ordering inventory and cases shared by the ordering evidence of every backend selection: the
//! 25-family proof inventory, the fixed-width and variable-length key shapes with their semantic
//! orders, and the byte-boundary cases. Nothing here depends on an engine, so each selection checks
//! its persisted order against the same expectations.

use std::cmp::Ordering;
use std::collections::HashSet;

use grax_core::{cmp::total_cmp, Value as CoreValue};

use super::codec::Codec;
use super::family::CfId;
use crate::tables;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ScalarTextKind {
    U32,
    U64,
    Utf8,
}

pub(super) const SCALAR_TEXT_FAMILIES: [(CfId, ScalarTextKind, &str); 13] = [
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
pub(super) enum FixedShape {
    Out,
    Pair,
    Label,
    Degree,
    NodeTy,
    IndexDef,
    Generation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FixedKey {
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
pub(super) enum FixedBytes {
    B8([u8; 8]),
    B12([u8; 12]),
    B13([u8; 13]),
    B20([u8; 20]),
    B28([u8; 28]),
}

pub(super) const FIXED_COMPOSITE_FAMILIES: [(CfId, FixedShape, &str); 10] = [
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

pub(super) const EXPECTED_FAMILY_NAME_ORDER: [&str; 25] = [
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
    "stat_index_value_count",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OrderingProof {
    ScalarText(ScalarTextKind),
    FixedComposite(FixedShape),
    VariablePropertyIndex,
    VariableValueCount,
}

impl OrderingProof {
    pub(super) const fn key_codec(self) -> Codec {
        match self {
            Self::ScalarText(ScalarTextKind::U32) => Codec::U32,
            Self::ScalarText(ScalarTextKind::U64) => Codec::U64,
            Self::ScalarText(ScalarTextKind::Utf8) => Codec::Utf8,
            Self::FixedComposite(shape) => shape.codec(),
            Self::VariablePropertyIndex | Self::VariableValueCount => Codec::Bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct OrderingProofEntry {
    pub(super) family: CfId,
    pub(super) proof: OrderingProof,
    pub(super) expected_name: &'static str,
    pub(super) expected_codec: Codec,
}

pub(super) fn complete_ordering_proof_mapping() -> Vec<OrderingProofEntry> {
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
        .chain([OrderingProofEntry {
            family: CfId::StatIndexValueCount,
            proof: OrderingProof::VariableValueCount,
            expected_name: "stat_index_value_count",
            expected_codec: Codec::Bytes,
        }])
        .collect()
}

pub(super) fn expected_ordering_proof(family: CfId) -> Option<OrderingProof> {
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
        .or_else(|| {
            (family == CfId::StatIndexValueCount).then_some(OrderingProof::VariableValueCount)
        })
}

pub(super) fn ordering_inventory_error(class: &str, detail: impl std::fmt::Display) -> String {
    format!(
        "ordering proof inventory divergence: proof or family normalization is forbidden: \
         class={class}, {detail}"
    )
}

pub(super) fn validate_ordering_proof_mapping(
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
    if inventory.len() != 25 {
        return Err(ordering_inventory_error(
            "family-total-drift",
            format_args!("expected=25, actual={}", inventory.len()),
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
        .filter(|entry| {
            matches!(
                entry.proof,
                OrderingProof::VariablePropertyIndex | OrderingProof::VariableValueCount
            )
        })
        .count();
    if (scalar_count, fixed_count, variable_count, mapping.len()) != (13, 10, 2, 25) {
        return Err(ordering_inventory_error(
            "proof-group-arithmetic-drift",
            format_args!(
                "expected=13+10+2=25, actual={scalar_count}+{fixed_count}+{variable_count}={}",
                mapping.len()
            ),
        ));
    }
    Ok(())
}

impl FixedShape {
    pub(super) const fn codec(self) -> Codec {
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
    pub(super) const fn shape(self) -> FixedShape {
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

    pub(super) fn bytes(self) -> FixedBytes {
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

    pub(super) fn semantic_compare(self, other: Self) -> Result<Ordering, String> {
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
    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::B8(value) => value,
            Self::B12(value) => value,
            Self::B13(value) => value,
            Self::B20(value) => value,
            Self::B28(value) => value,
        }
    }
}

pub(super) fn generated_fixed_key(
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

pub(super) const U32_TRANSITIONS: [(u32, u32); 4] = [
    (0, u32::MAX),
    (0xff, 0x100),
    (0xffff, 0x1_0000),
    (0xff_ffff, 0x100_0000),
];

pub(super) const U64_TRANSITIONS: [(u64, u64); 8] = [
    (0, u64::MAX),
    (0xff, 0x100),
    (0xffff, 0x1_0000),
    (0xff_ffff, 0x100_0000),
    (0xffff_ffff, 0x1_0000_0000),
    (0xff_ffff_ffff, 0x100_0000_0000),
    (0xffff_ffff_ffff, 0x1_0000_0000_0000),
    (0xff_ffff_ffff_ffff, 0x100_0000_0000_0000),
];

pub(super) fn directed_fixed_pairs(shape: FixedShape) -> Vec<(FixedKey, FixedKey)> {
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

#[derive(Clone, Debug)]
pub(super) struct VariableKey {
    pub(super) index: u32,
    pub(super) generation: u32,
    pub(super) value: CoreValue,
    pub(super) node: u64,
}

impl VariableKey {
    pub(super) fn bytes(&self) -> Result<Vec<u8>, String> {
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

    pub(super) fn semantic_compare(&self, other: &Self) -> Ordering {
        self.index
            .cmp(&other.index)
            .then_with(|| self.generation.cmp(&other.generation))
            .then_with(|| total_cmp(&self.value, &other.value))
            .then_with(|| self.node.cmp(&other.node))
    }
}

/// The directed `prop_index` key pairs: each pair is ordered by its semantic comparison, across the
/// boundaries between the index, generation, value kind, value and node positions.
pub(super) fn directed_variable_pairs() -> Vec<(VariableKey, VariableKey)> {
    let key = |index, generation, value, node| VariableKey {
        index,
        generation,
        value,
        node,
    };
    vec![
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
    ]
}

/// The order-key bytes of representative values, written out by hand from the layout (type tag, number
/// class byte, bias-1200 exponent, normalized mantissa, escaped NUL, terminator) and listed in
/// ascending semantic order. They are literals, not encoder output, so a change to the encoding
/// fails here even when every comparison that reuses the encoder still agrees with itself.
pub(super) fn frozen_order_keys() -> Vec<(CoreValue, Vec<u8>)> {
    let high_bit = |head: [u8; 4]| [&head[..], &[0x80, 0, 0, 0, 0, 0, 0, 0]].concat();
    vec![
        (CoreValue::Bool(false), vec![0x00, 0x00]),
        (CoreValue::Bool(true), vec![0x00, 0x01]),
        (CoreValue::Float(f64::NEG_INFINITY), vec![0x01, 0x00]),
        (
            CoreValue::Float(-f64::MAX),
            vec![
                0x01, 0x01, 0xF7, 0x8F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0xFF,
            ],
        ),
        (
            CoreValue::Int(i64::MIN),
            vec![
                0x01, 0x01, 0xFB, 0x4F, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
            ],
        ),
        (
            CoreValue::Int(-1),
            vec![
                0x01, 0x01, 0xFB, 0x8E, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
            ],
        ),
        (
            CoreValue::Float(-0.5),
            vec![
                0x01, 0x01, 0xFB, 0x8F, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
            ],
        ),
        (CoreValue::Float(-0.0), vec![0x01, 0x02]),
        (CoreValue::Int(0), vec![0x01, 0x02]),
        (CoreValue::Float(0.0), vec![0x01, 0x02]),
        (
            CoreValue::Float(f64::from_bits(1)),
            high_bit([0x01, 0x03, 0x00, 0x3F]),
        ),
        (CoreValue::Float(0.5), high_bit([0x01, 0x03, 0x04, 0x70])),
        (CoreValue::Int(1), high_bit([0x01, 0x03, 0x04, 0x71])),
        (CoreValue::Float(1.0), high_bit([0x01, 0x03, 0x04, 0x71])),
        (
            CoreValue::Float(1.5),
            vec![0x01, 0x03, 0x04, 0x71, 0xC0, 0, 0, 0, 0, 0, 0, 0],
        ),
        (CoreValue::Int(2), high_bit([0x01, 0x03, 0x04, 0x72])),
        (
            CoreValue::Int(i64::MAX),
            vec![
                0x01, 0x03, 0x04, 0xAF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE,
            ],
        ),
        (
            CoreValue::Float(9_223_372_036_854_775_808.0),
            high_bit([0x01, 0x03, 0x04, 0xB0]),
        ),
        (
            CoreValue::Float(f64::MAX),
            vec![
                0x01, 0x03, 0x08, 0x70, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xF8, 0x00,
            ],
        ),
        (CoreValue::Float(f64::INFINITY), vec![0x01, 0x04]),
        (CoreValue::Float(f64::NAN), vec![0x01, 0x05]),
        (CoreValue::Str(String::new()), vec![0x02, 0x00, 0x00]),
        (
            CoreValue::Str("\0".into()),
            vec![0x02, 0x00, 0xFF, 0x00, 0x00],
        ),
        (CoreValue::Str("a".into()), vec![0x02, 0x61, 0x00, 0x00]),
        (
            CoreValue::Str("a\0".into()),
            vec![0x02, 0x61, 0x00, 0xFF, 0x00, 0x00],
        ),
        (
            CoreValue::Str("aa".into()),
            vec![0x02, 0x61, 0x61, 0x00, 0x00],
        ),
        (
            CoreValue::Str("\u{e9}".into()),
            vec![0x02, 0xC3, 0xA9, 0x00, 0x00],
        ),
    ]
}

/// Complete `prop_index` keys spelled out byte by byte, so the index, generation and node positions,
/// their big-endian width and the order-key segment between them are fixed as well.
pub(super) fn frozen_prop_index_keys() -> Vec<(VariableKey, Vec<u8>)> {
    let key = |value, node| VariableKey {
        index: 0x0102_0304,
        generation: 0x0506_0708,
        value,
        node,
    };
    vec![
        (
            key(CoreValue::Bool(true), 0x090A_0B0C_0D0E_0F10),
            vec![
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00, 0x01, 0x09, 0x0A, 0x0B, 0x0C,
                0x0D, 0x0E, 0x0F, 0x10,
            ],
        ),
        (
            key(CoreValue::Int(1), 0x0000_0000_0000_0102),
            vec![
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01, 0x03, 0x04, 0x71, 0x80, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02,
            ],
        ),
        (
            key(CoreValue::Float(f64::NAN), u64::MAX),
            vec![
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01, 0x05, 0xFF, 0xFF, 0xFF, 0xFF,
                0xFF, 0xFF, 0xFF, 0xFF,
            ],
        ),
        (
            key(CoreValue::Str("a\0".into()), 0x1112_1314_1516_1718),
            vec![
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x02, 0x61, 0x00, 0xFF, 0x00, 0x00,
                0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18,
            ],
        ),
    ]
}

/// Checks the frozen order keys against the encoder and against the semantic order: the list ascends,
/// equal values share one key, and every semantically greater value has strictly greater bytes.
pub(super) fn check_frozen_order_keys(vectors: &[(CoreValue, Vec<u8>)]) -> Result<(), String> {
    for (value, frozen) in vectors {
        let encoded = crate::order_key::encode(value)
            .map_err(|error| format!("order key rejected {value:?}: {error}"))?;
        if &encoded != frozen {
            return Err(format!(
                "order key for {value:?} is {encoded:?}, frozen bytes are {frozen:?}"
            ));
        }
    }
    for pair in vectors.windows(2) {
        let (left, right) = (&pair[0], &pair[1]);
        let semantic = total_cmp(&left.0, &right.0);
        if semantic == Ordering::Greater || semantic != left.1.cmp(&right.1) {
            return Err(format!(
                "frozen order keys for {:?} and {:?} are not in ascending semantic order {semantic:?}",
                left.0, right.0
            ));
        }
    }
    Ok(())
}

/// Checks the frozen complete `prop_index` keys against the shared key builder.
pub(super) fn check_frozen_prop_index_keys(
    vectors: &[(VariableKey, Vec<u8>)],
) -> Result<(), String> {
    for (key, frozen) in vectors {
        let built = key.bytes()?;
        if &built != frozen {
            return Err(format!(
                "prop_index key for {key:?} is {built:?}, frozen bytes are {frozen:?}"
            ));
        }
    }
    Ok(())
}

mod tests {
    use super::*;

    #[test]
    fn frozen_order_keys_hold_and_drift_is_rejected() {
        check_frozen_order_keys(&frozen_order_keys()).unwrap();
        check_frozen_prop_index_keys(&frozen_prop_index_keys()).unwrap();

        for position in 0..frozen_order_keys().len() {
            let mut drifted = frozen_order_keys();
            *drifted[position].1.last_mut().unwrap() ^= 1;
            assert!(check_frozen_order_keys(&drifted).is_err(), "{position}");
        }
        let mut reordered = frozen_order_keys();
        reordered.swap(1, 2);
        assert!(check_frozen_order_keys(&reordered).is_err());

        for position in 0..frozen_prop_index_keys().len() {
            let mut drifted = frozen_prop_index_keys();
            drifted[position].1[3] ^= 1;
            assert!(
                check_frozen_prop_index_keys(&drifted).is_err(),
                "{position}"
            );
        }
    }

    #[test]
    fn frozen_order_keys_distinguish_semantically_distinct_values() {
        let vectors = frozen_order_keys();
        for (left, right) in vectors.iter().zip(vectors.iter().skip(1)) {
            let equal = total_cmp(&left.0, &right.0) == Ordering::Equal;
            assert_eq!(equal, left.1 == right.1, "{:?} and {:?}", left.0, right.0);
        }
    }

    #[test]
    fn ordering_proof_mapping_rejects_every_coverage_drift_class() {
        let complete = complete_ordering_proof_mapping();
        validate_ordering_proof_mapping(&complete, &CfId::ALL).unwrap();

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
                "ordering proof inventory divergence",
                "proof or family normalization is forbidden",
            ] {
                assert!(
                    error.contains(required),
                    "{name}: missing {required:?} in {error}"
                );
            }
        }
    }

    #[test]
    fn composite_families_are_exactly_these_ten() {
        let expected = [
            (CfId::OutAdj, FixedShape::Out, Codec::Fixed20, "out_adj"),
            (CfId::InAdj, FixedShape::Out, Codec::Fixed20, "in_adj"),
            (CfId::OutPair, FixedShape::Pair, Codec::Fixed28, "out_pair"),
            (
                CfId::LabelIndex,
                FixedShape::Label,
                Codec::Fixed12,
                "label_index",
            ),
            (CfId::Degree, FixedShape::Degree, Codec::Fixed13, "degree"),
            (
                CfId::SelfLoopDegree,
                FixedShape::NodeTy,
                Codec::Fixed12,
                "self_loop_degree",
            ),
            (
                CfId::IndexByDefinition,
                FixedShape::IndexDef,
                Codec::Fixed8,
                "index_by_definition",
            ),
            (
                CfId::IndexCatalog,
                FixedShape::Generation,
                Codec::Fixed8,
                "index_catalog",
            ),
            (
                CfId::StatIndexEntryCount,
                FixedShape::Generation,
                Codec::Fixed8,
                "stat_index_entry_count",
            ),
            (
                CfId::StatIndexDistinctCount,
                FixedShape::Generation,
                Codec::Fixed8,
                "stat_index_distinct_count",
            ),
        ];
        let actual = FIXED_COMPOSITE_FAMILIES
            .map(|(family, shape, name)| (family, shape, family.descriptor().key, name));
        assert_eq!(actual, expected);
        for (family, shape, codec, name) in expected {
            assert_eq!(family.descriptor().name, name);
            assert_eq!(shape.codec(), codec, "{name}");
        }
        let pairs: Vec<CfId> = expected
            .iter()
            .filter(|(_, shape, _, _)| *shape == FixedShape::Pair)
            .map(|(family, _, _, _)| *family)
            .collect();
        assert_eq!(pairs, [CfId::OutPair]);
    }

    #[test]
    fn scalar_and_text_families_are_exactly_these_thirteen() {
        use ScalarTextKind::{Utf8, U32, U64};
        let expected = [
            (CfId::Nodes, U64, Codec::U64, "nodes"),
            (CfId::Edges, U64, Codec::U64, "edges"),
            (CfId::LabelRev, U32, Codec::U32, "label_rev"),
            (CfId::ReltypeRev, U32, Codec::U32, "reltype_rev"),
            (CfId::PropkeyRev, U32, Codec::U32, "propkey_rev"),
            (CfId::StatLabelCount, U32, Codec::U32, "stat_label_count"),
            (
                CfId::StatReltypeCount,
                U32,
                Codec::U32,
                "stat_reltype_count",
            ),
            (
                CfId::IndexNextGeneration,
                U32,
                Codec::U32,
                "index_next_generation",
            ),
            (CfId::IndexJobs, U32, Codec::U32, "index_jobs"),
            (CfId::Meta, Utf8, Codec::Utf8, "meta"),
            (CfId::LabelFwd, Utf8, Codec::Utf8, "label_fwd"),
            (CfId::ReltypeFwd, Utf8, Codec::Utf8, "reltype_fwd"),
            (CfId::PropkeyFwd, Utf8, Codec::Utf8, "propkey_fwd"),
        ];
        let actual = SCALAR_TEXT_FAMILIES
            .map(|(family, kind, name)| (family, kind, family.descriptor().key, name));
        assert_eq!(actual, expected);
        for (family, _, _, name) in expected {
            assert_eq!(family.descriptor().name, name);
        }
    }
}
