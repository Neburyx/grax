//! Closed identities for Grax's persisted storage families.

use super::codec::Codec;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum CfId {
    Meta,
    Nodes,
    Edges,
    LabelFwd,
    LabelRev,
    ReltypeFwd,
    ReltypeRev,
    PropkeyFwd,
    PropkeyRev,
    OutAdj,
    InAdj,
    OutPair,
    LabelIndex,
    Degree,
    StatLabelCount,
    StatReltypeCount,
    SelfLoopDegree,
    IndexByDefinition,
    IndexCatalog,
    PropIndex,
    IndexNextGeneration,
    StatIndexEntryCount,
    StatIndexDistinctCount,
    IndexJobs,
    StatIndexValueCount,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FamilyDescriptor {
    pub(crate) name: &'static str,
    pub(crate) key: Codec,
    pub(crate) value: Codec,
}

impl CfId {
    pub(crate) const ALL: [Self; 25] = [
        Self::Meta,
        Self::Nodes,
        Self::Edges,
        Self::LabelFwd,
        Self::LabelRev,
        Self::ReltypeFwd,
        Self::ReltypeRev,
        Self::PropkeyFwd,
        Self::PropkeyRev,
        Self::OutAdj,
        Self::InAdj,
        Self::OutPair,
        Self::LabelIndex,
        Self::Degree,
        Self::StatLabelCount,
        Self::StatReltypeCount,
        Self::SelfLoopDegree,
        Self::IndexByDefinition,
        Self::IndexCatalog,
        Self::PropIndex,
        Self::IndexNextGeneration,
        Self::StatIndexEntryCount,
        Self::StatIndexDistinctCount,
        Self::IndexJobs,
        Self::StatIndexValueCount,
    ];

    pub(crate) const fn descriptor(self) -> FamilyDescriptor {
        use Codec::{Bytes, Fixed12, Fixed13, Fixed20, Fixed28, Fixed8, Unit, Utf8, U32, U64};

        match self {
            Self::Meta => FamilyDescriptor::new("meta", Utf8, Bytes),
            Self::Nodes => FamilyDescriptor::new("nodes", U64, Bytes),
            Self::Edges => FamilyDescriptor::new("edges", U64, Bytes),
            Self::LabelFwd => FamilyDescriptor::new("label_fwd", Utf8, U32),
            Self::LabelRev => FamilyDescriptor::new("label_rev", U32, Utf8),
            Self::ReltypeFwd => FamilyDescriptor::new("reltype_fwd", Utf8, U32),
            Self::ReltypeRev => FamilyDescriptor::new("reltype_rev", U32, Utf8),
            Self::PropkeyFwd => FamilyDescriptor::new("propkey_fwd", Utf8, U32),
            Self::PropkeyRev => FamilyDescriptor::new("propkey_rev", U32, Utf8),
            Self::OutAdj => FamilyDescriptor::new("out_adj", Fixed20, U64),
            Self::InAdj => FamilyDescriptor::new("in_adj", Fixed20, U64),
            Self::OutPair => FamilyDescriptor::new("out_pair", Fixed28, Unit),
            Self::LabelIndex => FamilyDescriptor::new("label_index", Fixed12, Unit),
            Self::Degree => FamilyDescriptor::new("degree", Fixed13, U64),
            Self::StatLabelCount => FamilyDescriptor::new("stat_label_count", U32, U64),
            Self::StatReltypeCount => FamilyDescriptor::new("stat_reltype_count", U32, U64),
            Self::SelfLoopDegree => FamilyDescriptor::new("self_loop_degree", Fixed12, U64),
            Self::IndexByDefinition => FamilyDescriptor::new("index_by_definition", Fixed8, Fixed8),
            Self::IndexCatalog => FamilyDescriptor::new("index_catalog", Fixed8, Bytes),
            Self::PropIndex => FamilyDescriptor::new("prop_index", Bytes, Unit),
            Self::IndexNextGeneration => FamilyDescriptor::new("index_next_generation", U32, U32),
            Self::StatIndexEntryCount => {
                FamilyDescriptor::new("stat_index_entry_count", Fixed8, U64)
            }
            Self::StatIndexDistinctCount => {
                FamilyDescriptor::new("stat_index_distinct_count", Fixed8, U64)
            }
            Self::IndexJobs => FamilyDescriptor::new("index_jobs", U32, Bytes),
            Self::StatIndexValueCount => {
                FamilyDescriptor::new("stat_index_value_count", Bytes, U64)
            }
        }
    }
}

impl FamilyDescriptor {
    const fn new(name: &'static str, key: Codec, value: Codec) -> Self {
        Self { name, key, value }
    }
}

const _: () = {
    assert!(CfId::ALL.len() == 25);
    let mut index = 0;
    while index < CfId::ALL.len() {
        let descriptor = CfId::ALL[index].descriptor();
        assert!(!descriptor.name.is_empty());
        let _ = descriptor.key;
        let _ = descriptor.value;
        index += 1;
    }
};

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn inventory_has_exactly_25_unique_typed_identities_and_names() {
        assert_eq!(CfId::ALL.len(), 25);
        assert_eq!(CfId::ALL.into_iter().collect::<HashSet<_>>().len(), 25);
        assert_eq!(
            CfId::ALL
                .into_iter()
                .map(|id| id.descriptor().name)
                .collect::<HashSet<_>>()
                .len(),
            25
        );
    }

    #[test]
    fn every_family_has_the_exact_persisted_name_and_codec_disposition() {
        use Codec::{Bytes, Fixed12, Fixed13, Fixed20, Fixed28, Fixed8, Unit, Utf8, U32, U64};

        let expected = [
            (CfId::Meta, "meta", Utf8, Bytes),
            (CfId::Nodes, "nodes", U64, Bytes),
            (CfId::Edges, "edges", U64, Bytes),
            (CfId::LabelFwd, "label_fwd", Utf8, U32),
            (CfId::LabelRev, "label_rev", U32, Utf8),
            (CfId::ReltypeFwd, "reltype_fwd", Utf8, U32),
            (CfId::ReltypeRev, "reltype_rev", U32, Utf8),
            (CfId::PropkeyFwd, "propkey_fwd", Utf8, U32),
            (CfId::PropkeyRev, "propkey_rev", U32, Utf8),
            (CfId::OutAdj, "out_adj", Fixed20, U64),
            (CfId::InAdj, "in_adj", Fixed20, U64),
            (CfId::OutPair, "out_pair", Fixed28, Unit),
            (CfId::LabelIndex, "label_index", Fixed12, Unit),
            (CfId::Degree, "degree", Fixed13, U64),
            (CfId::StatLabelCount, "stat_label_count", U32, U64),
            (CfId::StatReltypeCount, "stat_reltype_count", U32, U64),
            (CfId::SelfLoopDegree, "self_loop_degree", Fixed12, U64),
            (
                CfId::IndexByDefinition,
                "index_by_definition",
                Fixed8,
                Fixed8,
            ),
            (CfId::IndexCatalog, "index_catalog", Fixed8, Bytes),
            (CfId::PropIndex, "prop_index", Bytes, Unit),
            (CfId::IndexNextGeneration, "index_next_generation", U32, U32),
            (
                CfId::StatIndexEntryCount,
                "stat_index_entry_count",
                Fixed8,
                U64,
            ),
            (
                CfId::StatIndexDistinctCount,
                "stat_index_distinct_count",
                Fixed8,
                U64,
            ),
            (CfId::IndexJobs, "index_jobs", U32, Bytes),
            (
                CfId::StatIndexValueCount,
                "stat_index_value_count",
                Bytes,
                U64,
            ),
        ];

        assert_eq!(
            CfId::ALL.map(CfId::descriptor),
            expected.map(|(id, name, key, value)| {
                assert_eq!(id.descriptor(), FamilyDescriptor::new(name, key, value));
                id.descriptor()
            })
        );
    }
}
