//! Witness metadata: the producer's twelve field rules, re-derived, then its two reserved placeholders
//! (storage medium before commit, the order of the producer's `provenance::qualify`).
//!
//! The rules run in the producer's order (`ReproducibilityMetadata::validate`) and report the first
//! violation. A blank field fails its own rule first, so it is reported as blank, never as a
//! placeholder. The placeholders are the values the producer substitutes when it cannot resolve the
//! commit or was given no storage medium; evidence carrying either is not authoritative. Their text
//! is proven equal to the producer's constants. The Phase R Slice 8k case (a legacy-only zero cache
//! size decodes and is then rejected here) is proven in `evidence`'s tests, beside the governed
//! `LEGACY_CACHE_KEY` that every legacy fixture is built through.

use std::fmt;

use super::args::HardFloor;
use super::evidence::ReproducibilityMetadata;

/// The producer's `UNKNOWN_COMMIT_PLACEHOLDER`.
pub const UNKNOWN_COMMIT_PLACEHOLDER: &str = "unknown-commit";

/// The producer's `UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER`.
pub const UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER: &str = "unspecified-dev-filesystem";

/// The first metadata rule a witness breaks, in producer order, then the placeholders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataRule {
    EmptyDataset,
    ZeroCacheBytes,
    MissingCacheState,
    NoIndexes,
    BlankIndexIdentifier,
    MissingRuntimeFlavor,
    ZeroBatchSize,
    ZeroSampleCount,
    ZeroConcurrency,
    MissingCommitId,
    MissingPlatform,
    MissingStorageMedium,
    PlaceholderStorageMedium,
    PlaceholderCommitId,
}

/// A witness whose metadata breaks a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataError {
    pub floor: HardFloor,
    pub rule: MetadataRule,
}

impl fmt::Display for MetadataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} witness metadata: {:?}", self.floor, self.rule)
    }
}

fn blank(text: &str) -> bool {
    text.trim().is_empty()
}

/// The first rule `metadata` breaks, if any.
pub fn first_violation(metadata: &ReproducibilityMetadata) -> Option<MetadataRule> {
    let m = metadata;
    let rules = [
        (
            m.dataset_node_count == 0 || m.dataset_edge_count == 0,
            MetadataRule::EmptyDataset,
        ),
        (m.store_cache_bytes == 0, MetadataRule::ZeroCacheBytes),
        (blank(&m.cache_state), MetadataRule::MissingCacheState),
        (m.indexes.is_empty(), MetadataRule::NoIndexes),
        (
            m.indexes.iter().any(|index| blank(index)),
            MetadataRule::BlankIndexIdentifier,
        ),
        (blank(&m.runtime_flavor), MetadataRule::MissingRuntimeFlavor),
        (m.batch_size == 0, MetadataRule::ZeroBatchSize),
        (m.sample_count == 0, MetadataRule::ZeroSampleCount),
        (m.concurrency == 0, MetadataRule::ZeroConcurrency),
        (blank(&m.commit_id), MetadataRule::MissingCommitId),
        (blank(&m.platform), MetadataRule::MissingPlatform),
        (blank(&m.storage_medium), MetadataRule::MissingStorageMedium),
        (
            m.storage_medium.trim() == UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER,
            MetadataRule::PlaceholderStorageMedium,
        ),
        (
            m.commit_id.trim() == UNKNOWN_COMMIT_PLACEHOLDER,
            MetadataRule::PlaceholderCommitId,
        ),
    ];
    rules
        .into_iter()
        .find(|(broken, _)| *broken)
        .map(|(_, rule)| rule)
}

/// Check one requested witness's metadata.
pub fn check(floor: HardFloor, metadata: &ReproducibilityMetadata) -> Result<(), MetadataError> {
    match first_violation(metadata) {
        Some(rule) => Err(MetadataError { floor, rule }),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_policy::workspace_root;
    use crate::perf_gate::baseline::fixtures;

    fn metadata() -> ReproducibilityMetadata {
        fixtures::observations("abc").remove(1).metadata
    }

    type Edit = fn(&mut ReproducibilityMetadata);

    #[test]
    fn complete_metadata_passes() {
        assert_eq!(check(HardFloor::Hf1, &metadata()), Ok(()));
    }

    #[test]
    fn each_rule_fires_alone_in_producer_order() {
        let cases: [(Edit, MetadataRule); 16] = [
            (|m| m.dataset_node_count = 0, MetadataRule::EmptyDataset),
            (|m| m.dataset_edge_count = 0, MetadataRule::EmptyDataset),
            (|m| m.store_cache_bytes = 0, MetadataRule::ZeroCacheBytes),
            (
                |m| m.cache_state = " ".to_owned(),
                MetadataRule::MissingCacheState,
            ),
            (|m| m.indexes.clear(), MetadataRule::NoIndexes),
            (
                |m| m.indexes.push("\t".to_owned()),
                MetadataRule::BlankIndexIdentifier,
            ),
            (
                |m| m.runtime_flavor.clear(),
                MetadataRule::MissingRuntimeFlavor,
            ),
            (|m| m.batch_size = 0, MetadataRule::ZeroBatchSize),
            (|m| m.sample_count = 0, MetadataRule::ZeroSampleCount),
            (|m| m.concurrency = 0, MetadataRule::ZeroConcurrency),
            (
                |m| m.commit_id = "  ".to_owned(),
                MetadataRule::MissingCommitId,
            ),
            (|m| m.platform.clear(), MetadataRule::MissingPlatform),
            (
                |m| m.storage_medium.clear(),
                MetadataRule::MissingStorageMedium,
            ),
            (
                |m| m.commit_id = format!(" {UNKNOWN_COMMIT_PLACEHOLDER} "),
                MetadataRule::PlaceholderCommitId,
            ),
            (
                |m| m.storage_medium = UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER.to_owned(),
                MetadataRule::PlaceholderStorageMedium,
            ),
            (
                |m| m.storage_medium = format!("\t{UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER} "),
                MetadataRule::PlaceholderStorageMedium,
            ),
        ];
        for (edit, rule) in cases {
            let mut m = metadata();
            edit(&mut m);
            assert_eq!(
                check(HardFloor::Hf3, &m),
                Err(MetadataError {
                    floor: HardFloor::Hf3,
                    rule,
                }),
                "{rule:?}"
            );
        }
        // The first rule in order wins when several are broken.
        let mut m = metadata();
        m.concurrency = 0;
        m.store_cache_bytes = 0;
        m.storage_medium = UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER.to_owned();
        assert_eq!(first_violation(&m), Some(MetadataRule::ZeroCacheBytes));
        m.commit_id = UNKNOWN_COMMIT_PLACEHOLDER.to_owned();
        m.store_cache_bytes = 1;
        m.concurrency = 1;
        // Both placeholders: the storage medium is reported first, as the producer's `qualify` does.
        assert_eq!(
            first_violation(&m),
            Some(MetadataRule::PlaceholderStorageMedium)
        );
        m.storage_medium = "nvme-ssd".to_owned();
        assert_eq!(first_violation(&m), Some(MetadataRule::PlaceholderCommitId));
    }

    #[test]
    fn a_blank_field_is_reported_as_blank_not_as_a_placeholder() {
        let mut m = metadata();
        m.commit_id.clear();
        m.storage_medium = UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER.to_owned();
        assert_eq!(first_violation(&m), Some(MetadataRule::MissingCommitId));
        let mut m = metadata();
        m.storage_medium = " ".to_owned();
        assert_eq!(
            first_violation(&m),
            Some(MetadataRule::MissingStorageMedium)
        );
    }

    /// The value of the producer's `const <name>: &str = "...";` in `path`, read with syn.
    fn producer_const(path: &str, name: &str) -> String {
        let source = std::fs::read_to_string(workspace_root().join(path)).expect("producer source");
        let parsed = syn::parse_file(&source).expect("producer parses");
        parsed
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Const(item) if item.ident == name => match &*item.expr {
                    syn::Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(lit),
                        ..
                    }) => Some(lit.value()),
                    _ => None,
                },
                _ => None,
            })
            .unwrap_or_else(|| panic!("{path} declares {name}"))
    }

    #[test]
    fn the_placeholders_equal_the_producers_constants() {
        assert_eq!(
            producer_const(
                "crates/grax-server/benches/phase5_protocol/metadata.rs",
                "UNKNOWN_COMMIT_PLACEHOLDER"
            ),
            UNKNOWN_COMMIT_PLACEHOLDER
        );
        assert_eq!(
            producer_const(
                "crates/grax-server/benches/phase5_protocol/provenance.rs",
                "UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER"
            ),
            UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER
        );
    }
}
