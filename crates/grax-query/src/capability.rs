//! The single engine-owned R14 capability matrix.
//!
//! The Stage-2 registry names concepts without status. This module is the only production source
//! that says which A4 capabilities are shipped; embedded and server surfaces only project it.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::OnceLock;

use grax_core::{
    CapabilityEntry, CapabilityFormatError, CapabilityId, CapabilityMetadata, CapabilitySnapshot,
};

use crate::physical::DEFAULT_APPLY_UNWIND_LIMIT;

pub const UNWIND_SUBSET_ID: &str = "cap.a4.unwind.subset";
pub const UNWIND_LIMITS_ID: &str = "cap.a4.unwind.limits";
pub const CAPABILITY_MATRIX_ID: &str = "cap.a4.capability_matrix";
pub const UNWIND_PLAN_SHAPE_ID: &str = "cap.a4.plan_shape.unwind_generator";

pub const INDEXED_UPDATE_THROUGHPUT_ID: &str = "cap.a4.write.indexed_update_throughput";
pub const RELATIONSHIP_CREATE_COMPARISON_ID: &str = "cap.a4.write.relationship_create_comparison";
pub const NEGATIVE_CONTRACT_ID: &str = "cap.a4.api.negative_contract";
pub const UNWIND_HELPERS_ID: &str = "cap.a4.client_helpers.unwind";
pub const CLAIM_SURFACE_ID: &str = "cap.a4.claim_surface.completeness";
pub const REPORT_PROVENANCE_ID: &str = "cap.a4.report.provenance_binding";

#[derive(Clone, Debug)]
struct CapabilityFact {
    id: String,
    metadata: Vec<(String, String)>,
}

fn metadata(entries: &[(&str, &str)]) -> Vec<(String, String)> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

static PRODUCTION_CAPABILITY_FACTS: OnceLock<Vec<CapabilityFact>> = OnceLock::new();

fn production_facts() -> &'static [CapabilityFact] {
    PRODUCTION_CAPABILITY_FACTS.get_or_init(build_production_facts)
}

fn build_production_facts() -> Vec<CapabilityFact> {
    let mut limits = metadata(&[
        ("byte_policy", "shared_governor_reserve_before_clone"),
        ("status", "supported"),
        ("work_policy", "cumulative_applyunwind_output_rows"),
    ]);
    let limit = DEFAULT_APPLY_UNWIND_LIMIT.to_string();
    limits.push(("max_rows".to_owned(), limit.clone()));
    limits.push(("max_unwind_list_len".to_owned(), limit));

    vec![
        CapabilityFact {
            id: CAPABILITY_MATRIX_ID.to_owned(),
            metadata: metadata(&[
                (
                    "exclusions",
                    "merge,bolt,general_batching,cross_request_transactions",
                ),
                ("oracle", "r22"),
                ("schema_version", "1"),
                ("status", "supported"),
            ]),
        },
        CapabilityFact {
            id: UNWIND_PLAN_SHAPE_ID.to_owned(),
            metadata: metadata(&[
                (
                    "capability_refs",
                    "cap.a4.unwind.subset,cap.a4.unwind.limits,cap.a4.plan_shape.unwind_generator",
                ),
                ("operator", "ApplyUnwind"),
                ("source_rendering", "allowlisted_shape_only"),
                ("status", "supported"),
            ]),
        },
        CapabilityFact {
            id: UNWIND_LIMITS_ID.to_owned(),
            metadata: limits,
        },
        CapabilityFact {
            id: UNWIND_SUBSET_ID.to_owned(),
            metadata: metadata(&[
                ("clause_positions", "leading,after_with"),
                (
                    "consumer_positions",
                    "match_inline,match_where,create_properties,set_values,return,with,delete_target,set_target,remove_target",
                ),
                (
                    "empty_input",
                    "null_or_empty_list_zero_rows,other_value_singleton",
                ),
                ("ordering", "grax_source_list_order"),
                (
                    "public_errors",
                    "UnsupportedStatement,InvalidQuery,UnknownParameter,TypeError,ResourceLimit,Cancelled,DeadlineExceeded",
                ),
                (
                    "scoping",
                    "other_slot,no_shadowing",
                ),
                ("source_shapes", "parameter,nested_unwind_map_field,list_literal,variable,expression"),
                ("status", "supported"),
            ]),
        },
    ]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CapabilityMatrixError {
    InvalidFormat,
    DuplicateIdentifier,
    UnknownIdentifier,
    StaleEntry,
    ContradictoryEntry,
}

impl fmt::Display for CapabilityMatrixError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidFormat => "invalid capability matrix format",
            Self::DuplicateIdentifier => "duplicate capability matrix identifier",
            Self::UnknownIdentifier => "unknown capability matrix identifier",
            Self::StaleEntry => "stale capability matrix entry",
            Self::ContradictoryEntry => "contradictory capability matrix entry",
        })
    }
}

impl std::error::Error for CapabilityMatrixError {}

impl From<CapabilityFormatError> for CapabilityMatrixError {
    fn from(error: CapabilityFormatError) -> Self {
        match error {
            CapabilityFormatError::DuplicateIdentifier => Self::DuplicateIdentifier,
            CapabilityFormatError::InvalidIdentifier
            | CapabilityFormatError::InvalidMetadata
            | CapabilityFormatError::EntryCountExceeded => Self::InvalidFormat,
        }
    }
}

static PRODUCTION_CAPABILITY_MATRIX: OnceLock<Result<CapabilitySnapshot, CapabilityMatrixError>> =
    OnceLock::new();

pub fn production_capability_matrix() -> Result<&'static CapabilitySnapshot, CapabilityMatrixError>
{
    match PRODUCTION_CAPABILITY_MATRIX.get_or_init(|| validate_facts(production_facts())) {
        Ok(snapshot) => Ok(snapshot),
        Err(error) => Err(*error),
    }
}

fn entry_from_fact(fact: CapabilityFact) -> Result<CapabilityEntry, CapabilityMatrixError> {
    Ok(CapabilityEntry::new(
        CapabilityId::parse(&fact.id)?,
        CapabilityMetadata::new(fact.metadata)?,
    ))
}

fn validate_facts(facts: &[CapabilityFact]) -> Result<CapabilitySnapshot, CapabilityMatrixError> {
    let snapshot = CapabilitySnapshot::new(
        facts
            .iter()
            .cloned()
            .map(entry_from_fact)
            .collect::<Result<Vec<_>, _>>()?,
    )?;
    let expected = production_facts()
        .iter()
        .map(|fact| {
            (
                fact.id.as_str(),
                fact.metadata.iter().cloned().collect::<BTreeMap<_, _>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    for fact in facts {
        let Some(expected_metadata) = expected.get(fact.id.as_str()) else {
            return Err(CapabilityMatrixError::UnknownIdentifier);
        };
        let actual_metadata = fact.metadata.iter().cloned().collect::<BTreeMap<_, _>>();
        if actual_metadata.get("schema_version") != expected_metadata.get("schema_version") {
            return Err(CapabilityMatrixError::StaleEntry);
        }
        if &actual_metadata != expected_metadata {
            return Err(CapabilityMatrixError::ContradictoryEntry);
        }
    }
    if facts.len() != expected.len() {
        return Err(CapabilityMatrixError::StaleEntry);
    }
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{default_caps_for, parse_statement, prepare_statement};
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::collections::BTreeSet;

    #[test]
    fn production_matrix_is_exact_shipped_r14_subset() {
        let matrix = production_capability_matrix().expect("valid production matrix");
        let ids = matrix
            .entries()
            .iter()
            .map(|entry| entry.id().as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            ids,
            [
                CAPABILITY_MATRIX_ID,
                UNWIND_PLAN_SHAPE_ID,
                UNWIND_LIMITS_ID,
                UNWIND_SUBSET_ID,
            ]
        );
        for absent in [
            INDEXED_UPDATE_THROUGHPUT_ID,
            RELATIONSHIP_CREATE_COMPARISON_ID,
            NEGATIVE_CONTRACT_ID,
            UNWIND_HELPERS_ID,
            CLAIM_SURFACE_ID,
            REPORT_PROVENANCE_ID,
        ] {
            assert!(
                !ids.contains(&absent),
                "downstream-only id was shipped: {absent}"
            );
        }
        for entry in matrix.entries() {
            assert_eq!(
                entry.metadata().entries().get("status").map(String::as_str),
                Some("supported")
            );
        }

        let limit = DEFAULT_APPLY_UNWIND_LIMIT.to_string();
        let expected = BTreeMap::from([
            (
                CAPABILITY_MATRIX_ID,
                BTreeMap::from([
                    ("exclusions".to_owned(), "merge,bolt,general_batching,cross_request_transactions".to_owned()),
                    ("oracle".to_owned(), "r22".to_owned()),
                    ("schema_version".to_owned(), "1".to_owned()),
                    ("status".to_owned(), "supported".to_owned()),
                ]),
            ),
            (
                UNWIND_PLAN_SHAPE_ID,
                BTreeMap::from([
                    ("capability_refs".to_owned(), "cap.a4.unwind.subset,cap.a4.unwind.limits,cap.a4.plan_shape.unwind_generator".to_owned()),
                    ("operator".to_owned(), "ApplyUnwind".to_owned()),
                    ("source_rendering".to_owned(), "allowlisted_shape_only".to_owned()),
                    ("status".to_owned(), "supported".to_owned()),
                ]),
            ),
            (
                UNWIND_LIMITS_ID,
                BTreeMap::from([
                    ("byte_policy".to_owned(), "shared_governor_reserve_before_clone".to_owned()),
                    ("max_rows".to_owned(), limit.clone()),
                    ("max_unwind_list_len".to_owned(), limit),
                    ("status".to_owned(), "supported".to_owned()),
                    ("work_policy".to_owned(), "cumulative_applyunwind_output_rows".to_owned()),
                ]),
            ),
            (
                UNWIND_SUBSET_ID,
                BTreeMap::from([
                    ("clause_positions".to_owned(), "leading,after_with".to_owned()),
                    ("consumer_positions".to_owned(), "match_inline,match_where,create_properties,set_values,return,with,delete_target,set_target,remove_target".to_owned()),
                    ("empty_input".to_owned(), "null_or_empty_list_zero_rows,other_value_singleton".to_owned()),
                    ("ordering".to_owned(), "grax_source_list_order".to_owned()),
                    ("public_errors".to_owned(), "UnsupportedStatement,InvalidQuery,UnknownParameter,TypeError,ResourceLimit,Cancelled,DeadlineExceeded".to_owned()),
                    ("scoping".to_owned(), "other_slot,no_shadowing".to_owned()),
                    ("source_shapes".to_owned(), "parameter,nested_unwind_map_field,list_literal,variable,expression".to_owned()),
                    ("status".to_owned(), "supported".to_owned()),
                ]),
            ),
        ]);
        let actual = matrix
            .entries()
            .iter()
            .map(|entry| (entry.id().as_str(), entry.metadata().entries().clone()))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn matrix_reuses_the_live_default_unwind_limit() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("limits").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let parsed = parse_statement("UNWIND $rows AS r RETURN r").unwrap();
        let view = db.snapshot_read().unwrap();
        let prepared = prepare_statement(&parsed, &view).unwrap();
        let caps = default_caps_for(&prepared.physical);
        assert_eq!(caps.max_rows, DEFAULT_APPLY_UNWIND_LIMIT);
        assert_eq!(caps.max_unwind_list_len, DEFAULT_APPLY_UNWIND_LIMIT);

        let limits = production_capability_matrix()
            .unwrap()
            .entries()
            .iter()
            .find(|entry| entry.id().as_str() == UNWIND_LIMITS_ID)
            .unwrap();
        let expected = DEFAULT_APPLY_UNWIND_LIMIT.to_string();
        assert_eq!(limits.metadata().entries().get("max_rows"), Some(&expected));
        assert_eq!(
            limits.metadata().entries().get("max_unwind_list_len"),
            Some(&expected)
        );
        drop(view);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn matrix_canonicalizes_candidate_order() {
        let mut reversed = production_facts().to_vec();
        reversed.reverse();
        assert_eq!(
            validate_facts(&reversed).unwrap(),
            production_capability_matrix().unwrap().clone()
        );
    }

    #[test]
    fn matrix_rejects_duplicate_unknown_stale_and_contradictory_entries() {
        let mut duplicate = production_facts().to_vec();
        duplicate.push(duplicate[0].clone());
        assert_eq!(
            validate_facts(&duplicate),
            Err(CapabilityMatrixError::DuplicateIdentifier)
        );

        let mut unknown = production_facts().to_vec();
        unknown[0].id = "cap.a4.unknown".to_owned();
        assert_eq!(
            validate_facts(&unknown),
            Err(CapabilityMatrixError::UnknownIdentifier)
        );

        let mut missing = production_facts().to_vec();
        missing.pop();
        assert_eq!(
            validate_facts(&missing),
            Err(CapabilityMatrixError::StaleEntry)
        );

        let mut stale = production_facts().to_vec();
        stale[0]
            .metadata
            .iter_mut()
            .find(|(key, _)| key == "schema_version")
            .unwrap()
            .1 = "0".to_owned();
        assert_eq!(
            validate_facts(&stale),
            Err(CapabilityMatrixError::StaleEntry)
        );

        let mut contradictory = production_facts().to_vec();
        contradictory[2]
            .metadata
            .iter_mut()
            .find(|(key, _)| key == "max_rows")
            .unwrap()
            .1 = "999999".to_owned();
        assert_eq!(
            validate_facts(&contradictory),
            Err(CapabilityMatrixError::ContradictoryEntry)
        );
    }

    /// The registry file holds `identity requirement-label` pairs only; this compares it with the
    /// expected pairs in both directions and fails on any drift.
    fn reconcile_registry(registry: &str, expected: &[(&str, &str)]) -> Result<(), String> {
        let mut rows = BTreeMap::new();
        for line in registry.lines().filter(|line| !line.trim().is_empty()) {
            let mut fields = line.split_whitespace();
            let (Some(id), Some(requirement), None) = (fields.next(), fields.next(), fields.next())
            else {
                return Err(format!("malformed registry row `{line}`"));
            };
            if rows.insert(id, requirement).is_some() {
                return Err(format!("duplicate registry row for {id}"));
            }
        }
        for (id, requirement) in expected {
            match rows.get(id) {
                None => return Err(format!("registry is missing {id}")),
                Some(found) if found != requirement => {
                    return Err(format!("registry drift for {id}: {found} != {requirement}"))
                }
                Some(_) => {}
            }
        }
        let known = expected.iter().map(|(id, _)| *id).collect::<BTreeSet<_>>();
        match rows.keys().find(|id| !known.contains(**id)) {
            Some(id) => Err(format!("registry has an unexpected row {id}")),
            None => Ok(()),
        }
    }

    const SHIPPED: [(&str, &str); 4] = [
        (UNWIND_SUBSET_ID, "R12"),
        (UNWIND_LIMITS_ID, "R13"),
        (CAPABILITY_MATRIX_ID, "R14"),
        (UNWIND_PLAN_SHAPE_ID, "R27"),
    ];
    const DOWNSTREAM_STATUS_FREE: [(&str, &str); 6] = [
        (INDEXED_UPDATE_THROUGHPUT_ID, "R15"),
        (RELATIONSHIP_CREATE_COMPARISON_ID, "R16"),
        (NEGATIVE_CONTRACT_ID, "R20"),
        (UNWIND_HELPERS_ID, "R21"),
        (CLAIM_SURFACE_ID, "R22"),
        (REPORT_PROVENANCE_ID, "R29"),
    ];

    #[test]
    fn matrix_identities_reconcile_with_the_stage2_status_free_registry() {
        let registry = include_str!("../capability-registry.txt");
        let expected = SHIPPED
            .into_iter()
            .chain(DOWNSTREAM_STATUS_FREE)
            .collect::<Vec<_>>();
        reconcile_registry(registry, &expected).unwrap();

        let matrix_ids = production_capability_matrix()
            .expect("valid production matrix")
            .entries()
            .iter()
            .map(|entry| entry.id().as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            matrix_ids,
            SHIPPED.into_iter().map(|(id, _)| id).collect(),
            "only the four shipped Stage-2 identities may carry status"
        );
    }

    #[test]
    fn registry_reconciliation_fails_on_each_seeded_drift() {
        let registry = include_str!("../capability-registry.txt");
        let expected = SHIPPED
            .into_iter()
            .chain(DOWNSTREAM_STATUS_FREE)
            .collect::<Vec<_>>();
        assert_eq!(reconcile_registry(registry, &expected), Ok(()));

        let without_row = registry
            .lines()
            .filter(|line| !line.starts_with(UNWIND_SUBSET_ID))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(reconcile_registry(&without_row, &expected)
            .unwrap_err()
            .contains("missing cap.a4.unwind.subset"));

        let extra_row = format!("{registry}cap.a4.unknown R99\n");
        assert!(reconcile_registry(&extra_row, &expected)
            .unwrap_err()
            .contains("unexpected row cap.a4.unknown"));

        let changed_label =
            registry.replace("cap.a4.unwind.limits R13", "cap.a4.unwind.limits R99");
        assert!(reconcile_registry(&changed_label, &expected)
            .unwrap_err()
            .contains("drift for cap.a4.unwind.limits"));

        let duplicate = format!("{registry}cap.a4.unwind.limits R13\n");
        assert!(reconcile_registry(&duplicate, &expected)
            .unwrap_err()
            .contains("duplicate registry row"));

        let malformed = format!("{registry}cap.a4.only_an_identity\n");
        assert!(reconcile_registry(&malformed, &expected)
            .unwrap_err()
            .contains("malformed"));

        let mut missing_on_the_code_side = expected.clone();
        missing_on_the_code_side.pop();
        assert!(reconcile_registry(registry, &missing_on_the_code_side)
            .unwrap_err()
            .contains("unexpected row"));
    }

    #[test]
    fn matrix_validates_raw_format_before_semantic_reconciliation() {
        let mut exact_id = production_facts().to_vec();
        exact_id[0].id = "a".repeat(grax_core::MAX_CAPABILITY_ID_BYTES);
        assert_eq!(
            validate_facts(&exact_id),
            Err(CapabilityMatrixError::UnknownIdentifier)
        );
        exact_id[0].id.push('a');
        assert_eq!(
            validate_facts(&exact_id),
            Err(CapabilityMatrixError::InvalidFormat)
        );

        let mut duplicate_metadata = production_facts().to_vec();
        duplicate_metadata[0]
            .metadata
            .push(("status".to_owned(), "supported".to_owned()));
        assert_eq!(
            validate_facts(&duplicate_metadata),
            Err(CapabilityMatrixError::InvalidFormat)
        );

        let mut key_boundary = production_facts().to_vec();
        key_boundary[0].metadata[0].0 = "k".repeat(grax_core::MAX_CAPABILITY_METADATA_KEY_BYTES);
        assert_eq!(
            validate_facts(&key_boundary),
            Err(CapabilityMatrixError::ContradictoryEntry)
        );
        key_boundary[0].metadata[0].0.push('k');
        assert_eq!(
            validate_facts(&key_boundary),
            Err(CapabilityMatrixError::InvalidFormat)
        );

        let mut value_boundary = production_facts().to_vec();
        value_boundary[0].metadata[0].1 =
            "v".repeat(grax_core::MAX_CAPABILITY_METADATA_VALUE_BYTES);
        assert_eq!(
            validate_facts(&value_boundary),
            Err(CapabilityMatrixError::ContradictoryEntry)
        );
        value_boundary[0].metadata[0].1.push('v');
        assert_eq!(
            validate_facts(&value_boundary),
            Err(CapabilityMatrixError::InvalidFormat)
        );

        assert_eq!(
            production_facts()[3].metadata.len(),
            grax_core::MAX_CAPABILITY_METADATA_ENTRIES
        );
        let mut too_many_metadata = production_facts().to_vec();
        too_many_metadata[3]
            .metadata
            .push(("extra".to_owned(), String::new()));
        assert_eq!(
            validate_facts(&too_many_metadata),
            Err(CapabilityMatrixError::InvalidFormat)
        );

        let exact_entries = (0..grax_core::MAX_CAPABILITY_ENTRIES)
            .map(|index| CapabilityFact {
                id: format!("cap.unknown.{index:03}"),
                metadata: Vec::new(),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            validate_facts(&exact_entries),
            Err(CapabilityMatrixError::UnknownIdentifier)
        );
        let mut too_many_entries = exact_entries;
        too_many_entries.push(CapabilityFact {
            id: "cap.unknown.extra".to_owned(),
            metadata: Vec::new(),
        });
        assert_eq!(
            validate_facts(&too_many_entries),
            Err(CapabilityMatrixError::InvalidFormat)
        );
    }

    #[test]
    fn matrix_failures_and_metadata_are_content_safe() {
        const SENTINEL: &str = "password=correct-horse-battery-staple";
        let mut facts = production_facts().to_vec();
        facts[0].id = "bad/id".to_owned();
        facts[0]
            .metadata
            .push(("secret".to_owned(), SENTINEL.to_owned()));
        let error = validate_facts(&facts).unwrap_err();
        let rendered = format!("{error:?} {error}");
        assert!(!rendered.contains(SENTINEL));

        let encoded = format!("{:?}", production_capability_matrix().unwrap());
        for forbidden in ["password", "credential", "raw_statement", "internal_error"] {
            assert!(!encoded.contains(forbidden));
        }
    }
}
