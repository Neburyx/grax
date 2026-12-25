//! The server-owned immutable capability snapshot (Stage S3a, sub-slice S3a-d).
//!
//! Capability identifiers stay open data: later producers add facts without changing this carrier.
//! Construction consumes candidate content and retains either one validated advertisement or a
//! content-free failure code, so rejected support data can never leak through health diagnostics.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use grax_core::ErrorCode;
use grax_query::production_capability_matrix;
use grax_wire::{
    proto, to_json, WireCapabilityAdvertisement, WireCapabilityEntry, WireCapabilityId,
    WireCapabilityMetadata, MAX_CAPABILITY_ENTRIES,
};

/// The live server health contract accepts no more entries than the wire carrier itself.
pub(crate) const MAX_HEALTH_CAPABILITY_ENTRIES: usize = MAX_CAPABILITY_ENTRIES;
/// The hard aggregate bound applied independently to JSON and protobuf advertisements.
pub(crate) const MAX_HEALTH_CAPABILITY_ENCODED_BYTES: usize = 32 * 1024;
/// The complete health response has a fixed-shape envelope around the bounded advertisement.
pub(crate) const MAX_HEALTH_RESPONSE_ENCODED_BYTES: usize =
    MAX_HEALTH_CAPABILITY_ENCODED_BYTES + 2048;

const BUFFERED_TERMINAL_METADATA: &[(&str, &str)] = &[("grammar", "terminal-envelope")];
const DEADLINE_POLICY_METADATA: &[(&str, &str)] = &[("policy", "server-default-and-maximum")];
const OWNER_CANCEL_METADATA: &[(&str, &str)] = &[("semantics", "owner-effect-idempotent")];
const QUERY_HANDLE_METADATA: &[(&str, &str)] = &[
    ("entropy", "128-bit-csprng"),
    ("producer", "client"),
    ("server_validation", "canonical-form-only"),
];
const STREAMING_TERMINAL_METADATA: &[(&str, &str)] = &[("grammar", "header-rows-terminal")];
const WIRE_FORMAT_METADATA: &[(&str, &str)] = &[("version", "3")];

const PRODUCTION_CAPABILITY_FACTS: &[CapabilityFact<'static>] = &[
    CapabilityFact {
        id: "cap.v2.buffered_terminal",
        metadata: BUFFERED_TERMINAL_METADATA,
    },
    CapabilityFact {
        id: "cap.v2.deadline_policy",
        metadata: DEADLINE_POLICY_METADATA,
    },
    CapabilityFact {
        id: "cap.v2.owner_cancel",
        metadata: OWNER_CANCEL_METADATA,
    },
    CapabilityFact {
        id: "cap.v2.query_handle",
        metadata: QUERY_HANDLE_METADATA,
    },
    CapabilityFact {
        id: "cap.v2.streaming_terminal",
        metadata: STREAMING_TERMINAL_METADATA,
    },
    CapabilityFact {
        id: "cap.v2.wire_format",
        metadata: WIRE_FORMAT_METADATA,
    },
];

/// One borrowed capability contribution. Identifiers are data, never a closed Rust enum.
#[derive(Clone, Copy)]
pub(crate) struct CapabilityFact<'a> {
    pub(crate) id: &'a str,
    pub(crate) metadata: &'a [(&'a str, &'a str)],
}

/// A fixed failure classification that retains no submitted capability content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CapabilitySnapshotFailureCode {
    InvalidIdentifier,
    InvalidMetadata,
    DuplicateIdentifier,
    ConflictingIdentifier,
    EntryCountExceeded,
    EncodedBytesExceeded,
}

impl fmt::Display for CapabilitySnapshotFailureCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidIdentifier => "invalid capability identifier",
            Self::InvalidMetadata => "invalid capability metadata",
            Self::DuplicateIdentifier => "duplicate capability identifier",
            Self::ConflictingIdentifier => "conflicting capability identifier",
            Self::EntryCountExceeded => "capability entry count exceeded",
            Self::EncodedBytesExceeded => "capability encoded bytes exceeded",
        };
        formatter.write_str(message)
    }
}

impl CapabilitySnapshotFailureCode {
    /// Map content-free construction failures onto the existing stable error taxonomy.
    pub(crate) fn error_code(self) -> ErrorCode {
        match self {
            Self::EncodedBytesExceeded => ErrorCode::ResponseBufferOverflow,
            Self::InvalidIdentifier
            | Self::InvalidMetadata
            | Self::DuplicateIdentifier
            | Self::ConflictingIdentifier
            | Self::EntryCountExceeded => ErrorCode::InternalError,
        }
    }
}

/// One validated, deterministically ordered capability advertisement.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CapabilitySnapshot {
    advertisement: WireCapabilityAdvertisement,
}

impl CapabilitySnapshot {
    /// Consume candidate facts and retain only a valid bounded advertisement or a fixed error code.
    pub(crate) fn from_facts(facts: &[CapabilityFact<'_>]) -> CapabilitySnapshotState {
        match Self::try_from_facts(facts) {
            Ok(snapshot) => CapabilitySnapshotState::Ready(snapshot),
            Err(code) => CapabilitySnapshotState::Failed(code),
        }
    }

    fn try_from_facts(facts: &[CapabilityFact<'_>]) -> Result<Self, CapabilitySnapshotFailureCode> {
        let mut entries = Vec::with_capacity(facts.len());
        for fact in facts {
            let id = WireCapabilityId::parse(fact.id)
                .map_err(|_| CapabilitySnapshotFailureCode::InvalidIdentifier)?;
            let mut reserved = BTreeMap::new();
            for (key, value) in fact.metadata {
                if reserved
                    .insert((*key).to_owned(), (*value).to_owned())
                    .is_some()
                {
                    return Err(CapabilitySnapshotFailureCode::InvalidMetadata);
                }
            }
            let metadata = WireCapabilityMetadata::new(reserved)
                .map_err(|_| CapabilitySnapshotFailureCode::InvalidMetadata)?;
            entries.push(WireCapabilityEntry { id, metadata });
        }

        Self::try_from_entries(entries)
    }

    /// Project the query-owned R14 matrix into this existing carrier without reproducing any of its
    /// facts in the server. The combined snapshot still traverses one validation/bounds path.
    fn from_production_facts() -> CapabilitySnapshotState {
        let matrix = match production_capability_matrix() {
            Ok(matrix) => matrix,
            Err(_) => {
                return CapabilitySnapshotState::Failed(
                    CapabilitySnapshotFailureCode::InvalidMetadata,
                );
            }
        };
        let baseline = match Self::from_facts(PRODUCTION_CAPABILITY_FACTS) {
            CapabilitySnapshotState::Ready(snapshot) => snapshot,
            CapabilitySnapshotState::Failed(code) => return CapabilitySnapshotState::Failed(code),
        };
        let mut entries = baseline.advertisement().entries().to_vec();
        entries.reserve(matrix.entries().len());
        for entry in matrix.entries() {
            let id = match WireCapabilityId::parse(entry.id().as_str()) {
                Ok(id) => id,
                Err(_) => {
                    return CapabilitySnapshotState::Failed(
                        CapabilitySnapshotFailureCode::InvalidIdentifier,
                    );
                }
            };
            let metadata = match WireCapabilityMetadata::new(entry.metadata().entries().clone()) {
                Ok(metadata) => metadata,
                Err(_) => {
                    return CapabilitySnapshotState::Failed(
                        CapabilitySnapshotFailureCode::InvalidMetadata,
                    );
                }
            };
            entries.push(WireCapabilityEntry { id, metadata });
        }
        match Self::try_from_entries(entries) {
            Ok(snapshot) => CapabilitySnapshotState::Ready(snapshot),
            Err(code) => CapabilitySnapshotState::Failed(code),
        }
    }

    fn try_from_entries(
        mut entries: Vec<WireCapabilityEntry>,
    ) -> Result<Self, CapabilitySnapshotFailureCode> {
        if entries.len() > MAX_HEALTH_CAPABILITY_ENTRIES {
            return Err(CapabilitySnapshotFailureCode::EntryCountExceeded);
        }

        entries.sort_by(|left, right| left.id.cmp(&right.id));
        let mut group_start = 0;
        while group_start < entries.len() {
            let mut group_end = group_start + 1;
            while group_end < entries.len() && entries[group_end].id == entries[group_start].id {
                group_end += 1;
            }
            if group_end - group_start > 1 {
                let first_metadata = &entries[group_start].metadata;
                let has_conflict = entries[group_start + 1..group_end]
                    .iter()
                    .any(|entry| &entry.metadata != first_metadata);
                return Err(if has_conflict {
                    CapabilitySnapshotFailureCode::ConflictingIdentifier
                } else {
                    CapabilitySnapshotFailureCode::DuplicateIdentifier
                });
            }
            group_start = group_end;
        }

        let advertisement = WireCapabilityAdvertisement::new(entries)
            .map_err(|_| CapabilitySnapshotFailureCode::EntryCountExceeded)?;
        let (json_len, protobuf_len) = encoded_lengths(&advertisement)?;
        if json_len > MAX_HEALTH_CAPABILITY_ENCODED_BYTES
            || protobuf_len > MAX_HEALTH_CAPABILITY_ENCODED_BYTES
        {
            return Err(CapabilitySnapshotFailureCode::EncodedBytesExceeded);
        }

        Ok(Self { advertisement })
    }

    /// The validated wire projection. Pass 2 feeds this exact value to both health transports.
    #[allow(dead_code)]
    pub(crate) fn advertisement(&self) -> &WireCapabilityAdvertisement {
        &self.advertisement
    }
}

fn encoded_lengths(
    advertisement: &WireCapabilityAdvertisement,
) -> Result<(usize, usize), CapabilitySnapshotFailureCode> {
    let json_len = to_json(advertisement)
        .map_err(|_| CapabilitySnapshotFailureCode::InvalidMetadata)?
        .len();
    let protobuf = proto::wire_capability_advertisement_to_proto(advertisement);
    Ok((json_len, proto::message_encoded_len(&protobuf)))
}

/// The one immutable serving-lifetime capability state.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum CapabilitySnapshotState {
    Ready(CapabilitySnapshot),
    Failed(CapabilitySnapshotFailureCode),
}

impl CapabilitySnapshotState {
    /// Return the validated advertisement or only its sanitized stable failure classification.
    pub(crate) fn advertisement(&self) -> Result<&WireCapabilityAdvertisement, ErrorCode> {
        match self {
            Self::Ready(snapshot) => Ok(snapshot.advertisement()),
            Self::Failed(code) => Err(code.error_code()),
        }
    }
}

/// Construct the immutable truthful S3a baseline once per service.
pub(crate) fn production_capability_snapshot_state() -> Arc<CapabilitySnapshotState> {
    Arc::new(CapabilitySnapshot::from_production_facts())
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_longest_answer_beside_the_advertisement_fits_its_allowance() {
        use grax_wire::{
            proto, to_json, WireConditionObserved, WireHealthResponse, WireMemoryPressure,
            WireReadiness, WireReadinessHold, WireReadinessReason as Reason, WireServiceState,
            WireStorageHealth, WireStorageHealthState as State, WIRE_VERSION,
        };
        let state = State::WriteUnavailable;
        let health = WireHealthResponse {
            format_version: WIRE_VERSION,
            state: WireServiceState::Draining,
            active_reads: u64::MAX,
            active_writes: u64::MAX,
            read_queue_depth: u64::MAX,
            reserved_bytes: u64::MAX,
            scheduler_id: u64::MAX,
            config_fingerprint: u64::MAX,
            capabilities: Default::default(),
            storage_engine: "e".repeat(64),
            schema_version: u32::MAX,
            build_version: "v".repeat(64),
            storage_health: WireStorageHealth {
                state,
                observed_state: Some(state),
                observed_age_ms: Some(u64::MAX),
                background_errors: Some(u64::MAX),
            },
            memory_pressure: WireMemoryPressure::Pressured,
            readiness: WireReadiness::NotReady,
            reasons: vec![
                Reason::LifecycleFailed,
                Reason::Stopped,
                Reason::Stopping,
                Reason::Draining,
                Reason::StorageFailed,
                Reason::WriteUnavailable,
                Reason::WriteCheckFailing,
                Reason::ReadCheckFailing,
                Reason::StorageUnknown,
                Reason::Maintenance,
                Reason::WriterStopped,
                Reason::SchedulerStopped,
                Reason::Stalled,
                Reason::MemoryPressure,
                Reason::SchedulerFailing,
            ],
            generation: u64::MAX,
            holds: [Reason::Stalled, Reason::MemoryPressure]
                .map(|reason| WireReadinessHold {
                    reason,
                    condition_observed: WireConditionObserved::Unknown,
                    remaining_ms: u64::MAX,
                })
                .to_vec(),
        };
        let allowance =
            super::MAX_HEALTH_RESPONSE_ENCODED_BYTES - super::MAX_HEALTH_CAPABILITY_ENCODED_BYTES;
        let json = to_json(&health).unwrap().len();
        let message = proto::message_encoded_len(&proto::wire_health_to_proto(&health));
        assert!(
            json <= allowance && message <= allowance,
            "{json} {message}"
        );
    }

    use super::*;
    use grax_wire::{
        from_json, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
        MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES,
    };

    fn ready(state: CapabilitySnapshotState) -> CapabilitySnapshot {
        match state {
            CapabilitySnapshotState::Ready(snapshot) => snapshot,
            CapabilitySnapshotState::Failed(code) => panic!("unexpected failure: {code}"),
        }
    }

    #[test]
    fn capability_snapshot_accepts_additive_future_r14_data() {
        let facts = [CapabilityFact {
            id: "cap.future.additive",
            metadata: &[("contract", "open-data")],
        }];
        let snapshot = ready(CapabilitySnapshot::from_facts(&facts));
        let json = to_json(snapshot.advertisement()).expect("encode JSON");
        let decoded: WireCapabilityAdvertisement = from_json(&json).expect("decode JSON");
        assert_eq!(&decoded, snapshot.advertisement());

        let protobuf = proto::wire_capability_advertisement_to_proto(snapshot.advertisement());
        let decoded =
            proto::proto_to_capability_advertisement(&protobuf).expect("decode protobuf mirror");
        assert_eq!(&decoded, snapshot.advertisement());
        assert!(ready(CapabilitySnapshot::from_facts(&[]))
            .advertisement()
            .entries()
            .is_empty());
    }

    #[test]
    fn capability_snapshot_canonicalizes_contribution_order() {
        let alpha = CapabilityFact {
            id: "cap.alpha",
            metadata: &[],
        };
        let beta = CapabilityFact {
            id: "cap.beta",
            metadata: &[],
        };
        let forward = ready(CapabilitySnapshot::from_facts(&[alpha, beta]));
        let reverse = ready(CapabilitySnapshot::from_facts(&[beta, alpha]));
        assert_eq!(forward, reverse);
        assert_eq!(
            forward.advertisement().entries()[0].id.as_str(),
            "cap.alpha"
        );
    }

    #[test]
    fn capability_snapshot_rejects_invalid_duplicate_and_conflicting_facts_without_content() {
        const SENTINEL: &str = "SENSITIVE::statement password=correct-horse-battery-staple";
        let cases = [
            (
                CapabilitySnapshot::from_facts(&[CapabilityFact {
                    id: "bad/id",
                    metadata: &[("sentinel", SENTINEL)],
                }]),
                CapabilitySnapshotFailureCode::InvalidIdentifier,
            ),
            (
                CapabilitySnapshot::from_facts(&[CapabilityFact {
                    id: "cap.metadata",
                    metadata: &[("same", SENTINEL), ("same", "different")],
                }]),
                CapabilitySnapshotFailureCode::InvalidMetadata,
            ),
            (
                CapabilitySnapshot::from_facts(&[
                    CapabilityFact {
                        id: "cap.duplicate",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                    CapabilityFact {
                        id: "cap.duplicate",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                ]),
                CapabilitySnapshotFailureCode::DuplicateIdentifier,
            ),
            (
                CapabilitySnapshot::from_facts(&[
                    CapabilityFact {
                        id: "cap.conflict",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                    CapabilityFact {
                        id: "cap.conflict",
                        metadata: &[("sentinel", "different")],
                    },
                ]),
                CapabilitySnapshotFailureCode::ConflictingIdentifier,
            ),
            (
                CapabilitySnapshot::from_facts(&[
                    CapabilityFact {
                        id: "cap.mixed_group",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                    CapabilityFact {
                        id: "cap.mixed_group",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                    CapabilityFact {
                        id: "cap.mixed_group",
                        metadata: &[("sentinel", "different")],
                    },
                ]),
                CapabilitySnapshotFailureCode::ConflictingIdentifier,
            ),
            (
                CapabilitySnapshot::from_facts(&[
                    CapabilityFact {
                        id: "cap.mixed_group",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                    CapabilityFact {
                        id: "cap.mixed_group",
                        metadata: &[("sentinel", "different")],
                    },
                    CapabilityFact {
                        id: "cap.mixed_group",
                        metadata: &[("sentinel", SENTINEL)],
                    },
                ]),
                CapabilitySnapshotFailureCode::ConflictingIdentifier,
            ),
        ];

        for (state, expected) in cases {
            assert_eq!(state, CapabilitySnapshotState::Failed(expected));
            let rendered = format!("{state:?} {expected}");
            assert!(!rendered.contains(SENTINEL), "failure retained sentinel");
            assert!(
                !rendered.contains("correct-horse"),
                "failure retained candidate"
            );
        }
    }

    fn owned_facts(
        count: usize,
        metadata_entries: usize,
        value_len: usize,
    ) -> Vec<(String, Vec<(String, String)>)> {
        (0..count)
            .map(|index| {
                let id = format!("cap.boundary.{index:03}");
                let metadata = (0..metadata_entries)
                    .map(|entry| (format!("key{entry:02}"), "v".repeat(value_len)))
                    .collect();
                (id, metadata)
            })
            .collect()
    }

    fn snapshot_from_owned(owned: &[(String, Vec<(String, String)>)]) -> CapabilitySnapshotState {
        let metadata = owned
            .iter()
            .map(|(_, entries)| {
                entries
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let facts = owned
            .iter()
            .zip(&metadata)
            .map(|((id, _), entries)| CapabilityFact {
                id,
                metadata: entries,
            })
            .collect::<Vec<_>>();
        CapabilitySnapshot::from_facts(&facts)
    }

    #[test]
    fn capability_snapshot_enforces_entry_metadata_and_encoded_bounds() {
        let exact_entries = owned_facts(MAX_HEALTH_CAPABILITY_ENTRIES, 0, 0);
        assert!(matches!(
            snapshot_from_owned(&exact_entries),
            CapabilitySnapshotState::Ready(_)
        ));
        let too_many = owned_facts(MAX_HEALTH_CAPABILITY_ENTRIES + 1, 0, 0);
        assert_eq!(
            snapshot_from_owned(&too_many),
            CapabilitySnapshotState::Failed(CapabilitySnapshotFailureCode::EntryCountExceeded)
        );

        let max_id = "i".repeat(MAX_CAPABILITY_ID_BYTES);
        let max_key = "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES);
        let max_value = "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES);
        let exact_metadata = [(max_key.as_str(), max_value.as_str())];
        assert!(matches!(
            CapabilitySnapshot::from_facts(&[CapabilityFact {
                id: &max_id,
                metadata: &exact_metadata,
            }]),
            CapabilitySnapshotState::Ready(_)
        ));

        let too_many_metadata_owned = (0..=MAX_CAPABILITY_METADATA_ENTRIES)
            .map(|index| (format!("key{index}"), String::new()))
            .collect::<Vec<_>>();
        let too_many_metadata = too_many_metadata_owned
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            CapabilitySnapshot::from_facts(&[CapabilityFact {
                id: "cap.metadata_over",
                metadata: &too_many_metadata,
            }]),
            CapabilitySnapshotState::Failed(CapabilitySnapshotFailureCode::InvalidMetadata)
        );

        let mut encoded_boundary = owned_facts(16, MAX_CAPABILITY_METADATA_ENTRIES, 0);
        let base = ready(snapshot_from_owned(&encoded_boundary));
        let (base_json_len, base_protobuf_len) =
            encoded_lengths(base.advertisement()).expect("measure base advertisement");
        assert!(base_protobuf_len < MAX_HEALTH_CAPABILITY_ENCODED_BYTES);
        let slots = encoded_boundary.len() * MAX_CAPABILITY_METADATA_ENTRIES;
        let bulk = (MAX_HEALTH_CAPABILITY_ENCODED_BYTES - base_json_len) / slots;
        assert!(bulk < MAX_CAPABILITY_METADATA_VALUE_BYTES);
        for (_, metadata) in &mut encoded_boundary {
            for (_, value) in metadata {
                *value = "v".repeat(bulk);
            }
        }
        let bulk_snapshot = ready(snapshot_from_owned(&encoded_boundary));
        let (bulk_json_len, _) =
            encoded_lengths(bulk_snapshot.advertisement()).expect("measure bulk advertisement");
        let remainder = MAX_HEALTH_CAPABILITY_ENCODED_BYTES - bulk_json_len;
        assert!(remainder < slots);
        for offset in 0..remainder {
            let fact = offset / MAX_CAPABILITY_METADATA_ENTRIES;
            let entry = offset % MAX_CAPABILITY_METADATA_ENTRIES;
            encoded_boundary[fact].1[entry].1.push('v');
        }
        let exact_encoded = ready(snapshot_from_owned(&encoded_boundary));
        let (exact_json_len, exact_protobuf_len) =
            encoded_lengths(exact_encoded.advertisement()).expect("measure exact advertisement");
        assert_eq!(exact_json_len, MAX_HEALTH_CAPABILITY_ENCODED_BYTES);
        assert!(exact_protobuf_len <= MAX_HEALTH_CAPABILITY_ENCODED_BYTES);

        encoded_boundary[0].1[0].1.push('v');
        assert_eq!(
            snapshot_from_owned(&encoded_boundary),
            CapabilitySnapshotState::Failed(CapabilitySnapshotFailureCode::EncodedBytesExceeded)
        );
    }

    #[test]
    fn phase6b_slice4c_production_snapshot_combines_s3a_facts_with_the_query_owned_matrix() {
        match production_capability_snapshot_state().as_ref() {
            CapabilitySnapshotState::Ready(snapshot) => {
                let entries = snapshot.advertisement().entries();
                let ids = entries
                    .iter()
                    .map(|entry| entry.id.as_str())
                    .collect::<Vec<_>>();
                let matrix = production_capability_matrix().expect("valid query matrix");
                let mut expected_ids = matrix
                    .entries()
                    .iter()
                    .map(|entry| entry.id().as_str())
                    .chain(PRODUCTION_CAPABILITY_FACTS.iter().map(|fact| fact.id))
                    .collect::<Vec<_>>();
                expected_ids.sort_unstable();
                assert_eq!(ids, expected_ids);

                for expected in matrix.entries() {
                    let advertised = entries
                        .iter()
                        .find(|entry| entry.id.as_str() == expected.id().as_str())
                        .expect("every query-owned row is advertised");
                    assert_eq!(
                        advertised.metadata.reserved(),
                        expected.metadata().entries(),
                        "server must project query metadata verbatim"
                    );
                }

                let by_id = |id: &str| {
                    entries
                        .iter()
                        .find(|entry| entry.id.as_str() == id)
                        .expect("baseline entry remains present")
                };
                assert_eq!(
                    by_id("cap.v2.wire_format")
                        .metadata
                        .reserved()
                        .get("version")
                        .map(String::as_str),
                    Some("3")
                );
                assert_eq!(
                    by_id("cap.v2.query_handle")
                        .metadata
                        .reserved()
                        .get("producer")
                        .map(String::as_str),
                    Some("client")
                );
                assert_eq!(
                    by_id("cap.v2.query_handle")
                        .metadata
                        .reserved()
                        .get("entropy")
                        .map(String::as_str),
                    Some("128-bit-csprng")
                );
                assert_eq!(
                    by_id("cap.v2.query_handle")
                        .metadata
                        .reserved()
                        .get("server_validation")
                        .map(String::as_str),
                    Some("canonical-form-only")
                );
                for forbidden in [
                    grax_query::INDEXED_UPDATE_THROUGHPUT_ID,
                    grax_query::RELATIONSHIP_CREATE_COMPARISON_ID,
                    grax_query::NEGATIVE_CONTRACT_ID,
                    grax_query::UNWIND_HELPERS_ID,
                    grax_query::CLAIM_SURFACE_ID,
                    grax_query::REPORT_PROVENANCE_ID,
                ] {
                    assert!(
                        !ids.contains(&forbidden),
                        "downstream status-free identity was advertised: {forbidden}"
                    );
                }

                let normalize = |value: &str| {
                    value
                        .chars()
                        .filter(|character| character.is_ascii_alphanumeric())
                        .flat_map(char::to_lowercase)
                        .collect::<String>()
                };
                let forbidden = [
                    "merge",
                    "bolt",
                    "generalbatching",
                    "crossrequesttransactions",
                ];
                let mut saw_authoritative_exclusions = false;
                for entry in entries {
                    let id = normalize(entry.id.as_str());
                    for concept in forbidden {
                        assert!(
                            !id.contains(concept),
                            "advertised id implies excluded feature {concept}"
                        );
                    }
                    for (key, value) in entry.metadata.reserved() {
                        if key == "exclusions" {
                            let exclusions = normalize(value);
                            for concept in forbidden {
                                assert!(
                                    exclusions.contains(concept),
                                    "authoritative exclusion row omits {concept}"
                                );
                            }
                            saw_authoritative_exclusions = true;
                            continue;
                        }
                        let value = normalize(value);
                        for concept in forbidden {
                            assert!(
                                !value.contains(concept),
                                "advertisement implies excluded feature {concept}"
                            );
                        }
                    }
                }
                assert!(
                    saw_authoritative_exclusions,
                    "the query-owned matrix must advertise explicit denial metadata"
                );
            }
            CapabilitySnapshotState::Failed(code) => panic!("production snapshot failed: {code}"),
        }
    }

    #[test]
    fn phase6b_slice4c_no_consumer_authors_an_independent_r14_capability_list() {
        fn normalize(value: &str) -> String {
            value
                .chars()
                .filter(|character| character.is_ascii_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect()
        }

        fn authors_status(source: &str, needles: &[&str]) -> bool {
            let referenced = needles
                .iter()
                .filter(|needle| source.contains(**needle))
                .count();
            if referenced == 0 {
                return false;
            }
            let normalized = normalize(source);
            let list_marker = ["supportedcapabilities", "shippedcapabilities"]
                .iter()
                .any(|marker| normalized.contains(marker));
            if referenced >= 2 && list_marker {
                return true;
            }

            let lines = source.lines().collect::<Vec<_>>();
            lines.iter().enumerate().any(|(index, line)| {
                if !needles.iter().any(|needle| line.contains(needle)) {
                    return false;
                }
                let start = index.saturating_sub(2);
                let end = (index + 3).min(lines.len());
                let neighborhood = normalize(&lines[start..end].join("\n"));
                [
                    "statussupported",
                    "availabilityshipped",
                    "supportedtrue",
                    "shippedtrue",
                ]
                .iter()
                .any(|marker| neighborhood.contains(marker))
            })
        }

        fn visit(path: &std::path::Path, needles: &[&str], forbid_any_reference: bool) {
            if path.is_dir() {
                for entry in std::fs::read_dir(path).expect("read scanned directory") {
                    visit(
                        &entry.expect("read directory entry").path(),
                        needles,
                        forbid_any_reference,
                    );
                }
                return;
            }
            let Some(extension) = path.extension().and_then(std::ffi::OsStr::to_str) else {
                return;
            };
            if !matches!(extension, "rs" | "ts" | "tsx" | "js" | "jsx") {
                return;
            }
            let source = std::fs::read_to_string(path).expect("read production source");
            let references_matrix = needles.iter().any(|needle| source.contains(needle));
            assert!(
                (!forbid_any_reference || !references_matrix) && !authors_status(&source, needles),
                "consumer source {} independently authors R14 support facts",
                path.display()
            );
        }

        let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(std::path::Path::parent)
            .expect("workspace root");
        let matrix = production_capability_matrix().expect("valid query matrix");
        let needles = matrix
            .entries()
            .iter()
            .map(|entry| entry.id().as_str())
            .collect::<Vec<_>>();
        assert!(!authors_status(
            &format!("guidance cites {}", needles[0]),
            &needles
        ));
        assert!(authors_status(
            &format!(
                "const SUPPORTED_CAPABILITIES = [\"{}\", \"{}\"];",
                needles[0], needles[1]
            ),
            &needles
        ));
        assert!(authors_status(
            &format!("id: \"{}\", availability: 'shipped'", needles[0]),
            &needles
        ));
        visit(&repo.join("crates/grax-server/src"), &needles, true);
        for relative in ["crates/grax-cli/src", "bench/graxbench/src", "frontend"] {
            visit(&repo.join(relative), &needles, false);
        }
    }
}
