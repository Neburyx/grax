//! The admin and control conversions of `grax_wire::proto`: capabilities, health, schema and
//! cancel. The tests cover the version rule and the required sub-messages, and a source scan
//! checks that the `ServiceState` helpers have no wildcard match arm, so a new state cannot
//! be mapped by default.

use std::collections::BTreeMap;
use std::path::PathBuf;

use grax_wire::proto::{self, ServiceState};
use grax_wire::{
    WireCancelRequest, WireCancelResponse, WireCapabilityAdvertisement, WireCapabilityEntry,
    WireCapabilityId, WireCapabilityMetadata, WireControlMetadata, WireError, WireHealthResponse,
    WireMemoryPressure, WireQueryHandle, WireReadiness, WireReadinessReason, WireSchemaResponse,
    WireServiceState, WireStorageHealth, WireStorageHealthState, WireVersion,
    MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES, WIRE_VERSION,
};
use prost::Message;

/// The live V2 baseline (spec :267-274).
const BASELINE: [(&str, &[(&str, &str)]); 6] = [
    (
        "cap.v2.buffered_terminal",
        &[("grammar", "terminal-envelope")],
    ),
    (
        "cap.v2.deadline_policy",
        &[("policy", "server-default-and-maximum")],
    ),
    (
        "cap.v2.owner_cancel",
        &[("semantics", "owner-effect-idempotent")],
    ),
    (
        "cap.v2.query_handle",
        &[
            ("entropy", "128-bit-csprng"),
            ("producer", "client"),
            ("server_validation", "canonical-form-only"),
        ],
    ),
    (
        "cap.v2.streaming_terminal",
        &[("grammar", "header-rows-terminal")],
    ),
    ("cap.v2.wire_format", &[("version", "3")]),
];

const HANDLE: &str = "AAECAwQFBgcICQoLDA0ODw";

const STATES: [(WireServiceState, ServiceState); 5] = [
    (WireServiceState::Running, ServiceState::Running),
    (WireServiceState::Draining, ServiceState::Draining),
    (WireServiceState::Stopping, ServiceState::Stopping),
    (WireServiceState::Stopped, ServiceState::Stopped),
    (WireServiceState::Failed, ServiceState::Failed),
];

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn baseline() -> WireCapabilityAdvertisement {
    WireCapabilityAdvertisement::new(
        BASELINE
            .iter()
            .map(|(id, pairs)| WireCapabilityEntry {
                id: WireCapabilityId::parse(id).expect("valid id"),
                metadata: WireCapabilityMetadata::new(map(pairs)).expect("bounded metadata"),
            })
            .collect(),
    )
    .expect("baseline advertisement")
}

/// A protobuf entry with the given id and metadata pairs, in the given order.
fn proto_entry(id: &str, pairs: &[(&str, &str)]) -> proto::CapabilityEntry {
    proto::CapabilityEntry {
        id: Some(proto::CapabilityId {
            value: id.to_owned(),
        }),
        metadata: Some(proto::CapabilityMetadata {
            reserved: pairs
                .iter()
                .map(|(key, value)| proto::CapabilityMetadataEntry {
                    key: (*key).to_owned(),
                    value: (*value).to_owned(),
                })
                .collect(),
        }),
    }
}

fn advertisement(entries: Vec<proto::CapabilityEntry>) -> proto::CapabilityAdvertisement {
    proto::CapabilityAdvertisement {
        format_version: WIRE_VERSION.0,
        entries,
    }
}

fn decode_advertisement(
    entries: Vec<proto::CapabilityEntry>,
) -> Result<WireCapabilityAdvertisement, WireError> {
    proto::proto_to_capability_advertisement(&advertisement(entries))
}

fn health(state: WireServiceState) -> WireHealthResponse {
    WireHealthResponse {
        format_version: WireVersion::CURRENT,
        state,
        active_reads: 1,
        active_writes: 2,
        read_queue_depth: 3,
        reserved_bytes: 4096,
        scheduler_id: 7,
        config_fingerprint: u64::MAX,
        capabilities: baseline(),
        storage_engine: "e".to_owned(),
        schema_version: 1,
        build_version: "v".to_owned(),
        storage_health: WireStorageHealth {
            state: WireStorageHealthState::Healthy,
            observed_state: None,
            observed_age_ms: None,
            background_errors: None,
        },
        memory_pressure: WireMemoryPressure::Clear,
        readiness: WireReadiness::Ready,
        reasons: Vec::new(),
        generation: 1,
        holds: Vec::new(),
    }
}

/// Through bytes, as a client receives it.
fn through_bytes<M: Message + Default>(message: &M) -> M {
    M::decode(message.encode_to_vec().as_slice()).expect("decode own encoding")
}

fn control(pairs: &[(&str, &str)]) -> proto::ControlMetadata {
    proto::ControlMetadata {
        reserved: pairs
            .iter()
            .map(|(key, value)| proto::ControlMetadataEntry {
                key: (*key).to_owned(),
                value: (*value).to_owned(),
            })
            .collect(),
    }
}

fn cancel(version: u32, control: Option<proto::ControlMetadata>) -> proto::CancelRequest {
    proto::CancelRequest {
        format_version: version,
        handle: Some(proto::QueryHandle {
            value: HANDLE.to_owned(),
        }),
        control,
    }
}

#[test]
fn capability_baseline_round_trips_through_bytes_with_the_version_stamped() {
    let mut wire = baseline();
    // A held stale version is stamped on encode (U-49).
    wire.format_version = WireVersion(1);
    let encoded = proto::wire_capability_advertisement_to_proto(&wire);
    assert_eq!(encoded.format_version, WIRE_VERSION.0);
    let ids: Vec<_> = encoded
        .entries
        .iter()
        .map(|entry| entry.id.as_ref().expect("id").value.as_str())
        .collect();
    let expected: Vec<_> = BASELINE.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, expected, "entries in ascending id order");
    let query_handle = &encoded.entries[3].metadata.as_ref().expect("metadata");
    let keys: Vec<_> = query_handle
        .reserved
        .iter()
        .map(|entry| entry.key.as_str())
        .collect();
    assert_eq!(keys, ["entropy", "producer", "server_validation"]);

    // capabilities.rs:294-297.
    let decoded = proto::proto_to_capability_advertisement(&through_bytes(&encoded))
        .expect("decode protobuf mirror");
    assert_eq!(decoded, baseline());
    assert_eq!(decoded.format_version, WireVersion::CURRENT);
}

#[test]
fn capability_decode_checks_version_order_and_required_members() {
    let one = || vec![proto_entry("cap.a", &[])];
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        let mut stale = advertisement(one());
        stale.format_version = version;
        assert_eq!(
            proto::proto_to_capability_advertisement(&stale),
            Err(WireError::UnsupportedVersion),
            "{version}"
        );
    }
    // The version wins over a malformed entry.
    let mut stale = advertisement(vec![proto::CapabilityEntry::default()]);
    stale.format_version = 1;
    assert_eq!(
        proto::proto_to_capability_advertisement(&stale),
        Err(WireError::UnsupportedVersion)
    );

    let unsorted = vec![proto_entry("cap.b", &[]), proto_entry("cap.a", &[])];
    let repeated = vec![proto_entry("cap.a", &[]), proto_entry("cap.a", &[])];
    let conflicting = vec![
        proto_entry("cap.a", &[("k", "1")]),
        proto_entry("cap.a", &[("k", "2")]),
    ];
    for entries in [unsorted, repeated, conflicting] {
        assert_eq!(
            decode_advertisement(entries),
            Err(WireError::InvalidMetadata)
        );
    }
    assert_eq!(
        decode_advertisement(vec![proto_entry("cap a", &[])]),
        Err(WireError::InvalidMetadata),
        "id grammar"
    );

    // Metadata entries are accepted in any order; a repeated key is a duplicate (U-50).
    let decoded = decode_advertisement(vec![proto_entry("cap.a", &[("z", "1"), ("a", "2")])])
        .expect("any metadata order");
    assert_eq!(
        decoded.entries()[0].metadata.reserved(),
        &map(&[("a", "2"), ("z", "1")])
    );
    assert_eq!(
        decode_advertisement(vec![proto_entry("cap.a", &[("k", "1"), ("k", "1")])]),
        Err(WireError::DuplicateKey)
    );

    let mut no_id = proto_entry("cap.a", &[]);
    no_id.id = None;
    let mut no_metadata = proto_entry("cap.a", &[]);
    no_metadata.metadata = None;
    for entry in [no_id, no_metadata] {
        assert_eq!(
            decode_advertisement(vec![entry]),
            Err(WireError::InvalidEnvelope)
        );
    }
}

#[test]
fn capability_bounds_at_limit_and_one_above() {
    let ids = |count: usize| -> Vec<proto::CapabilityEntry> {
        (0..count)
            .map(|i| proto_entry(&format!("cap.{i:03}"), &[]))
            .collect()
    };
    let at_limit = decode_advertisement(ids(MAX_CAPABILITY_ENTRIES)).expect("64 entries");
    assert_eq!(at_limit.entries().len(), MAX_CAPABILITY_ENTRIES);
    assert_eq!(
        proto::proto_to_capability_advertisement(&through_bytes(
            &proto::wire_capability_advertisement_to_proto(&at_limit)
        )),
        Ok(at_limit)
    );
    assert_eq!(
        decode_advertisement(ids(MAX_CAPABILITY_ENTRIES + 1)),
        Err(WireError::InvalidMetadata)
    );
    // The count is checked before any entry: a missing id does not win.
    let mut over = ids(MAX_CAPABILITY_ENTRIES + 1);
    over[0].id = None;
    assert_eq!(decode_advertisement(over), Err(WireError::InvalidMetadata));

    let longest = "i".repeat(MAX_CAPABILITY_ID_BYTES);
    assert!(decode_advertisement(vec![proto_entry(&longest, &[])]).is_ok());
    assert_eq!(
        decode_advertisement(vec![proto_entry(
            &"i".repeat(MAX_CAPABILITY_ID_BYTES + 1),
            &[]
        )]),
        Err(WireError::InvalidMetadata)
    );

    let pairs = |count: usize| -> Vec<(String, String)> {
        (0..count)
            .map(|i| (format!("k{i}"), "v".to_owned()))
            .collect()
    };
    let cases = [
        (pairs(MAX_CAPABILITY_METADATA_ENTRIES), true),
        (pairs(MAX_CAPABILITY_METADATA_ENTRIES + 1), false),
        (
            vec![("k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES), String::new())],
            true,
        ),
        (
            vec![(
                "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES + 1),
                String::new(),
            )],
            false,
        ),
        (
            vec![(
                "k".to_owned(),
                "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES),
            )],
            true,
        ),
        (
            vec![(
                "k".to_owned(),
                "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1),
            )],
            false,
        ),
    ];
    for (reserved, accepted) in cases {
        let borrowed: Vec<(&str, &str)> = reserved
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let decoded = decode_advertisement(vec![proto_entry("cap.m", &borrowed)]);
        if accepted {
            let decoded = decoded.expect("decoded at the limit");
            assert_eq!(decoded.entries()[0].metadata.reserved(), &map(&borrowed));
        } else {
            assert_eq!(
                decoded,
                Err(WireError::InvalidMetadata),
                "{}",
                reserved.len()
            );
        }
    }
}

#[test]
fn health_shape_round_trips_and_is_stamped() {
    let wire = health(WireServiceState::Running);
    // grpc.rs:1566: the server-side conversion.
    let response = proto::wire_health_to_proto(&wire);
    // R2-3: `proto::message_encoded_len` lands in W4-7; until then prost's own measure is used.
    assert_eq!(
        prost::Message::encoded_len(&response),
        response.encode_to_vec().len()
    );
    assert_eq!(response.format_version, WIRE_VERSION.0);
    assert_eq!(response.state, ServiceState::Running as i32);
    assert_eq!(
        response.capabilities,
        Some(proto::wire_capability_advertisement_to_proto(&baseline()))
    );

    // src/phase5_gate.rs:198-202: the client side, through bytes.
    let grpc_health = proto::proto_health_to_wire(&through_bytes(&response)).expect("decode");
    assert_eq!(grpc_health, wire);
    assert_eq!(grpc_health.capabilities.format_version, WIRE_VERSION);
    assert_eq!(grpc_health.config_fingerprint, u64::MAX);

    // Both versions are stamped, whatever the held values.
    let mut stale = health(WireServiceState::Running);
    stale.format_version = WireVersion(1);
    stale.capabilities.format_version = WireVersion(1);
    let response = proto::wire_health_to_proto(&stale);
    assert_eq!(response.format_version, WIRE_VERSION.0);
    assert_eq!(
        response.capabilities.as_ref().map(|c| c.format_version),
        Some(WIRE_VERSION.0)
    );
}

/// Protobuf cannot tell an absent member from an empty string or a zero, so both are refused.
#[test]
fn health_identity_members_are_bounded() {
    let valid = proto::wire_health_to_proto(&health(WireServiceState::Running));
    let decode = |change: &dyn Fn(&mut proto::HealthResponse)| {
        let mut message = valid.clone();
        change(&mut message);
        proto::proto_health_to_wire(&through_bytes(&message))
    };

    let longest = "a".repeat(64);
    let decoded = decode(&|m| {
        m.storage_engine = longest.clone();
        m.schema_version = u32::MAX;
        m.build_version = longest.clone();
    })
    .expect("the bounds themselves are values");
    assert_eq!(decoded.storage_engine, longest);
    assert_eq!(decoded.schema_version, u32::MAX);
    assert_eq!(decoded.build_version, longest);

    for bad in [String::new(), "a".repeat(65)] {
        assert_eq!(
            decode(&|m| m.storage_engine = bad.clone()),
            Err(WireError::InvalidMetadata),
            "storage_engine: {bad:?}"
        );
        assert_eq!(
            decode(&|m| m.build_version = bad.clone()),
            Err(WireError::InvalidMetadata),
            "build_version: {bad:?}"
        );
    }
    assert_eq!(
        decode(&|m| m.schema_version = 0),
        Err(WireError::InvalidMetadata)
    );
}

/// Each value goes to its own protobuf number and comes back as itself. The reasons are listed
/// most severe first.
#[test]
fn health_enums_convert_both_ways() {
    use proto::StorageHealthState as Store;
    use proto::{MemoryPressure as Pressure, Readiness, ReadinessReason as Reason};
    use WireReadinessReason as Why;

    let round_trip = |wire: &WireHealthResponse| {
        let message = proto::wire_health_to_proto(wire);
        let back = proto::proto_health_to_wire(&through_bytes(&message));
        assert_eq!(back.as_ref(), Ok(wire));
        message
    };

    let reasons = [
        (Why::LifecycleFailed, Reason::LifecycleFailed),
        (Why::Stopped, Reason::Stopped),
        (Why::Stopping, Reason::Stopping),
        (Why::Draining, Reason::Draining),
        (Why::StorageFailed, Reason::StorageFailed),
        (Why::WriteUnavailable, Reason::WriteUnavailable),
        (Why::WriteCheckFailing, Reason::WriteCheckFailing),
        (Why::ReadCheckFailing, Reason::ReadCheckFailing),
        (Why::StorageUnknown, Reason::StorageUnknown),
        (Why::Maintenance, Reason::Maintenance),
        (Why::WriterStopped, Reason::WriterStopped),
        (Why::SchedulerStopped, Reason::SchedulerStopped),
        (Why::Stalled, Reason::Stalled),
        (Why::MemoryPressure, Reason::MemoryPressure),
        (Why::SchedulerFailing, Reason::SchedulerFailing),
    ];
    let mut wire = health(WireServiceState::Running);
    wire.readiness = WireReadiness::NotReady;
    wire.reasons = reasons.iter().map(|&(why, _)| why).collect();
    let numbers: Vec<_> = reasons.iter().map(|&(_, number)| number as i32).collect();
    assert_eq!(round_trip(&wire).reasons, numbers);

    for (readiness, number, why) in [
        (WireReadiness::Ready, Readiness::Ready, vec![]),
        (
            WireReadiness::Degraded,
            Readiness::Degraded,
            vec![Why::SchedulerFailing],
        ),
        (
            WireReadiness::NotReady,
            Readiness::NotReady,
            vec![Why::Stopped],
        ),
    ] {
        let mut wire = health(WireServiceState::Running);
        wire.readiness = readiness;
        wire.reasons = why;
        assert_eq!(round_trip(&wire).readiness, number as i32);
    }

    for (state, number) in [
        (WireStorageHealthState::Healthy, Store::Healthy),
        (WireStorageHealthState::Stalled, Store::Stalled),
        (WireStorageHealthState::Unknown, Store::Unknown),
        (
            WireStorageHealthState::WriteUnavailable,
            Store::WriteUnavailable,
        ),
        (WireStorageHealthState::Failed, Store::Failed),
    ] {
        let mut wire = health(WireServiceState::Running);
        wire.storage_health.state = state;
        wire.storage_health.observed_state = Some(state);
        wire.storage_health.observed_age_ms = Some(1);
        let storage = round_trip(&wire).storage_health.expect("storage health");
        assert_eq!(storage.state, number as i32);
        assert_eq!(storage.observed_state, Some(number as i32));
    }

    for (pressure, number) in [
        (WireMemoryPressure::Clear, Pressure::Clear),
        (WireMemoryPressure::Pressured, Pressure::Pressured),
        (WireMemoryPressure::Unknown, Pressure::Unknown),
    ] {
        let mut wire = health(WireServiceState::Running);
        wire.memory_pressure = pressure;
        assert_eq!(round_trip(&wire).memory_pressure, number as i32);
    }
}

#[test]
fn health_readiness_members_are_strict() {
    use proto::{Readiness, ReadinessReason as Reason};
    let valid = proto::wire_health_to_proto(&health(WireServiceState::Running));
    let decode = |readiness: i32, reasons: &[i32]| {
        let mut message = valid.clone();
        message.readiness = readiness;
        message.reasons = reasons.to_vec();
        proto::proto_health_to_wire(&through_bytes(&message))
    };
    let (ready, degraded, not_ready) = (
        Readiness::Ready as i32,
        Readiness::Degraded as i32,
        Readiness::NotReady as i32,
    );
    let stalled = Reason::Stalled as i32;
    let failing = Reason::SchedulerFailing as i32;

    assert!(decode(ready, &[]).is_ok());
    assert!(decode(degraded, &[failing]).is_ok());
    assert!(decode(not_ready, &[stalled, failing]).is_ok());
    for (readiness, reasons) in [
        (not_ready, vec![failing, stalled]),
        (not_ready, vec![stalled, stalled]),
        (ready, vec![stalled]),
        (degraded, vec![]),
        (not_ready, vec![failing]),
    ] {
        assert_eq!(
            decode(readiness, &reasons),
            Err(WireError::InvalidMetadata),
            "{readiness} {reasons:?}"
        );
    }
    for bad in [0, 99] {
        assert_eq!(decode(bad, &[]), Err(WireError::UnknownEnum));
        assert_eq!(decode(not_ready, &[bad]), Err(WireError::UnknownEnum));
    }
}

#[test]
fn health_holds_are_strict() {
    use proto::{ConditionObserved as Observed, Readiness, ReadinessReason as Reason};
    let mut valid = proto::wire_health_to_proto(&health(WireServiceState::Running));
    valid.readiness = Readiness::NotReady as i32;
    valid.reasons = vec![
        Reason::Draining as i32,
        Reason::Stalled as i32,
        Reason::MemoryPressure as i32,
    ];
    let decode = |holds: &[(i32, i32)]| {
        let mut message = valid.clone();
        message.holds = holds
            .iter()
            .map(|&(reason, condition_observed)| proto::ReadinessHold {
                reason,
                condition_observed,
                remaining_ms: 1,
            })
            .collect();
        proto::proto_health_to_wire(&through_bytes(&message))
    };
    let absent = Observed::Absent as i32;
    let stalled = (Reason::Stalled as i32, absent);
    let pressured = (Reason::MemoryPressure as i32, Observed::Unknown as i32);

    assert!(decode(&[]).is_ok());
    assert!(decode(&[stalled, pressured]).is_ok());
    // Both ways, with each observed condition.
    let held = decode(&[stalled, pressured]).expect("two holds");
    let again = proto::wire_health_to_proto(&held);
    assert_eq!(
        proto::proto_health_to_wire(&through_bytes(&again)),
        Ok(held)
    );
    let mut timeless = valid.clone();
    timeless.holds = vec![proto::ReadinessHold {
        reason: stalled.0,
        condition_observed: absent,
        remaining_ms: 0,
    }];
    assert_eq!(
        proto::proto_health_to_wire(&through_bytes(&timeless)),
        Err(WireError::InvalidMetadata)
    );
    for holds in [
        vec![pressured, stalled],
        vec![stalled, stalled],
        vec![(Reason::Draining as i32, absent)],
        vec![(Reason::SchedulerFailing as i32, absent)],
    ] {
        assert_eq!(decode(&holds), Err(WireError::InvalidMetadata), "{holds:?}");
    }
    for bad in [0, 99] {
        assert_eq!(decode(&[(bad, absent)]), Err(WireError::UnknownEnum));
        assert_eq!(decode(&[(stalled.0, bad)]), Err(WireError::UnknownEnum));
    }
}

#[test]
fn health_storage_members_are_strict() {
    let valid = proto::wire_health_to_proto(&health(WireServiceState::Running));
    let decode = |change: &dyn Fn(&mut proto::HealthResponse)| {
        let mut message = valid.clone();
        change(&mut message);
        proto::proto_health_to_wire(&through_bytes(&message))
    };
    let storage = |change: &dyn Fn(&mut proto::StorageHealth)| {
        decode(&|m| change(m.storage_health.as_mut().expect("storage health")))
    };

    assert_eq!(
        decode(&|m| m.storage_health = None),
        Err(WireError::InvalidEnvelope)
    );
    for bad in [0, 99] {
        assert_eq!(
            decode(&|m| m.memory_pressure = bad),
            Err(WireError::UnknownEnum)
        );
        assert_eq!(storage(&|s| s.state = bad), Err(WireError::UnknownEnum));
        assert_eq!(
            storage(&|s| {
                s.observed_state = Some(bad);
                s.observed_age_ms = Some(1);
            }),
            Err(WireError::UnknownEnum)
        );
    }

    let read = storage(&|s| {
        s.observed_state = Some(proto::StorageHealthState::Stalled as i32);
        s.observed_age_ms = Some(u64::MAX);
        s.background_errors = Some(0);
    })
    .expect("a zero count is a value");
    assert_eq!(read.storage_health.observed_age_ms, Some(u64::MAX));
    assert_eq!(read.storage_health.background_errors, Some(0));

    let state_alone =
        storage(&|s| s.observed_state = Some(proto::StorageHealthState::Healthy as i32));
    let age_alone = storage(&|s| s.observed_age_ms = Some(1));
    let count_alone = storage(&|s| s.background_errors = Some(1));
    for broken in [state_alone, age_alone, count_alone] {
        assert_eq!(broken, Err(WireError::InvalidMetadata));
    }
}

#[test]
fn health_requires_capabilities_and_checks_both_versions() {
    let valid = proto::wire_health_to_proto(&health(WireServiceState::Running));

    let mut absent = valid.clone();
    absent.capabilities = None;
    assert_eq!(
        proto::proto_health_to_wire(&absent),
        Err(WireError::InvalidEnvelope),
        "grax.proto:156, U-47"
    );

    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1] {
        let mut stale = valid.clone();
        stale.format_version = version;
        // The outer version wins over a missing advertisement and an unknown state.
        stale.capabilities = None;
        stale.state = 99;
        assert_eq!(
            proto::proto_health_to_wire(&stale),
            Err(WireError::UnsupportedVersion),
            "{version}"
        );
    }

    let mut embedded = valid.clone();
    if let Some(capabilities) = embedded.capabilities.as_mut() {
        capabilities.format_version = 1;
    }
    assert_eq!(
        proto::proto_health_to_wire(&embedded),
        Err(WireError::UnsupportedVersion),
        "the embedded advertisement's version is read"
    );
}

#[test]
fn service_state_maps_both_ways_and_rejects_unspecified_and_unknown() {
    for (wire, state) in STATES {
        let response = proto::wire_health_to_proto(&health(wire));
        assert_eq!(response.state, state as i32, "{wire:?}");
        // grpc.rs:4137: consumers read the raw field through `try_from`.
        assert_eq!(ServiceState::try_from(response.state), Ok(state));
        assert_eq!(
            proto::proto_health_to_wire(&response).map(|h| h.state),
            Ok(wire)
        );
    }
    let valid = proto::wire_health_to_proto(&health(WireServiceState::Running));
    for raw in [ServiceState::Unspecified as i32, 6, -1, i32::MIN, i32::MAX] {
        let mut bad = valid.clone();
        bad.state = raw;
        assert_eq!(
            proto::proto_health_to_wire(&bad),
            Err(WireError::UnknownEnum),
            "{raw}"
        );
    }
}

/// The arms of the `match` in `src/proto.rs`'s function `name`, as `(pattern, is a plain path)`.
/// A copy of `tests/proto_scalars.rs`'s helper (each test binary is its own crate).
fn match_arms(name: &str) -> Vec<(String, bool)> {
    struct Finder<'a> {
        name: &'a str,
        arms: Option<Vec<(String, bool)>>,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
            if item.sig.ident == self.name {
                syn::visit::visit_item_fn(self, item);
            }
        }
        fn visit_expr_match(&mut self, expr: &'ast syn::ExprMatch) {
            assert!(self.arms.is_none(), "{} has one match", self.name);
            self.arms = Some(
                expr.arms
                    .iter()
                    .map(|arm| {
                        let path = match &arm.pat {
                            syn::Pat::Path(path) => Some(&path.path),
                            _ => None,
                        };
                        let text = path.map_or_else(
                            || "<non-path pattern>".to_owned(),
                            |path| {
                                path.segments
                                    .iter()
                                    .map(|s| s.ident.to_string())
                                    .collect::<Vec<_>>()
                                    .join("::")
                            },
                        );
                        // A path with two segments is an enum variant; one segment could bind.
                        let plain = arm.guard.is_none()
                            && path.is_some_and(|path| path.segments.len() == 2);
                        (text, plain)
                    })
                    .collect(),
            );
        }
    }
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/proto.rs");
    let text = std::fs::read_to_string(&path).expect("read src/proto.rs");
    let file = syn::parse_file(&text).expect("src/proto.rs parses");
    let mut finder = Finder { name, arms: None };
    syn::visit::Visit::visit_file(&mut finder, &file);
    finder
        .arms
        .unwrap_or_else(|| panic!("no match in `{name}`"))
}

#[test]
fn service_state_helpers_are_wildcard_free() {
    for (name, scrutinee, arms) in [
        ("wire_service_state_to_proto", "WireServiceState", 5),
        ("proto_service_state_to_wire", "ServiceState", 6),
    ] {
        let found = match_arms(name);
        assert_eq!(found.len(), arms, "{name}: arm count");
        let mut variants = std::collections::BTreeSet::new();
        for (pattern, plain) in &found {
            assert!(*plain, "{name}: `{pattern}` is not a plain variant path");
            assert!(
                pattern.starts_with(&format!("{scrutinee}::")),
                "{name}: {pattern}"
            );
            variants.insert(pattern.clone());
        }
        assert_eq!(variants.len(), arms, "{name}: every arm is distinct");
    }
}

#[test]
fn schema_is_stamped() {
    let wire = WireSchemaResponse {
        format_version: WireVersion(1),
        labels: vec!["Person".to_owned()],
        relationship_types: vec!["KNOWS".to_owned()],
        property_keys: vec!["name".to_owned(), "age".to_owned()],
    };
    // grpc.rs:1529.
    let response = proto::wire_schema_to_proto(&wire);
    assert_eq!(
        response,
        proto::SchemaResponse {
            format_version: WIRE_VERSION.0,
            labels: wire.labels.clone(),
            relationship_types: wire.relationship_types.clone(),
            property_keys: wire.property_keys.clone(),
        }
    );
}

#[test]
fn cancel_request_round_trips_in_the_http_shape() {
    let handle = WireQueryHandle::from_bytes(std::array::from_fn(|i| i as u8));
    assert_eq!(handle.as_str(), HANDLE);
    for reserved in [map(&[]), map(&[("b", "2"), ("a", "1")])] {
        let request = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: handle.clone(),
            control: WireControlMetadata::new(reserved.clone()).expect("bounded"),
        };
        // http.rs:1743.
        let payload = proto::wire_cancel_request_to_proto(&request).encode_to_vec();
        let decoded = proto::CancelRequest::decode(payload.as_slice()).expect("decode");
        let control = decoded.control.as_ref().expect("control is always emitted");
        let keys: Vec<_> = control.reserved.iter().map(|e| e.key.as_str()).collect();
        let expected: Vec<_> = reserved.keys().map(String::as_str).collect();
        assert_eq!(keys, expected, "ascending on encode");
        // grpc.rs:1480.
        assert_eq!(proto::proto_to_cancel_request(&decoded), Ok(request));
    }

    // The request version is held, not stamped: consumers send unsupported ones on purpose.
    let held = WireCancelRequest {
        format_version: WireVersion(WIRE_VERSION.0 + 1),
        handle,
        control: WireControlMetadata::default(),
    };
    let encoded = proto::wire_cancel_request_to_proto(&held);
    assert_eq!(encoded.format_version, WIRE_VERSION.0 + 1);
    assert_eq!(
        proto::proto_to_cancel_request(&encoded),
        Err(WireError::UnsupportedVersion)
    );
}

#[test]
fn cancel_request_checks_version_first_and_requires_a_handle() {
    // grpc.rs:2579-2601: another version with no handle is UnsupportedVersion; with CURRENT it
    // is InvalidArgument.
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        let request = proto::CancelRequest {
            format_version: version,
            handle: None,
            control: Some(control(&[("k", "1"), ("k", "1")])),
        };
        assert_eq!(
            proto::proto_to_cancel_request(&request),
            Err(WireError::UnsupportedVersion),
            "{version}"
        );
    }
    let no_handle = proto::CancelRequest {
        format_version: WIRE_VERSION.0,
        handle: None,
        control: None,
    };
    let error = proto::proto_to_cancel_request(&no_handle).expect_err("absent handle");
    assert_eq!(error, WireError::InvalidQueryHandle);
    assert_eq!(error.code(), grax_core::ErrorCode::InvalidArgument);
    let mut bad_handle = cancel(WIRE_VERSION.0, None);
    bad_handle.handle = Some(proto::QueryHandle {
        value: format!("{HANDLE}=="),
    });
    assert_eq!(
        proto::proto_to_cancel_request(&bad_handle),
        Err(WireError::InvalidQueryHandle)
    );

    // control: None is empty metadata (U-51).
    let decoded = proto::proto_to_cancel_request(&cancel(WIRE_VERSION.0, None)).expect("decode");
    assert_eq!(decoded.control, WireControlMetadata::default());
    assert_eq!(decoded.format_version, WireVersion::CURRENT);
}

#[test]
fn cancel_control_metadata_faults() {
    let decode = |pairs: &[(&str, &str)]| {
        proto::proto_to_cancel_request(&cancel(WIRE_VERSION.0, Some(control(pairs))))
            .map(|request| request.control)
    };
    // Any order on decode (U-50).
    assert_eq!(
        decode(&[("z", "1"), ("a", "2")]),
        Ok(WireControlMetadata::new(map(&[("a", "2"), ("z", "1")])).expect("bounded"))
    );
    assert_eq!(
        decode(&[("k", "1"), ("k", "2")]),
        Err(WireError::DuplicateKey)
    );

    let pairs = |count: usize| -> Vec<(String, String)> {
        (0..count)
            .map(|i| (format!("k{i}"), "v".to_owned()))
            .collect()
    };
    let cases = [
        (pairs(MAX_CAPABILITY_METADATA_ENTRIES), true),
        (pairs(MAX_CAPABILITY_METADATA_ENTRIES + 1), false),
        (
            vec![("k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES), String::new())],
            true,
        ),
        (
            vec![(
                "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES + 1),
                String::new(),
            )],
            false,
        ),
        (
            vec![(
                "k".to_owned(),
                "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES),
            )],
            true,
        ),
        (
            vec![(
                "k".to_owned(),
                "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1),
            )],
            false,
        ),
    ];
    for (reserved, accepted) in cases {
        let borrowed: Vec<(&str, &str)> = reserved
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let decoded = decode(&borrowed);
        if accepted {
            assert_eq!(
                decoded,
                Ok(WireControlMetadata::new(map(&borrowed)).expect("at limit"))
            );
        } else {
            assert_eq!(decoded, Err(WireError::InvalidMetadata));
        }
    }
}

#[test]
fn cancel_response_is_stamped_and_checked() {
    let response = WireCancelResponse {
        format_version: WireVersion(1),
    };
    // grpc.rs:1489.
    let encoded = proto::wire_cancel_response_to_proto(&response);
    assert_eq!(encoded.format_version, WIRE_VERSION.0);
    // http.rs:1789-1791.
    assert_eq!(
        proto::proto_to_cancel_response(&through_bytes(&encoded)),
        Ok(WireCancelResponse {
            format_version: WireVersion::CURRENT
        })
    );
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        assert_eq!(
            proto::proto_to_cancel_response(&proto::CancelResponse {
                format_version: version
            }),
            Err(WireError::UnsupportedVersion),
            "{version}"
        );
    }
}
