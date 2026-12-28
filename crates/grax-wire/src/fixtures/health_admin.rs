//! The Health family (the capability advertisement empty and populated, each with its
//! `HealthResponse` twin) and the Admin family (the index documents, which have no `grax.v1`
//! message, and the schema with its `SchemaResponse` twin).

use std::collections::BTreeMap;

use super::build::{json_case, protobuf_case};
use super::{FixtureCase, FixtureFamily};
use crate::proto;
use crate::{
    WireCapabilityAdvertisement, WireCapabilityEntry, WireCapabilityId, WireCapabilityMetadata,
    WireConditionObserved, WireHealthResponse, WireIndexDdlRequest, WireIndexDescriptor,
    WireIndexJob, WireIndexJobState, WireIndexList, WireIndexState, WireJobKind,
    WireMemoryPressure, WireReadiness, WireReadinessHold, WireReadinessReason as Reason,
    WireReadinessResponse, WireSchemaResponse, WireServiceState, WireStorageHealth,
    WireStorageHealthState, WireVersion,
};

pub(super) fn cases() -> Vec<FixtureCase> {
    let mut cases = Vec::new();
    health_cases(&mut cases);
    readiness_cases(&mut cases);
    admin_cases(&mut cases);
    cases
}

/// An advertisement of `(id, reserved metadata)` entries, sorted by id on construction (U-39).
pub(super) fn advertisement(entries: &[(&str, &[(&str, &str)])]) -> WireCapabilityAdvertisement {
    let entries = entries
        .iter()
        .map(|(id, reserved)| {
            let reserved: BTreeMap<String, String> = reserved
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect();
            WireCapabilityEntry {
                id: WireCapabilityId::parse(id).expect("every fixture capability id is valid"),
                metadata: WireCapabilityMetadata::new(reserved)
                    .expect("every fixture capability metadata is valid"),
            }
        })
        .collect();
    WireCapabilityAdvertisement::new(entries)
        .expect("the fixture capability advertisement is valid")
}

/// Both documents carry the counters of the tier-3 `capability_populated` file. `default` has no
/// advertisement and no reading of the store yet.
fn health_cases(cases: &mut Vec<FixtureCase>) {
    let health = |capabilities, storage_health, memory_pressure, reasons, generation, holds| {
        WireHealthResponse {
            format_version: WireVersion::CURRENT,
            state: WireServiceState::Running,
            active_reads: 1,
            active_writes: 0,
            read_queue_depth: 2,
            reserved_bytes: 4096,
            scheduler_id: 7,
            config_fingerprint: 0xDEAD_BEEF,
            capabilities,
            storage_engine: "rocksdb".to_owned(),
            schema_version: 5,
            build_version: "0.1.0".to_owned(),
            storage_health,
            memory_pressure,
            readiness: WireReadiness::NotReady,
            reasons,
            generation,
            holds,
        }
    };
    // Before the first poll ends.
    let unread = WireStorageHealth {
        state: WireStorageHealthState::Unknown,
        observed_state: None,
        observed_age_ms: None,
        background_errors: None,
    };
    // A reading too old to act on; both numbers are above 2^53, which a double cannot hold.
    let stale = WireStorageHealth {
        state: WireStorageHealthState::Unknown,
        observed_state: Some(WireStorageHealthState::Healthy),
        observed_age_ms: Some(9_007_199_254_740_993),
        background_errors: Some(9_007_199_254_740_993),
    };
    let documents = [
        (
            "capability_default",
            WireCapabilityAdvertisement::default(),
            unread,
            WireMemoryPressure::Unknown,
            vec![Reason::StorageUnknown, Reason::MemoryPressure],
            1,
            Vec::new(),
        ),
        (
            "capability_populated",
            advertisement(&[("cap.fixture.example", &[("example", "fixture")])]),
            stale,
            WireMemoryPressure::Pressured,
            vec![
                Reason::StorageUnknown,
                Reason::Maintenance,
                Reason::Stalled,
                Reason::MemoryPressure,
            ],
            9_007_199_254_740_993,
            vec![WireReadinessHold {
                reason: Reason::Stalled,
                condition_observed: WireConditionObserved::Unknown,
                remaining_ms: 9_007_199_254_740_993,
            }],
        ),
    ];
    for (name, capabilities, storage_health, memory_pressure, reasons, generation, holds) in
        documents
    {
        let health = health(
            capabilities,
            storage_health,
            memory_pressure,
            reasons,
            generation,
            holds,
        );
        cases.push(json_case(FixtureFamily::Health, name, &health));
        let twin = proto::wire_health_to_proto(&health);
        cases.push(protobuf_case(FixtureFamily::Health, name, &twin));
    }
}

/// The `GET /ready` document; it has no `grax.v1` message.
fn readiness_cases(cases: &mut Vec<FixtureCase>) {
    let hold = |reason, condition_observed, remaining_ms| WireReadinessHold {
        reason,
        condition_observed,
        remaining_ms,
    };
    let document = WireReadinessResponse {
        format_version: WireVersion::CURRENT,
        readiness: WireReadiness::NotReady,
        reasons: vec![Reason::Maintenance, Reason::Stalled, Reason::MemoryPressure],
        holds: vec![
            hold(
                Reason::Stalled,
                WireConditionObserved::Absent,
                9_007_199_254_740_993,
            ),
            hold(Reason::MemoryPressure, WireConditionObserved::Unknown, 4000),
        ],
        generation: 9_007_199_254_740_993,
    };
    cases.push(json_case(
        FixtureFamily::Health,
        "readiness_populated",
        &document,
    ));
}

/// The spec examples (spec :384, :425, :486, :517) byte for byte.
fn admin_cases(cases: &mut Vec<FixtureCase>) {
    use FixtureFamily::Admin;
    let request = WireIndexDdlRequest {
        label: "Person".to_owned(),
        property: "name".to_owned(),
        format_version: WireVersion::CURRENT,
    };
    cases.push(json_case(Admin, "index_ddl_request", &request));
    let job = WireIndexJob {
        format_version: WireVersion::CURRENT,
        job_id: 0,
        kind: WireJobKind::Create,
        index_id: 0,
        generation: 0,
        label: "Person".to_owned(),
        property: "name".to_owned(),
        state: WireIndexJobState::Online,
        error: None,
        progress: Some("3".to_owned()),
    };
    cases.push(json_case(Admin, "index_job", &job));
    let failed = WireIndexJob {
        job_id: 1,
        generation: 1,
        state: WireIndexJobState::Failed,
        error: Some("The index build failed.".to_owned()),
        ..job
    };
    cases.push(json_case(Admin, "index_job_failed", &failed));
    let list = WireIndexList {
        format_version: WireVersion::CURRENT,
        indexes: vec![WireIndexDescriptor {
            label: "Person".to_owned(),
            property: "name".to_owned(),
            index_id: 0,
            generation: 0,
            state: WireIndexState::Online,
        }],
    };
    cases.push(json_case(Admin, "index_list", &list));
    let schema = WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: vec!["Person".to_owned()],
        relationship_types: vec!["KNOWS".to_owned()],
        property_keys: vec!["name".to_owned(), "age".to_owned()],
    };
    cases.push(json_case(Admin, "schema", &schema));
    operator_cases(cases);
    // The only Admin document a `grax.v1` message carries.
    let twin = proto::wire_schema_to_proto(&schema);
    cases.push(protobuf_case(Admin, "schema", &twin));
}

/// The documents of the operator operations: JSON only.
fn operator_cases(cases: &mut Vec<FixtureCase>) {
    use crate::{
        WireBackupReport, WireBackupRequest, WireBusyAges, WireCompactionEnd, WireCompactionReport,
        WireCompactionRequest, WireCompactionWork, WireErrorCode, WireFigure, WireFilesChanged,
        WireObservedAge, WireOperationRefusal,
    };
    use FixtureFamily::Admin;
    cases.push(json_case(
        Admin,
        "compaction_request",
        &WireCompactionRequest,
    ));
    let completed = WireCompactionReport {
        run_end: WireCompactionEnd::Completed {
            work: WireCompactionWork::Performed,
        },
        waited_ms: 12,
        duration_ms: 9_007_199_254_740_993,
        reclaimable_figure: WireFigure::Available { bytes: 4096 },
        pending_figure: WireFigure::Unavailable,
        headroom_figure: WireFigure::Failed,
    };
    cases.push(json_case(Admin, "compaction_report_completed", &completed));
    let stopped = WireCompactionReport {
        run_end: WireCompactionEnd::Stopped {
            files_changed: WireFilesChanged::Unknown,
        },
        ..completed
    };
    cases.push(json_case(Admin, "compaction_report_stopped", &stopped));
    let request = WireBackupRequest {
        label: "nightly-1".to_owned(),
    };
    cases.push(json_case(Admin, "backup_request", &request));
    let report = WireBackupReport {
        database_id: grax_core::DatabaseId(0x1234),
        commit_seq: 9_007_199_254_740_993,
        store_schema: 5,
        size_bytes: 1_048_576,
        files_linked: 7,
        files_copied: 2,
        new_table_file_observed: false,
        elapsed_ms: 40,
        lane_held_ms: 3,
    };
    cases.push(json_case(Admin, "backup_report", &report));
    let busy = WireOperationRefusal::BusyReads(WireBusyAges {
        writer_age: WireObservedAge::Absent,
        oldest_read_age: WireObservedAge::Present {
            age_ms: 9_007_199_254_740_993,
        },
    });
    cases.push(json_case(Admin, "operation_refusal_busy_reads", &busy));
    let failed = WireOperationRefusal::Failed {
        code: WireErrorCode::IoError,
    };
    cases.push(json_case(Admin, "operation_refusal_failed", &failed));
}
