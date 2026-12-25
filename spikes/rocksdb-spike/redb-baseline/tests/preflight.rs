use rocksdb_spike_redb_baseline::artifact::{canonical_bytes, read_verified_artifact};
use rocksdb_spike_redb_baseline::preflight::{
    approved_resource_envelope, capture_and_publish_preflight, capture_live_host,
    publish_preflight, validate_live_capture, validate_preflight_record, HostPreflightFailure,
    HostPreflightRecord, LiveHostCapture, PreflightOutcome, MANIFEST_PUBLICATION_COMMIT,
    PREFLIGHT_FAILURE_KIND, PREFLIGHT_KIND,
};
use rocksdb_spike_redb_baseline::provenance::{
    HOST_COMPOSITE_SHA256, HOST_MANIFEST_ID, RUNNER_SOURCE_FILES,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

const REPOSITORY: &str = "/bench/grax";

fn live() -> LiveHostCapture {
    static CAPTURE: OnceLock<Result<LiveHostCapture, String>> = OnceLock::new();
    CAPTURE
        .get_or_init(|| capture_live_host("preflight-focused-test", Path::new(REPOSITORY)))
        .clone()
        .unwrap_or_else(|error| panic!("real frozen-host capture failed: {error}"))
}

fn fixture_record(capture: LiveHostCapture) -> HostPreflightRecord {
    HostPreflightRecord {
        schema_version: 1,
        kind: PREFLIGHT_KIND.into(),
        captured_utc_unix_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        operator: "preflight-focused-test".into(),
        checkout_path: REPOSITORY.into(),
        repository_revision: "d".repeat(40),
        manifest_id: HOST_MANIFEST_ID.into(),
        manifest_publication_commit: MANIFEST_PUBLICATION_COMMIT.into(),
        exact_match_census: capture.exact.len() as u32,
        outcome: PreflightOutcome::Authoritative,
        reason_codes: Vec::new(),
        capture,
        resources: approved_resource_envelope(),
    }
}

#[test]
fn real_host_matches_complete_frozen_capture() {
    let capture = live();
    validate_live_capture(&capture).unwrap_or_else(|reasons| {
        panic!("real host drifted from the frozen manifest: {reasons:?}")
    });
    assert_eq!(capture.host_projection.host_manifest_id, HOST_MANIFEST_ID);
    assert_eq!(
        capture.host_projection.composite_sha256,
        HOST_COMPOSITE_SHA256
    );
    assert_eq!(
        capture.host_projection.filesystem_uuid,
        "4145614c-9ada-4bd6-99be-44a51636f317"
    );
}

#[test]
fn every_frozen_category_fails_closed_when_mutated_or_missing() {
    let base = live();
    for key in [
        "ec2.instance_id",
        "dmi.product_uuid",
        "cpu.model",
        "memory.total_kib",
        "storage.serial",
        "filesystem.uuid",
        "root.device",
        "os.pretty_name",
        "kernel.command_line",
        "security.selinux",
        "clock.ntp_synchronized",
        "cgroup.controllers",
        "limits.open_files",
        "vm.dirty_ratio",
        "native.tool.gcc.version",
        "native.package.openssl-devel",
        "rust.toolchain_declaration",
        "rust.active_toolchain",
    ] {
        let mut changed = base.clone();
        changed.exact.insert(key.into(), "drifted".into());
        let reasons = validate_live_capture(&changed).expect_err(key);
        assert!(
            reasons.contains(&format!("mismatch:{key}")),
            "{key}: {reasons:?}"
        );

        let mut missing = base.clone();
        missing.exact.remove(key);
        let reasons = validate_live_capture(&missing).expect_err(key);
        assert!(
            reasons.contains(&format!("missing:{key}")),
            "{key}: {reasons:?}"
        );
    }

    let mut resource = fixture_record(base);
    resource.resources.memory_max_bytes += 1;
    assert!(validate_preflight_record(&resource)
        .expect_err("resource drift must fail")
        .contains(&"resource_envelope".into()));
}

#[test]
fn observations_do_not_mask_or_change_exact_match() {
    let mut capture = live();
    capture
        .observational
        .insert("ec2.hostname".into(), "permitted-new-hostname".into());
    capture.observational.insert(
        "filesystem.capacity".into(),
        "later-capacity-observation".into(),
    );
    validate_live_capture(&capture).expect("observational drift is retained but permitted");

    capture.exact.remove("identity.machine_id_sha256");
    assert!(validate_live_capture(&capture).is_err());
}

#[test]
fn transcript_and_composite_failures_are_not_wildcards() {
    let base = live();
    let mut missing = base.clone();
    missing.source_sha256.clear();
    assert!(validate_live_capture(&missing)
        .expect_err("missing transcripts")
        .contains(&"source_transcripts".into()));

    let mut malformed = base.clone();
    *malformed.source_sha256.values_mut().next().unwrap() = "not-a-digest".into();
    assert!(validate_live_capture(&malformed)
        .expect_err("malformed transcript")
        .contains(&"source_transcripts".into()));

    let mut composite = base;
    composite
        .exact
        .insert("identity.composite_sha256".into(), "0".repeat(64));
    assert!(validate_live_capture(&composite).is_err());
}

#[test]
fn preflight_record_is_canonical_content_addressed_and_no_replace() {
    let record = fixture_record(live());
    validate_preflight_record(&record).expect("frozen fixture should be authoritative");
    let directory = fresh_output_dir();
    std::fs::create_dir(&directory).expect("create output directory");

    let identity = publish_preflight(&directory, &record).expect("first immutable publish");
    assert!(identity.path.is_file());
    assert!(identity
        .path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .contains(&identity.sha256));
    let (read, read_identity) = read_verified_artifact::<HostPreflightRecord>(&identity.path)
        .expect("read canonical preflight");
    assert_eq!(read, record);
    assert_eq!(read_identity.sha256, identity.sha256);
    assert_eq!(
        std::fs::read(&identity.path).unwrap(),
        canonical_bytes(&record).unwrap()
    );
    assert!(publish_preflight(&directory, &record).is_err());

    std::fs::remove_file(&identity.path).expect("remove owned test artifact");
    std::fs::remove_dir(&directory).expect("remove owned test directory");
}

#[test]
fn runner_source_inventory_is_sorted_unique_and_complete() {
    assert!(RUNNER_SOURCE_FILES.windows(2).all(|pair| pair[0] < pair[1]));
    let listed = RUNNER_SOURCE_FILES.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(listed.len(), RUNNER_SOURCE_FILES.len());

    let spike = Path::new(REPOSITORY).join("spikes/rocksdb-spike");
    let mut actual = BTreeSet::new();
    actual.insert("spikes/rocksdb-spike/Cargo.lock".to_string());
    actual.insert("spikes/rocksdb-spike/Cargo.toml".to_string());
    actual.insert("spikes/rocksdb-spike/redb-baseline/Cargo.toml".to_string());
    for entry in
        std::fs::read_dir(spike.join("redb-baseline/src")).expect("read runner source directory")
    {
        let entry = entry.expect("read runner source entry");
        if entry.path().extension().and_then(|value| value.to_str()) == Some("rs") {
            actual.insert(format!(
                "spikes/rocksdb-spike/redb-baseline/src/{}",
                entry.file_name().to_string_lossy()
            ));
        }
    }
    actual.insert("spikes/rocksdb-spike/workload/Cargo.toml".to_string());
    actual.insert("spikes/rocksdb-spike/workload/data/full-matrix-checkpoints.json".to_string());
    for entry in
        std::fs::read_dir(spike.join("workload/src")).expect("read workload source directory")
    {
        let entry = entry.expect("read workload source entry");
        if entry.path().extension().and_then(|value| value.to_str()) == Some("rs") {
            actual.insert(format!(
                "spikes/rocksdb-spike/workload/src/{}",
                entry.file_name().to_string_lossy()
            ));
        }
    }
    assert_eq!(listed, actual.iter().map(String::as_str).collect());
}

#[test]
fn capture_failure_is_retained_as_not_authoritative() {
    let directory = fresh_output_dir();
    std::fs::create_dir(&directory).unwrap();
    let error = capture_and_publish_preflight(
        "preflight-failure-test",
        Path::new("/bench/definitely-missing-phase0-checkout"),
        &directory,
    )
    .expect_err("missing required checkout must fail closed");
    assert!(error.contains("immutable failure"));
    let failure_path = std::fs::read_dir(&directory)
        .unwrap()
        .map(Result::unwrap)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(PREFLIGHT_FAILURE_KIND)
        })
        .expect("failure artifact");
    let (failure, _) = read_verified_artifact::<HostPreflightFailure>(&failure_path).unwrap();
    assert_eq!(failure.outcome, PreflightOutcome::NotAuthoritative);
    assert!(!failure.diagnostic.is_empty());
    std::fs::remove_file(failure_path).unwrap();
    std::fs::remove_dir(directory).unwrap();
}

fn fresh_output_dir() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    PathBuf::from(format!(
        "/bench/phase0-2b-preflight-test-{}-{nonce}",
        std::process::id()
    ))
}
