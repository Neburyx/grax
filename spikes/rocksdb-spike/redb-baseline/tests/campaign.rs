use rocksdb_spike_redb_baseline::campaign::{
    load_campaign_state, verify_campaign_plan, verify_campaign_state, AttemptStarted,
    CampaignBlock, CampaignPlan, CampaignSlot, ATTEMPT_STARTED_KIND, CAMPAIGN_PLAN_KIND,
    WORKER_RECEIPT_KIND,
};
use rocksdb_spike_redb_baseline::provenance::{
    seal_cold_cache, seal_runner, ColdCacheEvidence, ColdCacheOutcome, ExecutionOrder,
    RunProvenance, RunnerIdentity,
};
use rocksdb_spike_redb_baseline::{
    approved_resource_envelope, canonical_bytes, capture_live_host, content_sha256, publish_new,
    AttemptOutcome, BoundedRunRequest, FailureStage, HostPreflightRecord, PreflightOutcome,
    RawAttempt, WorkerReceipt,
};
use rocksdb_spike_workload::{manifest_digest, matrix_cells, Manifest};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn fixture() -> (CampaignPlan, PathBuf) {
    let root = PathBuf::from(format!(
        "/bench/phase0-2b-campaign-test-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let artifacts = root.join("artifacts");
    let database_parent = root.join("databases");
    let database_dir = database_parent.join("fixture");
    std::fs::create_dir_all(&artifacts).unwrap();
    std::fs::create_dir_all(&database_dir).unwrap();
    let manifest = Manifest::frozen();
    let canonical = matrix_cells(&manifest).unwrap();
    let mut slots = Vec::new();
    for (number, (block, growth)) in [
        (CampaignBlock::Base, 0),
        (CampaignBlock::Growth1m, 1_000_000),
        (CampaignBlock::Growth5m, 5_000_000),
        (CampaignBlock::Growth10m, 10_000_000),
    ]
    .into_iter()
    .enumerate()
    {
        let cells = canonical
            .iter()
            .filter(|cell| cell.growth_edges == growth)
            .cloned()
            .collect::<Vec<_>>();
        for repetition in 1..=3u32 {
            let values = if repetition == 2 {
                cells.iter().rev().cloned().collect::<Vec<_>>()
            } else {
                cells.clone()
            };
            for (index, coordinate) in values.into_iter().enumerate() {
                slots.push(CampaignSlot {
                    slot_id: format!("b{}-r{}-c{:02}", number + 1, repetition, index + 1),
                    block,
                    repetition,
                    planned_position: (repetition - 1) * 32 + u32::try_from(index).unwrap() + 1,
                    coordinate,
                });
            }
        }
    }
    let runner = seal_runner(RunnerIdentity {
        producing_revision: "a".repeat(40),
        tracked_dirty: false,
        repository_path: "/bench/grax".into(),
        package: "rocksdb-spike-redb-baseline".into(),
        binary_sha256: "b".repeat(64),
        source_sha256: "c".repeat(64),
        redb_version: "4.2.0".into(),
        redb_features: Vec::new(),
        capture_sha256: String::new(),
    })
    .unwrap();
    let capture = capture_live_host("campaign-focused-test", Path::new("/bench/grax")).unwrap();
    let preflight = HostPreflightRecord {
        schema_version: 1,
        kind: rocksdb_spike_redb_baseline::preflight::PREFLIGHT_KIND.into(),
        captured_utc_unix_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        operator: "campaign-focused-test".into(),
        checkout_path: "/bench/grax".into(),
        repository_revision: "a".repeat(40),
        manifest_id: rocksdb_spike_redb_baseline::provenance::HOST_MANIFEST_ID.into(),
        manifest_publication_commit:
            rocksdb_spike_redb_baseline::preflight::MANIFEST_PUBLICATION_COMMIT.into(),
        exact_match_census: capture.exact.len() as u32,
        capture,
        resources: approved_resource_envelope(),
        outcome: PreflightOutcome::Authoritative,
        reason_codes: Vec::new(),
    };
    let preflight_id = publish_new(&artifacts, &preflight).unwrap();
    (
        CampaignPlan {
            schema_version: 1,
            kind: CAMPAIGN_PLAN_KIND.into(),
            storage_engine: "redb".into(),
            baseline_label: "engine-only".into(),
            layout_identity: "rd-013-existing-layout-record-codec-degree-stat-index".into(),
            writer_identity: "single-redb-writer".into(),
            coalescer_identity: "adr-087-bounded-shared-transaction-only".into(),
            publication_purpose: "engine_only_baseline".into(),
            campaign_id: "fixture".into(),
            artifact_dir: artifacts,
            database_dir,
            repository: PathBuf::from("/bench/grax"),
            operator: "campaign-focused-test".into(),
            device_name: "nvme1n1".into(),
            redb_cache_bytes: 4 * 1024 * 1024 * 1024,
            required_repetitions: 3,
            schedule_version: 1,
            manifest_sha256: manifest_digest(&manifest).unwrap(),
            oracle_sha256: "325a5db5659172697d8d9df57adcb110ac3df130229a0f01ca9ddea73622a076"
                .into(),
            initial_preflight_sha256: preflight_id.sha256,
            runner_executable: PathBuf::from(
                "/bench/grax/spikes/rocksdb-spike/target/release/redb-baseline",
            ),
            runner,
            slots,
        },
        root,
    )
}

fn valid_started(
    plan: &CampaignPlan,
    plan_id: &rocksdb_spike_redb_baseline::ArtifactIdentity,
) -> AttemptStarted {
    let slot = &plan.slots[0];
    let preflight_path = plan.artifact_dir.join(format!(
        "{}-{}.json",
        rocksdb_spike_redb_baseline::preflight::PREFLIGHT_KIND,
        plan.initial_preflight_sha256
    ));
    let (preflight, _) =
        rocksdb_spike_redb_baseline::read_verified_artifact::<HostPreflightRecord>(&preflight_path)
            .unwrap();
    let attempt_id = "fixture-b1-r1-c01-a001".to_string();
    let database_path = plan.database_dir.join(format!("{attempt_id}.redb"));
    let capture_time = preflight.capture.host_projection.captured_utc_unix_seconds;
    let provenance = RunProvenance {
        storage_engine: "redb".into(),
        captured_before_execution_utc_unix_seconds: capture_time,
        operator: plan.operator.clone(),
        attempt_id: attempt_id.clone(),
        campaign_preflight_sha256: Some(plan.initial_preflight_sha256.clone()),
        child_argv: vec![
            plan.runner_executable.display().to_string(),
            "__campaign-worker".into(),
            "--plan".into(),
            plan_id.path.display().to_string(),
            "--attempt-id".into(),
            attempt_id.clone(),
        ],
        host: preflight.capture.host_projection,
        resources: approved_resource_envelope(),
        cold_cache: seal_cold_cache(ColdCacheEvidence {
            method: "linux_drop_caches_v1".into(),
            started_utc_unix_seconds: capture_time,
            finished_utc_unix_seconds: capture_time,
            outcome: ColdCacheOutcome::Passed,
            transcript: "test cold cache".into(),
            transcript_sha256: String::new(),
        }),
        runner: plan.runner.clone(),
        request: BoundedRunRequest {
            database_path: database_path.clone(),
            payload: slot.coordinate.payload,
            sync: slot.coordinate.sync,
            growth_edges: slot.coordinate.growth_edges,
            regime: slot.coordinate.regime,
            grouping_setting: slot.coordinate.grouping_setting,
            edge_count: slot.coordinate.total_edges,
            cache_bytes: plan.redb_cache_bytes,
            device_name: plan.device_name.clone(),
            delete_after_verify: false,
        },
        order: ExecutionOrder {
            schedule_version: 1,
            repetition: slot.repetition,
            planned_block: slot.block.number(),
            planned_position: slot.planned_position,
            actual_sequence: 1,
        },
        manifest_sha256: plan.manifest_sha256.clone(),
        oracle_sha256: plan.oracle_sha256.clone(),
        seed: "0xC0FF_EE00_1234_5678".into(),
        schema_identity: "grax-production-schema-24-tables-v2".into(),
        layout_identity: plan.layout_identity.clone(),
        writer_identity: plan.writer_identity.clone(),
        coalescer_identity: plan.coalescer_identity.clone(),
        baseline_label: plan.baseline_label.clone(),
    };
    AttemptStarted {
        schema_version: 1,
        kind: ATTEMPT_STARTED_KIND.into(),
        storage_engine: "redb".into(),
        campaign_plan_sha256: plan_id.sha256.clone(),
        slot_id: slot.slot_id.clone(),
        retry_ordinal: 1,
        attempt_id,
        database_path,
        preflight_sha256: plan.initial_preflight_sha256.clone(),
        provenance_sha256: content_sha256(&canonical_bytes(&provenance).unwrap()),
        provenance,
    }
}

#[test]
fn exact_plan_is_384_slots_base_first_and_mutations_fail_closed() {
    let (plan, root) = fixture();
    verify_campaign_plan(&plan).unwrap();
    assert_eq!(plan.slots.len(), 384);
    assert!(plan.slots[..96]
        .iter()
        .all(|slot| slot.block == CampaignBlock::Base));

    let mut reordered = plan.clone();
    reordered.slots.swap(0, 1);
    assert!(verify_campaign_plan(&reordered).is_err());
    let mut shortened = plan.clone();
    shortened.slots.pop();
    assert!(verify_campaign_plan(&shortened).is_err());
    let mut dirty = plan.clone();
    dirty.runner.tracked_dirty = true;
    assert!(verify_campaign_plan(&dirty).is_err());
    let mut escaped = plan.clone();
    escaped.database_dir = PathBuf::from("/tmp/fixture");
    assert!(verify_campaign_plan(&escaped).is_err());

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn empty_state_is_partial_and_unknown_files_fail_closed() {
    let (plan, root) = fixture();
    let plan_sha = content_sha256(&canonical_bytes(&plan).unwrap());
    let state = load_campaign_state(&plan, &plan_sha).unwrap();
    verify_campaign_state(&plan, &plan_sha, &state).unwrap();
    assert!(state.complete.is_none());

    std::fs::write(
        plan.artifact_dir
            .join("phase0_slice2_unknown-deadbeef.json"),
        b"{}",
    )
    .unwrap();
    assert!(load_campaign_state(&plan, &plan_sha).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_published_plan_still_cannot_finalize_partial_evidence() {
    let (plan, root) = fixture();
    let identity = publish_new(&plan.artifact_dir, &plan).unwrap();
    assert!(rocksdb_spike_redb_baseline::finalize_campaign(&identity.path).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn campaign_surface_has_no_rocksdb_or_matrix_reduction_switch() {
    let source = std::fs::read_to_string(Path::new(
        "/bench/grax/spikes/rocksdb-spike/redb-baseline/src/campaign.rs",
    ))
    .unwrap();
    for prohibited in [
        "rocksdb::",
        "--force",
        "--waive",
        "--repetitions",
        "--edge-count",
        "--matrix-limit",
    ] {
        assert!(
            !source.contains(prohibited),
            "found prohibited {prohibited}"
        );
    }
}

#[test]
fn started_attempt_must_equal_its_exact_planned_slot() {
    let (plan, root) = fixture();
    let plan_id = publish_new(&plan.artifact_dir, &plan).unwrap();
    let mut started = valid_started(&plan, &plan_id);
    started.provenance.request.grouping_setting += 1;
    started.provenance_sha256 = content_sha256(&canonical_bytes(&started.provenance).unwrap());
    publish_new(&plan.artifact_dir, &started).unwrap();
    assert!(load_campaign_state(&plan, &plan_id.sha256).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn unresolved_receipt_is_validated_before_any_database_cleanup() {
    let (plan, root) = fixture();
    let plan_id = publish_new(&plan.artifact_dir, &plan).unwrap();
    let started = valid_started(&plan, &plan_id);
    std::fs::write(&started.database_path, b"must remain").unwrap();
    let started_id = publish_new(&plan.artifact_dir, &started).unwrap();
    let raw = RawAttempt::new(
        started.provenance.clone(),
        AttemptOutcome::Inconclusive {
            stage: FailureStage::UnknownCompletion,
            diagnostic: "fixture interruption".into(),
            rerun_required: true,
        },
    )
    .unwrap();
    let raw_id = publish_new(&plan.artifact_dir, &raw).unwrap();
    publish_new(
        &plan.artifact_dir,
        &WorkerReceipt {
            schema_version: 1,
            kind: WORKER_RECEIPT_KIND.into(),
            storage_engine: "not-redb".into(),
            campaign_plan_sha256: plan_id.sha256.clone(),
            started_sha256: started_id.sha256,
            raw_sha256: raw_id.sha256,
        },
    )
    .unwrap();

    assert!(load_campaign_state(&plan, &plan_id.sha256).is_err());
    assert_eq!(
        std::fs::read(&started.database_path).unwrap(),
        b"must remain"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn raw_with_same_attempt_id_but_different_provenance_is_orphaned() {
    let (plan, root) = fixture();
    let plan_id = publish_new(&plan.artifact_dir, &plan).unwrap();
    let started = valid_started(&plan, &plan_id);
    std::fs::write(&started.database_path, b"must remain").unwrap();
    publish_new(&plan.artifact_dir, &started).unwrap();
    let mut foreign = started.provenance.clone();
    foreign.order.actual_sequence = 2;
    let raw = RawAttempt::new(
        foreign,
        AttemptOutcome::Inconclusive {
            stage: FailureStage::UnknownCompletion,
            diagnostic: "foreign same-id record".into(),
            rerun_required: true,
        },
    )
    .unwrap();
    publish_new(&plan.artifact_dir, &raw).unwrap();

    assert!(load_campaign_state(&plan, &plan_id.sha256).is_err());
    assert_eq!(
        std::fs::read(&started.database_path).unwrap(),
        b"must remain"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn campaign_cli_help_is_closed_and_waivers_and_duplicates_are_rejected() {
    let binary = env!("CARGO_BIN_EXE_redb-baseline");
    for command in [
        "preflight",
        "campaign-init",
        "campaign-run",
        "campaign-status",
        "campaign-verify",
        "campaign-finalize",
    ] {
        let output = Command::new(binary)
            .args([command, "--help"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{command} --help failed");
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(!text.contains("waive"));
        assert!(!text.contains("force"));
    }

    for arguments in [
        vec!["campaign-run", "--plan", "p", "--plan", "q"],
        vec![
            "campaign-run",
            "--plan",
            "p",
            "--through-block",
            "base",
            "--through-block",
            "growth-1m",
        ],
        vec!["campaign-run", "--plan", "p", "--waive-preflight"],
        vec!["campaign-init", "--matrix-limit", "1"],
        vec!["campaign-unknown"],
    ] {
        let output = Command::new(binary).args(&arguments).output().unwrap();
        assert!(!output.status.success(), "accepted forbidden {arguments:?}");
    }
}
