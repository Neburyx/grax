use crate::artifact::{
    publish_new, read_verified_artifact, ArtifactIdentity, CellSummary, PUBLICATION_KIND,
};
use crate::comparison::AttributionArm;
use crate::provenance::is_sha256;
use crate::provenance::RunnerIdentity;
use rocksdb_spike_workload::{manifest_digest, matrix_cells, Manifest, MatrixCell};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultPurpose {
    EngineOnlyBaseline,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineLimitations {
    pub sync_false_durability: String,
    pub device_counter_scope: String,
    pub direct_comparison_requirement: String,
    pub missing_historical_weight: String,
    pub decision_scope: String,
}

impl BaselineLimitations {
    pub fn required() -> Self {
        Self {
            sync_false_durability: "not_durability_equivalent".into(),
            device_counter_scope: "whole_device_may_include_unrelated_writes".into(),
            direct_comparison_requirement:
                "same_qualified_utc_day_and_alternating_adjacent_engine_order".into(),
            missing_historical_weight: "zero_decision_weight".into(),
            decision_scope: "baseline_evidence_not_g0_readiness_or_migration_safety".into(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineCellReference {
    pub coordinate: MatrixCell,
    pub summary_sha256: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BaselinePublication {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub result_purpose: ResultPurpose,
    pub manifest_sha256: String,
    pub oracle_sha256: String,
    pub schema_identity: String,
    pub arm: AttributionArm,
    pub runner: RunnerIdentity,
    pub limitations: BaselineLimitations,
    pub cells: Vec<BaselineCellReference>,
}

pub fn build_baseline_publication(
    summary_paths: &[PathBuf],
) -> Result<BaselinePublication, String> {
    let manifest = Manifest::frozen();
    let coordinates = matrix_cells(&manifest)?;
    if summary_paths.len() != coordinates.len() {
        return Err(format!(
            "baseline publication requires exactly {} summaries",
            coordinates.len()
        ));
    }
    let mut summaries = BTreeMap::new();
    let mut runner = None;
    for path in summary_paths {
        let (summary, identity) = read_verified_artifact::<CellSummary>(path)?;
        crate::admission::validate_summary_document(&summary)?;
        if let Some(expected_runner) = &runner {
            if expected_runner != &summary.runner {
                return Err("baseline publication summaries have runner identity drift".into());
            }
        } else {
            runner = Some(summary.runner.clone());
        }
        if summaries
            .insert(summary.coordinate.clone(), identity.sha256)
            .is_some()
        {
            return Err("baseline publication contains a duplicate coordinate".into());
        }
    }
    let cells = coordinates
        .into_iter()
        .map(|coordinate| {
            let summary_sha256 = summaries
                .remove(&coordinate)
                .ok_or_else(|| "baseline publication is missing a frozen coordinate".to_string())?;
            Ok(BaselineCellReference {
                coordinate,
                summary_sha256,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    if !summaries.is_empty() {
        return Err("baseline publication contains an extra coordinate".into());
    }
    let publication = BaselinePublication {
        schema_version: 1,
        kind: PUBLICATION_KIND.into(),
        storage_engine: "redb".into(),
        result_purpose: ResultPurpose::EngineOnlyBaseline,
        manifest_sha256: manifest_digest(&manifest)?,
        oracle_sha256: rocksdb_spike_workload::FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
        schema_identity: "grax-production-schema-24-tables-v2".into(),
        arm: AttributionArm::engine_only(),
        runner: runner.ok_or_else(|| "baseline publication has no runner identity".to_string())?,
        limitations: BaselineLimitations::required(),
        cells,
    };
    validate_baseline_publication(&publication)?;
    Ok(publication)
}

pub fn validate_baseline_publication(value: &BaselinePublication) -> Result<(), String> {
    let manifest = Manifest::frozen();
    let coordinates = matrix_cells(&manifest)?;
    if value.schema_version != 1
        || value.kind != PUBLICATION_KIND
        || value.storage_engine != "redb"
        || value.result_purpose != ResultPurpose::EngineOnlyBaseline
        || value.manifest_sha256 != manifest_digest(&manifest)?
        || value.oracle_sha256 != rocksdb_spike_workload::FROZEN_FULL_MATRIX_ORACLE_SHA256
        || value.schema_identity != "grax-production-schema-24-tables-v2"
        || value.arm != AttributionArm::engine_only()
        || value.runner.package != "rocksdb-spike-redb-baseline"
        || value.runner.repository_path != "/bench/grax"
        || value.runner.redb_version != "4.2.0"
        || value.runner.tracked_dirty
        || value.runner.producing_revision.len() != 40
        || !value
            .runner
            .producing_revision
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        || !value.runner.redb_features.is_empty()
        || !is_sha256(&value.runner.binary_sha256)
        || !is_sha256(&value.runner.source_sha256)
        || crate::provenance::runner_capture_sha256(&value.runner)
            .ok()
            .as_deref()
            != Some(value.runner.capture_sha256.as_str())
        || value.limitations != BaselineLimitations::required()
        || value.cells.len() != coordinates.len()
    {
        return Err(
            "baseline publication identity, purpose, limitations, or census is invalid".into(),
        );
    }
    for (observed, expected) in value.cells.iter().zip(coordinates) {
        if observed.coordinate != expected || !is_sha256(&observed.summary_sha256) {
            return Err("baseline publication cell order, coordinate, or digest is invalid".into());
        }
    }
    Ok(())
}

pub fn publish_baseline(
    output_dir: &Path,
    summary_paths: &[PathBuf],
) -> Result<ArtifactIdentity, String> {
    publish_new(output_dir, &build_baseline_publication(summary_paths)?)
}

pub fn verify_baseline_publication(
    artifact_path: &Path,
    summary_paths: &[PathBuf],
) -> Result<(), String> {
    let (observed, _) = read_verified_artifact::<BaselinePublication>(artifact_path)?;
    validate_baseline_publication(&observed)?;
    let expected = build_baseline_publication(summary_paths)?;
    if observed != expected {
        return Err("baseline publication does not equal its immutable summary inputs".into());
    }
    Ok(())
}
