use crate::artifact::{
    publish_new, read_verified_artifact, AdmissionDecision, AdmissionStatus, ArtifactIdentity,
    AttemptOutcome, CellSummary, MetricSummary, MetricValue, RawAttempt, SummarySample,
    ADMISSION_KIND, SUMMARY_KIND,
};
use crate::provenance::{
    is_sha256, runner_capture_sha256, validate_provenance, validate_resource, FILESYSTEM_UUID,
    HOST_COMPOSITE_SHA256, HOST_MANIFEST_ID,
};
use crate::{full_denominators, DURABILITY_IMMEDIATE, DURABILITY_NON_EQUIVALENT, STORAGE_ENGINE};
use rocksdb_spike_workload::{full_matrix_oracle, Manifest, PhysicalGroupingBuilder};
use std::cmp::Ordering;
use std::path::{Path, PathBuf};

pub fn admit_raw(path: &Path) -> Result<(AdmissionDecision, ArtifactIdentity), String> {
    let (raw, identity) = read_verified_artifact::<RawAttempt>(path)?;
    let mut rejected = Vec::new();
    let mut inconclusive = Vec::new();
    if raw.schema_version != 1
        || raw.kind != crate::artifact::RAW_KIND
        || raw.storage_engine != STORAGE_ENGINE
    {
        rejected.push("raw_identity".into());
    }
    if let Err(reasons) = validate_provenance(&raw.provenance) {
        rejected.extend(reasons);
    }
    match &raw.outcome {
        AttemptOutcome::Rejected { .. } => rejected.push("execution_rejected".into()),
        AttemptOutcome::Inconclusive { .. } => inconclusive.push("execution_inconclusive".into()),
        AttemptOutcome::Verified { run } => {
            validate_verified(&raw, run, &mut rejected, &mut inconclusive)?
        }
    }
    let (status, reason_codes, rerun_required) = if !rejected.is_empty() {
        (AdmissionStatus::Rejected, rejected, true)
    } else if !inconclusive.is_empty() {
        (AdmissionStatus::Inconclusive, inconclusive, true)
    } else {
        (AdmissionStatus::Accepted, Vec::new(), false)
    };
    Ok((
        AdmissionDecision {
            schema_version: 1,
            kind: ADMISSION_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            raw_sha256: identity.sha256.clone(),
            status,
            reason_codes,
            rerun_required,
        },
        identity,
    ))
}

fn validate_verified(
    raw: &RawAttempt,
    run: &crate::VerifiedRun,
    rejected: &mut Vec<String>,
    inconclusive: &mut Vec<String>,
) -> Result<(), String> {
    let manifest = Manifest::frozen();
    let oracle = full_matrix_oracle(&manifest)?;
    let Some(expected) = oracle
        .cells
        .iter()
        .find(|cell| cell.coordinate == run.coordinate)
    else {
        rejected.push("matrix_coordinate".into());
        return Ok(());
    };
    if run.storage_engine != STORAGE_ENGINE
        || run.redb_version != "4.2.0"
        || run.manifest_sha256 != raw.provenance.manifest_sha256
        || run.full_oracle_sha256 != raw.provenance.oracle_sha256
    {
        rejected.push("verified_run_identity".into());
    }
    if run.executed_edge_count != run.coordinate.total_edges
        || raw.provenance.request.edge_count != run.coordinate.total_edges
        || raw.provenance.request.payload != run.coordinate.payload
        || raw.provenance.request.sync != run.coordinate.sync
        || raw.provenance.request.growth_edges != run.coordinate.growth_edges
        || raw.provenance.request.regime != run.coordinate.regime
        || raw.provenance.request.grouping_setting != run.coordinate.grouping_setting
        || raw.provenance.request.device_name != raw.provenance.host.device_name
        || !raw.provenance.request.database_path.starts_with("/bench")
    {
        rejected.push("full_cell_coordinate".into());
    }
    let expected_denominators = full_denominators(&expected.denominators);
    if run.expected_denominators != expected_denominators
        || run.observed_denominators != expected_denominators
        || run.endpoint_reads != expected_denominators.endpoint_read_count
    {
        rejected.push("logical_denominators".into());
    }
    if run.expected_graph_sha256 != expected.expected_graph_state.graph_sha256
        || run.observed_graph_sha256 != run.expected_graph_sha256
    {
        rejected.push("graph_state".into());
    }
    let cell = run.coordinate.cell_spec(run.coordinate.total_edges)?;
    let mut grouping = PhysicalGroupingBuilder::for_cell(&cell)?;
    let mut remaining = run.coordinate.total_edges;
    while remaining > 0 {
        let group = remaining.min(run.coordinate.grouping_setting);
        grouping.observe_group(group)?;
        remaining -= group;
    }
    let expected_physical = run
        .expected_denominators
        .expected_physical_commit_count
        .map(|count| grouping.finish(count))
        .transpose()?;
    if expected_physical.as_ref() != Some(&run.physical_commits) {
        rejected.push("physical_commit_identity".into());
    }
    let durability = if run.coordinate.sync {
        DURABILITY_IMMEDIATE
    } else {
        DURABILITY_NON_EQUIVALENT
    };
    if run.durability != durability {
        rejected.push("durability_mapping".into());
    }
    if raw.provenance.resources.redb_cache_bytes != raw.provenance.request.cache_bytes
        || run.measurements.scope.schema_version != 1
        || run.measurements.scope.storage_engine != STORAGE_ENGINE
        || run.measurements.scope.redb_version != "4.2.0"
        || run.measurements.scope.result_purpose != "unadmitted_whole_edge_run"
        || run.measurements.sustained_edge_rate.committed_edges
            != run.observed_denominators.committed_edge_count
        || run.measurements.commit_latency.sample_count
            != run.physical_commits.observed_physical_commit_count
        || run.measurements.commit_latency.config.unit != "nanoseconds"
        || run.measurements.commit_latency.config.highest_trackable_ns != 3_600_000_000_000
        || run
            .measurements
            .commit_latency
            .config
            .sub_buckets_per_power_of_two
            != 16
        || !run
            .measurements
            .sustained_edge_rate
            .edges_per_second
            .is_finite()
        || run.measurements.sustained_edge_rate.elapsed_ns == 0
        || Some(run.measurements.sustained_edge_rate.edges_per_second)
            != crate::artifact::stable_json_f64(
                run.measurements.sustained_edge_rate.committed_edges as f64 * 1_000_000_000f64
                    / run.measurements.sustained_edge_rate.elapsed_ns as f64,
            )
            .ok()
    {
        rejected.push("measurement_contract".into());
    }
    let latency = &run.measurements.commit_latency;
    if !valid_latency_distribution(latency) {
        rejected.push("latency_distribution".into());
    }
    let counters = &run.measurements.counters;
    let process_delta = counters
        .after
        .process_write_bytes
        .checked_sub(counters.before.process_write_bytes);
    let device_delta = counters
        .after
        .device_write_bytes
        .checked_sub(counters.before.device_write_bytes);
    let storage_delta = counters
        .after
        .database_file_bytes
        .checked_sub(counters.before.database_file_bytes);
    let before_device_bytes = counters
        .before
        .device_sectors_written
        .checked_mul(run.measurements.counter_source.sector_bytes);
    let after_device_bytes = counters
        .after
        .device_sectors_written
        .checked_mul(run.measurements.counter_source.sector_bytes);
    if process_delta != Some(counters.process_write_bytes)
        || device_delta != Some(counters.device_write_bytes)
        || storage_delta != Some(counters.database_storage_delta_bytes)
        || before_device_bytes != Some(counters.before.device_write_bytes)
        || after_device_bytes != Some(counters.after.device_write_bytes)
        || run.measurements.counter_source.device_name != raw.provenance.host.device_name
        || run.measurements.counter_source.major != raw.provenance.host.device_major
        || run.measurements.counter_source.minor != raw.provenance.host.device_minor
        || run.measurements.counter_source.process_path != "/proc/self/io"
        || run.measurements.counter_source.diskstats_path != "/proc/diskstats"
        || run.measurements.counter_source.sector_bytes != 512
        || run.measurements.counter_source.scope != "whole_device_may_include_unrelated_writes"
    {
        rejected.push("physical_counters".into());
    }
    if counters.database_storage_delta_bytes == 0 {
        inconclusive.push("zero_storage_amplification_denominator".into());
    } else if !valid_ratio(
        &run.measurements.process_write_amplification,
        counters.process_write_bytes,
        counters.database_storage_delta_bytes,
    ) || !valid_ratio(
        &run.measurements.device_write_amplification,
        counters.device_write_bytes,
        counters.database_storage_delta_bytes,
    ) {
        rejected.push("amplification_arithmetic".into());
    }
    if raw.provenance.order.repetition == 0
        || raw.provenance.order.planned_block == 0
        || raw.provenance.order.planned_position == 0
        || raw.provenance.order.actual_sequence == 0
        || raw.provenance.order.schedule_version != 1
    {
        rejected.push("execution_order".into());
    }
    if raw.provenance.host.captured_utc_unix_seconds > run.measurements.started_utc.unix_seconds
        || raw.provenance.cold_cache.finished_utc_unix_seconds
            > run.measurements.started_utc.unix_seconds
        || raw.provenance.captured_before_execution_utc_unix_seconds
            > run.measurements.started_utc.unix_seconds
        || run.measurements.started_utc.unix_seconds > run.measurements.finished_utc.unix_seconds
        || run.measurements.started_utc.subsecond_nanos >= 1_000_000_000
        || run.measurements.finished_utc.subsecond_nanos >= 1_000_000_000
    {
        rejected.push("measurement_time_chain".into());
    }
    Ok(())
}

fn valid_latency_distribution(value: &crate::CommitLatencyDistribution) -> bool {
    if value.config.quantile_method != "upper_bound_of_bucket"
        || value.sample_count == 0
        || value.buckets.is_empty()
        || value.exact_min_ns > value.exact_max_ns
        || value.exact_max_ns > value.config.highest_trackable_ns
        || value.buckets.iter().any(|bucket| bucket.count == 0)
        || !value
            .buckets
            .windows(2)
            .all(|pair| pair[0].upper_bound_ns < pair[1].upper_bound_ns)
    {
        return false;
    }
    let Some(count) = value
        .buckets
        .iter()
        .try_fold(0u64, |sum, bucket| sum.checked_add(bucket.count))
    else {
        return false;
    };
    if count != value.sample_count {
        return false;
    }
    let mut minimum_sum = 0u128;
    let mut maximum_sum = 0u128;
    for bucket in &value.buckets {
        let Some(lower) = crate::measurement::bucket_lower(bucket.upper_bound_ns) else {
            return false;
        };
        minimum_sum = match minimum_sum.checked_add(u128::from(lower) * u128::from(bucket.count)) {
            Some(sum) => sum,
            None => return false,
        };
        maximum_sum = match maximum_sum
            .checked_add(u128::from(bucket.upper_bound_ns) * u128::from(bucket.count))
        {
            Some(sum) => sum,
            None => return false,
        };
    }
    let first_upper = value.buckets[0].upper_bound_ns;
    let last = value.buckets.last().expect("nonempty checked");
    if crate::measurement::bucket_upper(value.exact_min_ns) != first_upper
        || crate::measurement::bucket_upper(value.exact_max_ns) != last.upper_bound_ns
        || value.exact_sum_ns < minimum_sum
        || value.exact_sum_ns > maximum_sum
        || value.exact_sum_ns < u128::from(value.exact_min_ns) * u128::from(count)
        || value.exact_sum_ns > u128::from(value.exact_max_ns) * u128::from(count)
    {
        return false;
    }
    let quantile = |percent: u64| {
        let rank = (count.saturating_mul(percent).saturating_add(99)) / 100;
        let mut cumulative = 0u64;
        value.buckets.iter().find_map(|bucket| {
            cumulative = cumulative.saturating_add(bucket.count);
            (cumulative >= rank).then_some(bucket.upper_bound_ns)
        })
    };
    quantile(50) == Some(value.p50_upper_bound_ns)
        && quantile(95) == Some(value.p95_upper_bound_ns)
        && quantile(99) == Some(value.p99_upper_bound_ns)
}

fn valid_ratio(value: &crate::AmplificationRatio, numerator: u64, denominator: u64) -> bool {
    value.numerator_bytes == numerator
        && value.denominator_database_storage_delta_bytes == denominator
        && value.unavailable_reason.is_none()
        && value.ratio
            == crate::artifact::stable_json_f64(numerator as f64 / denominator as f64).ok()
}

pub fn publish_admission(output_dir: &Path, raw_path: &Path) -> Result<ArtifactIdentity, String> {
    let (decision, _) = admit_raw(raw_path)?;
    publish_new(output_dir, &decision)
}

pub fn build_cell_summary(pairs: &[(PathBuf, PathBuf)]) -> Result<CellSummary, String> {
    if pairs.len() < 3 {
        return Err("cell summary requires at least three accepted repetitions".into());
    }
    let mut records = Vec::new();
    for (raw_path, decision_path) in pairs {
        let (raw, raw_identity) = read_verified_artifact::<RawAttempt>(raw_path)?;
        let (decision, decision_identity) =
            read_verified_artifact::<AdmissionDecision>(decision_path)?;
        let (recomputed, _) = admit_raw(raw_path)?;
        if decision != recomputed
            || decision.status != AdmissionStatus::Accepted
            || decision.raw_sha256 != raw_identity.sha256
        {
            return Err("summary reference is stale, changed, or non-accepted".into());
        }
        let AttemptOutcome::Verified { run } = &raw.outcome else {
            return Err("accepted decision references a non-verified attempt".into());
        };
        let run = run.clone();
        records.push((raw, raw_identity, decision_identity, run));
    }
    records.sort_by_key(|(raw, _, _, _)| raw.provenance.order.repetition);
    for (index, (raw, _, _, _)) in records.iter().enumerate() {
        if raw.provenance.order.repetition != u32::try_from(index + 1).unwrap() {
            return Err("summary repetitions must be distinct and contiguous from one".into());
        }
    }
    let first = &records[0];
    for record in &records[1..] {
        if record.3.coordinate != first.3.coordinate
            || record.0.provenance.manifest_sha256 != first.0.provenance.manifest_sha256
            || record.0.provenance.schema_identity != first.0.provenance.schema_identity
            || record.0.provenance.layout_identity != first.0.provenance.layout_identity
            || record.0.provenance.writer_identity != first.0.provenance.writer_identity
            || record.0.provenance.coalescer_identity != first.0.provenance.coalescer_identity
            || record.0.provenance.baseline_label != first.0.provenance.baseline_label
            || record.0.provenance.host.host_manifest_id != first.0.provenance.host.host_manifest_id
            || record.0.provenance.host.composite_sha256 != first.0.provenance.host.composite_sha256
            || record.0.provenance.host.filesystem_uuid != first.0.provenance.host.filesystem_uuid
            || record.0.provenance.resources != first.0.provenance.resources
            || record.0.provenance.cold_cache.method != first.0.provenance.cold_cache.method
            || record.0.provenance.runner != first.0.provenance.runner
            || record.3.durability != first.3.durability
            || record.3.observed_denominators != first.3.observed_denominators
        {
            return Err("summary attempts do not share one exact cell and arm identity".into());
        }
    }
    let samples = records
        .iter()
        .map(|(raw, raw_id, decision_id, run)| SummarySample {
            repetition: raw.provenance.order.repetition,
            planned_block: raw.provenance.order.planned_block,
            planned_position: raw.provenance.order.planned_position,
            actual_sequence: raw.provenance.order.actual_sequence,
            raw_sha256: raw_id.sha256.clone(),
            admission_sha256: decision_id.sha256.clone(),
            sustained_edges_per_second: run.measurements.sustained_edge_rate.edges_per_second,
            commit_p50_ns: run.measurements.commit_latency.p50_upper_bound_ns,
            commit_p95_ns: run.measurements.commit_latency.p95_upper_bound_ns,
            commit_p99_ns: run.measurements.commit_latency.p99_upper_bound_ns,
            commit_max_ns: run.measurements.commit_latency.exact_max_ns,
            process_write_bytes: run.measurements.counters.process_write_bytes,
            device_write_bytes: run.measurements.counters.device_write_bytes,
            database_storage_delta_bytes: run.measurements.counters.database_storage_delta_bytes,
            process_write_amplification: run
                .measurements
                .process_write_amplification
                .ratio
                .expect("accepted runs have an amplification ratio"),
            device_write_amplification: run
                .measurements
                .device_write_amplification
                .ratio
                .expect("accepted runs have an amplification ratio"),
        })
        .collect::<Vec<_>>();
    let metrics = vec![
        summarize_float(
            "sustained_edges_per_second",
            samples
                .iter()
                .map(|sample| sample.sustained_edges_per_second)
                .collect(),
        )?,
        summarize_integer(
            "commit_p50_ns",
            samples.iter().map(|sample| sample.commit_p50_ns).collect(),
        )?,
        summarize_integer(
            "commit_p95_ns",
            samples.iter().map(|sample| sample.commit_p95_ns).collect(),
        )?,
        summarize_integer(
            "commit_p99_ns",
            samples.iter().map(|sample| sample.commit_p99_ns).collect(),
        )?,
        summarize_integer(
            "commit_max_ns",
            samples.iter().map(|sample| sample.commit_max_ns).collect(),
        )?,
        summarize_integer(
            "process_write_bytes",
            samples
                .iter()
                .map(|sample| sample.process_write_bytes)
                .collect(),
        )?,
        summarize_integer(
            "device_write_bytes",
            samples
                .iter()
                .map(|sample| sample.device_write_bytes)
                .collect(),
        )?,
        summarize_integer(
            "database_storage_delta_bytes",
            samples
                .iter()
                .map(|sample| sample.database_storage_delta_bytes)
                .collect(),
        )?,
        summarize_float(
            "process_write_amplification",
            samples
                .iter()
                .map(|sample| sample.process_write_amplification)
                .collect(),
        )?,
        summarize_float(
            "device_write_amplification",
            samples
                .iter()
                .map(|sample| sample.device_write_amplification)
                .collect(),
        )?,
    ];
    Ok(CellSummary {
        schema_version: 1,
        kind: SUMMARY_KIND.into(),
        storage_engine: STORAGE_ENGINE.into(),
        coordinate: first.3.coordinate.clone(),
        manifest_sha256: first.0.provenance.manifest_sha256.clone(),
        schema_identity: first.0.provenance.schema_identity.clone(),
        layout_identity: first.0.provenance.layout_identity.clone(),
        writer_identity: first.0.provenance.writer_identity.clone(),
        coalescer_identity: first.0.provenance.coalescer_identity.clone(),
        baseline_label: first.0.provenance.baseline_label.clone(),
        durability: first.3.durability.clone(),
        host_manifest_id: first.0.provenance.host.host_manifest_id.clone(),
        host_composite_sha256: first.0.provenance.host.composite_sha256.clone(),
        filesystem_uuid: first.0.provenance.host.filesystem_uuid.clone(),
        resources: first.0.provenance.resources.clone(),
        cold_cache_method: first.0.provenance.cold_cache.method.clone(),
        runner: first.0.provenance.runner.clone(),
        denominators: first.3.observed_denominators.clone(),
        samples,
        metrics,
    })
}

fn summarize_float(name: &str, mut values: Vec<f64>) -> Result<MetricSummary, String> {
    if values.iter().any(|value| !value.is_finite()) {
        return Err(format!("metric {name} contains a nonfinite sample"));
    }
    values.sort_by(|left, right| left.partial_cmp(right).unwrap_or(Ordering::Equal));
    let len = values.len();
    let median = crate::artifact::stable_json_f64(if len % 2 == 1 {
        values[len / 2]
    } else {
        (values[len / 2 - 1] + values[len / 2]) / 2.0
    })?;
    let minimum = values[0];
    let maximum = values[len - 1];
    Ok(MetricSummary {
        metric: name.into(),
        sample_count: u32::try_from(len).map_err(|_| "sample count exceeds u32".to_string())?,
        median: MetricValue::FiniteF64 { value: median },
        minimum: MetricValue::FiniteF64 { value: minimum },
        maximum: MetricValue::FiniteF64 { value: maximum },
        spread: MetricValue::FiniteF64 {
            value: crate::artifact::stable_json_f64(maximum - minimum)?,
        },
    })
}

fn summarize_integer(name: &str, mut values: Vec<u64>) -> Result<MetricSummary, String> {
    values.sort_unstable();
    let len = values.len();
    let rational = |numerator: u128, denominator: u8| MetricValue::ExactRational {
        numerator_decimal: numerator.to_string(),
        denominator,
    };
    let median = if len % 2 == 1 {
        rational(u128::from(values[len / 2]), 1)
    } else {
        rational(
            u128::from(values[len / 2 - 1]) + u128::from(values[len / 2]),
            2,
        )
    };
    let minimum = values[0];
    let maximum = values[len - 1];
    Ok(MetricSummary {
        metric: name.into(),
        sample_count: u32::try_from(len).map_err(|_| "sample count exceeds u32".to_string())?,
        median,
        minimum: rational(u128::from(minimum), 1),
        maximum: rational(u128::from(maximum), 1),
        spread: rational(u128::from(maximum - minimum), 1),
    })
}

pub fn publish_summary(
    output_dir: &Path,
    pairs: &[(PathBuf, PathBuf)],
) -> Result<ArtifactIdentity, String> {
    publish_new(output_dir, &build_cell_summary(pairs)?)
}

pub fn verify_summary(path: &Path, pairs: &[(PathBuf, PathBuf)]) -> Result<(), String> {
    let (observed, _) = read_verified_artifact::<CellSummary>(path)?;
    let expected = build_cell_summary(pairs)?;
    if observed != expected {
        return Err("cell summary does not equal recomputed immutable inputs".into());
    }
    Ok(())
}

pub fn validate_summary_document(value: &CellSummary) -> Result<(), String> {
    let manifest = Manifest::frozen();
    let oracle = full_matrix_oracle(&manifest)?;
    let expected = oracle
        .cells
        .iter()
        .find(|cell| cell.coordinate == value.coordinate)
        .ok_or_else(|| "summary coordinate is not in the frozen matrix".to_string())?;
    let expected_denominators = full_denominators(&expected.denominators);
    let expected_durability = if value.coordinate.sync {
        DURABILITY_IMMEDIATE
    } else {
        DURABILITY_NON_EQUIVALENT
    };
    if value.schema_version != 1
        || value.kind != SUMMARY_KIND
        || value.storage_engine != STORAGE_ENGINE
        || value.manifest_sha256 != rocksdb_spike_workload::manifest_digest(&manifest)?
        || value.schema_identity != "grax-production-schema-24-tables-v2"
        || value.layout_identity != "rd-013-existing-layout-record-codec-degree-stat-index"
        || value.writer_identity != "single-redb-writer"
        || value.coalescer_identity != "adr-087-bounded-shared-transaction-only"
        || value.baseline_label != "engine-only"
        || value.durability != expected_durability
        || value.host_manifest_id != HOST_MANIFEST_ID
        || value.host_composite_sha256 != HOST_COMPOSITE_SHA256
        || value.filesystem_uuid != FILESYSTEM_UUID
        || validate_resource(&value.resources).is_err()
        || value.cold_cache_method != "linux_drop_caches_v1"
        || value.denominators != expected_denominators
        || value.runner.package != "rocksdb-spike-redb-baseline"
        || value.runner.repository_path != "/bench/grax"
        || value.runner.redb_version != "4.2.0"
        || !value.runner.redb_features.is_empty()
        || value.runner.tracked_dirty
        || value.runner.producing_revision.len() != 40
        || !value
            .runner
            .producing_revision
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        || !is_sha256(&value.runner.binary_sha256)
        || !is_sha256(&value.runner.source_sha256)
        || runner_capture_sha256(&value.runner).ok().as_deref()
            != Some(value.runner.capture_sha256.as_str())
    {
        return Err("summary frozen identity or denominator drifted".into());
    }
    if value.samples.len() < 3 {
        return Err("summary has fewer than three repetitions".into());
    }
    for (index, sample) in value.samples.iter().enumerate() {
        if sample.repetition != u32::try_from(index + 1).unwrap_or(u32::MAX)
            || sample.planned_block == 0
            || sample.planned_position == 0
            || sample.actual_sequence == 0
            || !is_sha256(&sample.raw_sha256)
            || !is_sha256(&sample.admission_sha256)
            || !sample.sustained_edges_per_second.is_finite()
            || !sample.process_write_amplification.is_finite()
            || !sample.device_write_amplification.is_finite()
            || sample.process_write_amplification < 0.0
            || sample.device_write_amplification < 0.0
        {
            return Err("summary sample identity/order/value is invalid".into());
        }
    }
    let mut actual_sequences = value
        .samples
        .iter()
        .map(|sample| sample.actual_sequence)
        .collect::<Vec<_>>();
    actual_sequences.sort_unstable();
    actual_sequences.dedup();
    if actual_sequences.len() != value.samples.len() {
        return Err("summary actual execution sequence is duplicated".into());
    }
    let expected_metrics = vec![
        summarize_float(
            "sustained_edges_per_second",
            value
                .samples
                .iter()
                .map(|sample| sample.sustained_edges_per_second)
                .collect(),
        )?,
        summarize_integer(
            "commit_p50_ns",
            value
                .samples
                .iter()
                .map(|sample| sample.commit_p50_ns)
                .collect(),
        )?,
        summarize_integer(
            "commit_p95_ns",
            value
                .samples
                .iter()
                .map(|sample| sample.commit_p95_ns)
                .collect(),
        )?,
        summarize_integer(
            "commit_p99_ns",
            value
                .samples
                .iter()
                .map(|sample| sample.commit_p99_ns)
                .collect(),
        )?,
        summarize_integer(
            "commit_max_ns",
            value
                .samples
                .iter()
                .map(|sample| sample.commit_max_ns)
                .collect(),
        )?,
        summarize_integer(
            "process_write_bytes",
            value
                .samples
                .iter()
                .map(|sample| sample.process_write_bytes)
                .collect(),
        )?,
        summarize_integer(
            "device_write_bytes",
            value
                .samples
                .iter()
                .map(|sample| sample.device_write_bytes)
                .collect(),
        )?,
        summarize_integer(
            "database_storage_delta_bytes",
            value
                .samples
                .iter()
                .map(|sample| sample.database_storage_delta_bytes)
                .collect(),
        )?,
        summarize_float(
            "process_write_amplification",
            value
                .samples
                .iter()
                .map(|sample| sample.process_write_amplification)
                .collect(),
        )?,
        summarize_float(
            "device_write_amplification",
            value
                .samples
                .iter()
                .map(|sample| sample.device_write_amplification)
                .collect(),
        )?,
    ];
    if value.metrics != expected_metrics {
        return Err("summary metric set or statistics do not recompute".into());
    }
    Ok(())
}

pub fn validate_digest_shape(value: &str) -> bool {
    is_sha256(value)
}
