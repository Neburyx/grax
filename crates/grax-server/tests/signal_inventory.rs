//! What an operator can watch the server by, pinned: every metric with its type, every member of
//! the health answer and every field of the host's start and end lines, and which of them carries
//! each thing that has to be watchable under load and failure. What has no source is named as a
//! gap. A name added, removed, renamed or retyped fails here until it is recorded.
//!
//! The pins hold the server to what is recorded; they do not promise a name across releases.
//!
//! Each is read from the real artifact: a scrape, the compiled protobuf descriptor, a `/health`
//! answer and the binary's standard error.
#![cfg(unix)]

#[path = "support/stop.rs"]
mod stop;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::Request;
use grax::Database;
use grax_server::{router, ExecutionService, ServerConfig, GRPC_FILE_DESCRIPTOR_SET};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use prost::Message as _;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FileDescriptorSet};
use serde_json::Value;
use tower::ServiceExt as _;

/// Every metric a scrape names, with its type.
const METRICS: &str = "
    gauge: store_background_errors store_compaction_pending_bytes store_compactions_running
    store_disk_free_bytes store_engine_info store_entries_estimate store_flushes_running
    store_health_state store_held_table_bytes store_index_cleanup_backlog_entries
    store_index_cleanup_backlog_generations store_index_generations store_index_jobs
    store_index_unreadable_rows store_level0_files_largest_keyspace store_level_files
    store_live_data_bytes_estimate store_live_table_bytes store_memory_bound_bytes
    store_memory_bound_reads store_memory_ceiling_bytes store_memory_class_info
    store_memory_governed_bytes store_memory_governed_peak_bytes store_memory_peak_bytes
    store_memory_pressure store_memory_pressure_raised store_memory_sampled_high_water_bytes
    store_memory_used_bytes store_memtable_active_bytes store_memtable_retained_bytes
    store_memtable_unflushed_bytes store_metric_partial store_metric_unavailable
    store_observed_storage_health store_oldest_read_age_seconds store_oldest_snapshot_age_seconds
    store_oldest_snapshot_timestamp_seconds store_open_reads store_open_reads_max
    store_operator_in_progress store_operator_last_duration_seconds store_physical_bytes
    store_process_resident_bytes store_process_resident_peak_bytes store_query_extra_threads_in_use
    store_query_reserved_bytes
    store_query_reserved_peak_bytes store_readiness store_readiness_generation
    store_readiness_hold_condition_observed store_readiness_hold_remaining_seconds
    store_readiness_reason store_reclaimable_bytes_estimate store_recovery_log_bytes_before_open
    store_recovery_open_seconds store_resident_over_memory_ceiling store_sample_age_seconds
    store_scheduler_backoff_at_ceiling store_scheduler_consecutive_failures
    store_scheduler_failing_subjects store_scheduler_failures_truncated store_scheduler_state
    store_scheduler_tick_ended_by store_service_state store_signal_unimplemented store_snapshots
    store_sst_count store_stored_bytes store_wal_bytes store_write_delay_rate_bytes_per_second
    store_write_stopped
    counter: store_keyspace_flushes_total store_log_records_dropped_total
    store_log_write_failures_total
    store_query_splits_without_threads_total
    store_operator_requests_total store_operator_started_total
    store_scheduler_idle_waits_total store_scheduler_segments_started_total
    store_write_stalls_total
";

/// Every member of the health answer, with its protobuf type. The capability advertisement is one
/// member: what it lists is not a signal.
const HEALTH: &[&str] = &[
    "format_version uint32",
    "state ServiceState",
    "active_reads uint64",
    "active_writes uint64",
    "read_queue_depth uint64",
    "reserved_bytes uint64",
    "scheduler_id uint64",
    "config_fingerprint uint64",
    "capabilities CapabilityAdvertisement",
    "storage_engine string",
    "schema_version uint32",
    "build_version string",
    "storage_health StorageHealth",
    "storage_health.state StorageHealthState",
    "storage_health.observed_state StorageHealthState",
    "storage_health.observed_age_ms uint64",
    "storage_health.background_errors uint64",
    "memory_pressure MemoryPressure",
    "readiness Readiness",
    "reasons repeated ReadinessReason",
    "generation uint64",
    "holds repeated ReadinessHold",
    "holds.reason ReadinessReason",
    "holds.condition_observed ConditionObserved",
    "holds.remaining_ms uint64",
];

/// Every field of the host's lines for a start, a refused start and an end: `number` for one that
/// is always a count, `id` for a hexadecimal one, `word` for the rest.
const LOG_FIELDS: &[&str] = &[
    "startup_report.engine_identity word",
    "startup_report.run_id id",
    "startup_report.database word",
    "startup_report.config_schema number",
    "startup_report.config_digest id",
    "startup_report.http word",
    "startup_report.grpc word",
    "startup_report.health word",
    "startup_report.open_report word",
    "startup_report.open_elapsed_ms number",
    "startup_report.open_elapsed_check word",
    "startup_report.log_bytes_before_open number",
    "startup_report.log_bytes_check word",
    "startup_report.replay_volume word",
    "startup_report.disk_headroom_bytes number",
    "failed.engine_identity word",
    "failed.exit word",
    "failed.detail word",
    "failed.error word",
    "failed.source word",
    "failed.health word",
    "exit.engine_identity word",
    "exit.exit word",
    "exit.result word",
    "exit.release word",
];

/// What has to be watchable, and what carries it: a metric series as a scrape writes it, a family
/// which has no series while there is nothing to say (`family:`), a health member (`health:`), a
/// field of a host line (`log:`), or a gap (`gap:`).
const NEEDS: &[(&str, &[&str])] = &[
    (
        "compaction backlog",
        &[
            "store_compaction_pending_bytes",
            "store_compactions_running",
            "store_level_files{level=\"0\"}",
            "store_level0_files_largest_keyspace",
            "gap:compaction_work_memory",
        ],
    ),
    (
        "flushes",
        &[
            "store_flushes_running",
            "store_keyspace_flushes_total",
            "gap:recovery_flush_count",
        ],
    ),
    (
        "write stalls",
        &[
            "store_write_stopped",
            "store_write_delay_rate_bytes_per_second",
            "store_write_stalls_total{kind=\"delay\"}",
            "store_write_stalls_total{kind=\"stop\"}",
        ],
    ),
    (
        "background failures",
        &[
            "store_background_errors",
            "health:storage_health.background_errors",
            "health:storage_health.observed_state",
            "health:storage_health.observed_age_ms",
            "store_observed_storage_health{state=\"healthy\"}",
            "store_observed_storage_health{state=\"stalled\"}",
            "store_observed_storage_health{state=\"unknown\"}",
            "store_observed_storage_health{state=\"write_unavailable\"}",
            "store_observed_storage_health{state=\"failed\"}",
            "store_scheduler_state{state=\"running\"}",
            "store_scheduler_state{state=\"shutdown_requested\"}",
            "store_scheduler_state{state=\"stopped\"}",
            "store_scheduler_state{state=\"panicked\"}",
            "store_scheduler_consecutive_failures",
            "store_scheduler_backoff_at_ceiling",
            "family:store_scheduler_failing_subjects",
            "family:store_scheduler_tick_ended_by",
        ],
    ),
    (
        "cache and write-buffer pressure",
        &[
            "store_memory_pressure_raised{bound=\"governed\"}",
            "store_memory_pressure_raised{bound=\"write_buffers\"}",
            "store_memory_pressure_raised{bound=\"cache\"}",
            "store_memory_pressure_raised{bound=\"pinned\"}",
            "store_memory_used_bytes{class=\"shared_cache\"}",
            "store_memory_used_bytes{class=\"write_buffers\"}",
            "store_memory_used_bytes{class=\"pinned_cache_pressure\"}",
            "store_memtable_active_bytes",
            "store_memtable_unflushed_bytes",
            "store_memtable_retained_bytes",
            "gap:pinned_bytes_outside_shared_cache",
        ],
    ),
    (
        "transient pressure",
        &[
            "store_memory_pressure{state=\"clear\"}",
            "store_memory_pressure{state=\"pressured\"}",
            "store_memory_pressure{state=\"unknown\"}",
            "store_readiness_reason{reason=\"memory_pressure\"}",
            "store_readiness_reason{reason=\"stalled\"}",
            "family:store_readiness_hold_condition_observed",
            "family:store_readiness_hold_remaining_seconds",
            "health:memory_pressure",
            "health:holds.reason",
            "health:holds.condition_observed",
            "health:holds.remaining_ms",
        ],
    ),
    (
        "readiness and recoverable degradation",
        &[
            "store_readiness{state=\"ready\"}",
            "store_readiness{state=\"degraded\"}",
            "store_readiness{state=\"not_ready\"}",
            "store_readiness_reason{reason=\"write_check_failing\"}",
            "store_readiness_reason{reason=\"read_check_failing\"}",
            "store_readiness_reason{reason=\"storage_unknown\"}",
            "store_readiness_reason{reason=\"scheduler_failing\"}",
            "store_readiness_reason{reason=\"maintenance\"}",
            "store_readiness_generation",
            "health:readiness",
            "health:reasons",
            "health:generation",
        ],
    ),
    (
        "sticky failure",
        &[
            "store_health_state{state=\"healthy\"}",
            "store_health_state{state=\"stalled\"}",
            "store_health_state{state=\"unknown\"}",
            "store_health_state{state=\"write_unavailable\"}",
            "store_health_state{state=\"failed\"}",
            "store_readiness_reason{reason=\"storage_failed\"}",
            "store_readiness_reason{reason=\"write_unavailable\"}",
            "store_readiness_reason{reason=\"scheduler_stopped\"}",
            "health:storage_health.state",
        ],
    ),
    (
        "draining and terminal failure",
        &[
            "store_service_state{state=\"running\"}",
            "store_service_state{state=\"draining\"}",
            "store_service_state{state=\"stopping\"}",
            "store_service_state{state=\"stopped\"}",
            "store_service_state{state=\"failed\"}",
            "store_readiness_reason{reason=\"draining\"}",
            "store_readiness_reason{reason=\"stopping\"}",
            "store_readiness_reason{reason=\"stopped\"}",
            "store_readiness_reason{reason=\"lifecycle_failed\"}",
            "health:state",
            "log:exit.exit",
            "log:exit.result",
            "log:exit.release",
        ],
    ),
    (
        "log growth and disk headroom",
        &["store_wal_bytes", "store_disk_free_bytes"],
    ),
    (
        "old snapshots and readers holding space back",
        &[
            "store_snapshots",
            "store_oldest_snapshot_timestamp_seconds",
            "store_oldest_snapshot_age_seconds",
            "store_open_reads",
            "store_open_reads_max",
            "store_oldest_read_age_seconds",
            "health:active_reads",
        ],
    ),
    (
        "resident memory, peak and retained",
        &[
            "store_process_resident_bytes",
            "store_process_resident_peak_bytes",
            "store_resident_over_memory_ceiling",
            #[cfg(not(target_os = "linux"))]
            "gap:process_resident_memory",
        ],
    ),
    (
        "memory accounted by class",
        &[
            "store_memory_ceiling_bytes",
            "store_memory_governed_bytes",
            "store_memory_governed_peak_bytes",
            "store_query_reserved_bytes",
            "store_query_reserved_peak_bytes",
            "store_memory_peak_bytes{class=\"foreground_write_batches\"}",
            "store_memory_bound_reads{class=\"governed_read_reservations\"}",
            "store_memory_used_bytes{class=\"native_overhead\"}",
            "health:reserved_bytes",
            "gap:read_reservation_bytes",
            "gap:native_memory_beyond_table_readers",
            // What stands in for the exact peak of the engine's classes.
            "store_memory_sampled_high_water_bytes{class=\"shared_cache\"}",
            "store_memory_sampled_high_water_bytes{class=\"write_buffers\"}",
            "store_memory_sampled_high_water_bytes{class=\"pinned_cache_pressure\"}",
            "store_memory_sampled_high_water_bytes{class=\"native_overhead\"}",
            "gap:exact_engine_memory_peak",
        ],
    ),
    (
        "physical, live and reclaimable space",
        &[
            "store_physical_bytes",
            "store_sst_count",
            "store_stored_bytes",
            "store_live_table_bytes",
            "store_held_table_bytes",
            "store_live_data_bytes_estimate",
            "store_entries_estimate",
            "store_reclaimable_bytes_estimate",
        ],
    ),
    (
        "reopen outcome, duration and volume",
        &[
            "store_recovery_open_seconds",
            "store_recovery_log_bytes_before_open",
            "log:startup_report.database",
            "log:startup_report.open_report",
            "log:startup_report.open_elapsed_ms",
            "log:startup_report.log_bytes_before_open",
            "log:failed.exit",
            "log:failed.detail",
            "log:failed.health",
            "gap:replayed_log_volume",
        ],
    ),
    (
        "backup and maintenance outcomes and durations",
        &[
            "store_operator_in_progress{operation=\"compaction\"}",
            "store_operator_in_progress{operation=\"backup\"}",
            "store_operator_started_total{operation=\"compaction\"}",
            "store_operator_started_total{operation=\"backup\"}",
            "store_operator_requests_total{operation=\"compaction\",outcome=\"succeeded\"}",
            "store_operator_requests_total{operation=\"compaction\",outcome=\"busy\"}",
            "store_operator_requests_total{operation=\"compaction\",outcome=\"cancelled\"}",
            "store_operator_requests_total{operation=\"compaction\",outcome=\"failed\"}",
            "store_operator_requests_total{operation=\"compaction\",outcome=\"refused\"}",
            "store_operator_requests_total{operation=\"backup\",outcome=\"succeeded\"}",
            "store_operator_requests_total{operation=\"backup\",outcome=\"busy\"}",
            "store_operator_requests_total{operation=\"backup\",outcome=\"cancelled\"}",
            "store_operator_requests_total{operation=\"backup\",outcome=\"failed\"}",
            "store_operator_requests_total{operation=\"backup\",outcome=\"refused\"}",
            "family:store_operator_last_duration_seconds",
        ],
    ),
];

/// The families whose series are a closed set, each of which a need names.
const CLOSED: &[&str] = &[
    "store_health_state",
    "store_memory_pressure",
    "store_memory_pressure_raised",
    "store_observed_storage_health",
    "store_operator_requests_total",
    "store_readiness",
    "store_readiness_reason",
    "store_scheduler_state",
    "store_service_state",
    "store_write_stalls_total",
];

/// Series of the closed families which are reserved: the server writes them and nothing raises
/// them yet, so they carry no need.
const RESERVED: &[&str] = &["store_readiness_reason{reason=\"writer_stopped\"}"];

/// The series a scrape of this test's service may list as having no value, each with the only
/// reason accepted: it created its database, so no open was reported.
const NO_VALUE: &[(&str, &str)] = &[
    ("store_recovery_open_seconds", "not_sampled"),
    ("store_recovery_log_bytes_before_open", "not_sampled"),
    // No resident size is read off Linux.
    #[cfg(not(target_os = "linux"))]
    ("store_process_resident_bytes", "unsupported_platform"),
    #[cfg(not(target_os = "linux"))]
    ("store_process_resident_peak_bytes", "unsupported_platform"),
    #[cfg(not(target_os = "linux"))]
    ("store_resident_over_memory_ceiling", "unsupported_platform"),
];

/// What the server really shows.
#[derive(Clone)]
struct Surface {
    /// `name type`.
    metrics: BTreeSet<String>,
    /// Each series with a value, and those of [`NO_VALUE`].
    series: BTreeSet<String>,
    health: BTreeSet<String>,
    log_fields: BTreeSet<String>,
    gaps: BTreeSet<String>,
}

fn metric_types(exposition: &str) -> BTreeSet<String> {
    exposition
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE ").map(str::to_owned))
        .collect()
}

/// The value of the label `name` in a sample line.
fn label<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split_once(&format!("{name}=\""))?.1.split('"').next()
}

fn series(exposition: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for line in exposition.lines().filter(|line| !line.starts_with('#')) {
        let (series, _) = line.rsplit_once(' ').expect("a sample");
        if !series.starts_with("store_metric_unavailable") {
            out.insert(series.to_owned());
            continue;
        }
        let metric = label(line, "metric").expect("a metric");
        let reason = label(line, "reason").expect("a reason");
        if NO_VALUE.contains(&(metric, reason)) {
            out.insert(metric.to_owned());
        }
    }
    out
}

fn gaps(exposition: &str) -> BTreeSet<String> {
    exposition
        .lines()
        .filter(|line| line.starts_with("store_signal_unimplemented{"))
        .map(|line| label(line, "signal").expect("a signal").to_owned())
        .collect()
}

fn health_members(set: &FileDescriptorSet) -> BTreeSet<String> {
    let messages: BTreeMap<&str, &DescriptorProto> = set
        .file
        .iter()
        .flat_map(|file| &file.message_type)
        .map(|message| (message.name(), message))
        .collect();
    let mut out = BTreeSet::new();
    let mut pending = vec![(String::new(), "HealthResponse")];
    while let Some((prefix, message)) = pending.pop() {
        for field in &messages[message].field {
            let path = format!("{prefix}{}", field.name());
            let named = field.type_name().rsplit('.').next().expect("a name");
            let kind = match field.r#type() {
                Type::Message | Type::Enum => named.to_owned(),
                scalar => format!("{scalar:?}").to_lowercase(),
            };
            let repeated = match field.label() {
                Label::Repeated => "repeated ",
                _ => "",
            };
            out.insert(format!("{path} {repeated}{kind}"));
            if field.r#type() == Type::Message && named != "CapabilityAdvertisement" {
                pending.push((format!("{path}."), named));
            }
        }
    }
    out
}

/// The fields of the one line of `text` for `event`, each with its kind.
fn line_fields(text: &str, event: &str) -> Vec<String> {
    let wanted = format!("event={event}");
    let mut lines = text
        .lines()
        .filter(|line| line.split_whitespace().any(|word| word == wanted));
    let line = lines.next().unwrap_or_else(|| panic!("no {event}: {text}"));
    line.split_whitespace()
        .filter(|word| *word != wanted)
        .map(|word| {
            let (key, value) = word.split_once('=').expect("a field");
            let listed = format!("{event}.{key} id");
            let kind = if LOG_FIELDS.contains(&listed.as_str()) {
                assert!(value.bytes().all(|byte| byte.is_ascii_hexdigit()), "{word}");
                "id"
            } else if value.parse::<u64>().is_ok() {
                "number"
            } else {
                "word"
            };
            format!("{event}.{key} {kind}")
        })
        .collect()
}

/// The host's lines of a start over a database it has opened before, and of a refused start.
fn log_fields() -> BTreeSet<String> {
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("signal-inventory-host").unwrap(),
    );
    let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
    std::fs::create_dir_all(&root).unwrap();
    let run = |arguments: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_grax-server"));
        for (name, _) in std::env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"GRAX_") {
                command.env_remove(name);
            }
        }
        command.args(arguments).current_dir(&root);
        stop::run_binary(&mut command).2
    };
    run(&[]);
    let opened = run(&[]);
    let refused = run(&["--set", "no.such.key=1"]);
    std::fs::remove_dir_all(&root).unwrap();
    cleanup.checked_cleanup().unwrap();

    let mut out = BTreeSet::new();
    out.extend(line_fields(&opened, "startup_report"));
    out.extend(line_fields(&opened, "exit"));
    out.extend(line_fields(&refused, "failed"));
    out
}

async fn get(service: &std::sync::Arc<ExecutionService>, path: &str) -> String {
    let request = Request::get(path)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let app = router(service.clone(), 1_000_000);
    let body = app.oneshot(request).await.unwrap().into_body();
    String::from_utf8(to_bytes(body, usize::MAX).await.unwrap().to_vec()).unwrap()
}

/// A scrape, once the sampled groups and the scheduler have been read, and a `/health` answer of a started service.
async fn answers() -> (String, Value) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("signal-inventory").unwrap(),
    );
    let database = Database::create(authority.path().unwrap()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let exposition = loop {
        let text = get(&service, "/metrics").await;
        let sampled = ["engine", "files", "process", "health"]
            .iter()
            .all(|group| {
                text.contains(&format!("\nstore_sample_age_seconds{{group=\"{group}\"}} "))
            });
        if sampled
            && text.contains("\nstore_scheduler_state{")
            && text.contains("\nstore_scheduler_segments_started_total ")
        {
            break text;
        }
        assert!(Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let health = serde_json::from_str(&get(&service, "/health").await).unwrap();
    grax_server::shutdown(service).await.unwrap();
    (exposition, health)
}

/// The surface, the scrape and the health answer, read once for the tests of this file.
fn surface() -> &'static (Surface, String, Value) {
    static SURFACE: OnceLock<(Surface, String, Value)> = OnceLock::new();
    SURFACE.get_or_init(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (exposition, health) = runtime.block_on(answers());
        let set = FileDescriptorSet::decode(GRPC_FILE_DESCRIPTOR_SET).unwrap();
        let surface = Surface {
            metrics: metric_types(&exposition),
            series: series(&exposition),
            health: health_members(&set),
            log_fields: log_fields(),
            gaps: gaps(&exposition),
        };
        (surface, exposition, health)
    })
}

fn pinned_metrics() -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut kind = "";
    for word in METRICS.split_whitespace() {
        match word.strip_suffix(':') {
            Some(named) => kind = named,
            None => assert!(out.insert(format!("{word} {kind}")), "{word} twice"),
        }
    }
    out
}

fn differences(what: &str, pinned: &BTreeSet<String>, real: &BTreeSet<String>) -> Vec<String> {
    let gone = pinned.difference(real);
    let new = real.difference(pinned);
    gone.map(|name| format!("{what}: {name} is recorded and not there"))
        .chain(new.map(|name| format!("{what}: {name} is there and not recorded")))
        .collect()
}

/// Everything about `real` which the record does not say.
fn findings(real: &Surface) -> Vec<String> {
    let pinned = |list: &[&str]| list.iter().map(|one| (*one).to_owned()).collect();
    let mut out = differences("metric", &pinned_metrics(), &real.metrics);
    out.extend(differences("health", &pinned(HEALTH), &real.health));
    out.extend(differences("log", &pinned(LOG_FIELDS), &real.log_fields));

    let carriers = || {
        NEEDS
            .iter()
            .flat_map(|(need, list)| list.iter().map(move |carrier| (*need, *carrier)))
    };
    let has = |list: &[&str], name: &str| {
        list.iter()
            .any(|one| one.split_once(' ').is_some_and(|(found, _)| found == name))
    };
    let mut gaps = BTreeSet::new();
    let mut named = BTreeSet::new();
    for (need, carrier) in carriers() {
        let carried = if let Some(gap) = carrier.strip_prefix("gap:") {
            gaps.insert(gap.to_owned());
            true
        } else if let Some(family) = carrier.strip_prefix("family:") {
            let typed = |kind| real.metrics.contains(&format!("{family} {kind}"));
            typed("gauge") || typed("counter")
        } else if let Some(member) = carrier.strip_prefix("health:") {
            has(HEALTH, member)
                && real.health.iter().any(|one| {
                    one.split_once(' ')
                        .is_some_and(|(found, _)| found == member)
                })
        } else if let Some(field) = carrier.strip_prefix("log:") {
            has(LOG_FIELDS, field)
                && real
                    .log_fields
                    .iter()
                    .any(|one| one.split_once(' ').is_some_and(|(found, _)| found == field))
        } else {
            named.insert(carrier.to_owned());
            real.series.contains(carrier)
        };
        if !carried {
            out.push(format!("{need}: nothing carries it as {carrier}"));
        }
    }
    out.extend(differences("gap", &gaps, &real.gaps));
    named.extend(RESERVED.iter().map(|series| (*series).to_owned()));

    let closed = |all: &BTreeSet<String>| {
        all.iter()
            .filter(|series| {
                let family = series.split('{').next().expect("a name");
                CLOSED.contains(&family)
            })
            .cloned()
            .collect::<BTreeSet<_>>()
    };
    out.extend(differences(
        "series",
        &closed(&named),
        &closed(&real.series),
    ));
    out
}

#[test]
fn what_the_server_shows_is_what_is_recorded() {
    assert_eq!(findings(&surface().0), Vec::<String>::new());
}

/// The members of the JSON answer are those of the protobuf one, with the matching JSON types.
#[test]
fn the_http_health_answer_has_the_recorded_members() {
    let health = &surface().2;
    let mut wanted = BTreeSet::new();
    for row in HEALTH {
        let (path, kind) = row.split_once(' ').unwrap();
        // None is held in a healthy service; the wire contract holds their form.
        if path.starts_with("holds.") {
            continue;
        }
        let json = match kind {
            kind if kind.starts_with("repeated ") => "array",
            "uint32" | "uint64" => "number",
            "StorageHealth" | "CapabilityAdvertisement" => "object",
            _ => "string",
        };
        wanted.insert(format!("{path} {json}"));
    }
    let typed = |prefix: &str, value: &Value| {
        value
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| {
                let json = match value {
                    Value::Array(_) => "array",
                    Value::Number(_) => "number",
                    Value::Object(_) => "object",
                    Value::String(_) => "string",
                    Value::Bool(_) => "bool",
                    Value::Null => "null",
                };
                format!("{prefix}{name} {json}")
            })
            .collect::<Vec<_>>()
    };
    let mut real: BTreeSet<String> = typed("", health).into_iter().collect();
    real.extend(typed("storage_health.", &health["storage_health"]));
    assert_eq!(real, wanted);
}

#[test]
fn a_planted_change_is_reported() {
    let real = &surface().0;
    let renamed = |from: &str, to: &str, set: &mut BTreeSet<String>| {
        assert!(set.remove(from), "{from}");
        set.insert(to.to_owned());
    };

    let mut planted = real.clone();
    renamed(
        "store_wal_bytes gauge",
        "store_log_bytes gauge",
        &mut planted.metrics,
    );
    renamed("store_wal_bytes", "store_log_bytes", &mut planted.series);
    assert_eq!(
        findings(&planted),
        [
            "metric: store_wal_bytes gauge is recorded and not there",
            "metric: store_log_bytes gauge is there and not recorded",
            "log growth and disk headroom: nothing carries it as store_wal_bytes",
        ]
    );

    let mut planted = real.clone();
    renamed(
        "store_sst_count gauge",
        "store_sst_count counter",
        &mut planted.metrics,
    );
    assert_eq!(findings(&planted).len(), 2);

    let mut planted = real.clone();
    renamed(
        "generation uint64",
        "generation string",
        &mut planted.health,
    );
    assert_eq!(findings(&planted).len(), 2);

    let mut planted = real.clone();
    renamed(
        "exit.release word",
        "exit.released word",
        &mut planted.log_fields,
    );
    assert_eq!(findings(&planted).len(), 3);

    let mut planted = real.clone();
    planted
        .series
        .insert("store_readiness_reason{reason=\"new\"}".to_owned());
    assert_eq!(
        findings(&planted),
        ["series: store_readiness_reason{reason=\"new\"} is there and not recorded"]
    );

    // A series which the scrape only lists as having no value.
    let mut planted = real.clone();
    let exposition = &surface().1;
    let valued = exposition
        .lines()
        .filter(|line| !line.starts_with("store_wal_bytes "));
    let lost = "store_metric_unavailable{metric=\"store_wal_bytes\",series=\"\",\
                reason=\"read_failed\"} 1";
    let text = valued.chain([lost]).collect::<Vec<_>>().join("\n");
    planted.series = series(&text);
    assert_eq!(
        findings(&planted),
        ["log growth and disk headroom: nothing carries it as store_wal_bytes"]
    );

    let mut planted = real.clone();
    assert!(planted.gaps.remove("replayed_log_volume"));
    assert_eq!(
        findings(&planted),
        ["gap: replayed_log_volume is recorded and not there"]
    );
}
