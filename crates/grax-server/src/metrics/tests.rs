//! The exposition is parsed back and checked, empty and filled.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use grax::{Database, ErrorCode, FailureSubject, SchedulerFailure, SchedulerFailures};
use grax_storage::{IndexJobId, MemoryClassName};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::catalogue::{Group, Kind, Signal, Unit, METRICS};
use super::operator::{self, OperatorMetrics, RequestOutcome};
use super::registry::{header, sample, Reading, Reason, Registry};
use super::scheduler::{self, SchedulerReport};
use crate::readiness::{HeldCondition, ObservedCondition, Reason as Served};
use crate::{ExecutionService, OperationKind, ServerConfig};

/// One parsed sample: name, labels unescaped, value.
#[derive(Debug, Clone)]
pub(super) struct Sample {
    name: String,
    pub(super) labels: BTreeMap<String, String>,
    pub(super) value: f64,
}

pub(super) struct Exposition {
    types: BTreeMap<String, String>,
    helps: BTreeMap<String, String>,
    samples: Vec<Sample>,
}

fn is_name(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A label value after its opening quote: the value and what follows the closing quote.
fn label_value(text: &str) -> (String, &str) {
    let mut value = String::new();
    let mut chars = text.char_indices();
    while let Some((at, c)) = chars.next() {
        match c {
            '"' => return (value, &text[at + 1..]),
            '\\' => value.push(match chars.next().expect("an escape").1 {
                'n' => '\n',
                c @ ('\\' | '"') => c,
                c => panic!("unknown escape \\{c}"),
            }),
            c => value.push(c),
        }
    }
    panic!("an unclosed label value: {text}");
}

fn parse_sample(line: &str) -> Sample {
    let end = line.find(['{', ' ']).expect("a value");
    let (name, mut rest) = line.split_at(end);
    assert!(is_name(name), "{line}");
    let mut labels = BTreeMap::new();
    if let Some(mut inside) = rest.strip_prefix('{') {
        loop {
            let (label, after) = inside.split_once("=\"").expect("a label");
            assert!(is_name(label), "{line}");
            let (value, after) = label_value(after);
            assert!(labels.insert(label.to_owned(), value).is_none(), "{line}");
            match after.strip_prefix(',') {
                Some(next) => inside = next,
                None => {
                    rest = after.strip_prefix('}').expect("a closing brace");
                    break;
                }
            }
        }
    }
    let value = rest.strip_prefix(' ').expect("a space before the value");
    Sample {
        name: name.to_owned(),
        labels,
        value: value.parse().expect("a number"),
    }
}

/// Parses `text`, holding it to the format: each metric's HELP and TYPE once and before its
/// samples, its samples together, and no series twice.
pub(super) fn parse(text: &str) -> Exposition {
    assert!(text.ends_with('\n'));
    let mut found = Exposition {
        types: BTreeMap::new(),
        helps: BTreeMap::new(),
        samples: Vec::new(),
    };
    let mut series = BTreeSet::new();
    let mut current = String::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').expect("a help text");
            assert!(is_name(name), "{line}");
            let old = found.helps.insert(name.to_owned(), help.to_owned());
            assert!(old.is_none(), "two HELP lines for {name}");
            current = name.to_owned();
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').expect("a type");
            assert_eq!(name, current, "TYPE follows its HELP");
            assert!(matches!(kind, "gauge" | "counter"), "{line}");
            let old = found.types.insert(name.to_owned(), kind.to_owned());
            assert!(old.is_none(), "two TYPE lines for {name}");
        } else {
            let sample = parse_sample(line);
            assert_eq!(sample.name, current, "a sample outside its metric");
            assert!(found.types.contains_key(&current), "{line}");
            assert!(
                series.insert((sample.name.clone(), sample.labels.clone())),
                "a series twice: {line}"
            );
            found.samples.push(sample);
        }
    }
    found
}

impl Exposition {
    pub(super) fn named(&self, name: &str) -> Vec<&Sample> {
        self.samples
            .iter()
            .filter(|sample| sample.name == name)
            .collect()
    }

    /// The `(metric, series)` pairs the meta-metric `name` lists, with their reasons.
    fn listed(&self, name: &str) -> BTreeMap<(String, String), String> {
        self.named(name)
            .into_iter()
            .map(|sample| {
                assert_eq!(sample.value, 1.0);
                let text = |label: &str| sample.labels.get(label).cloned().unwrap_or_default();
                ((text("metric"), text("series")), text("reason"))
            })
            .collect()
    }
}

/// A number that differs for every signal.
fn distinct(signal: Signal) -> u64 {
    match signal {
        Signal::PendingCompactionBytes => 101,
        Signal::EstimatedEntries => 102,
        Signal::EstimatedLiveBytes => 103,
        Signal::LiveTableBytes => 104,
        Signal::HeldTableBytes => 105,
        Signal::StoredBytes => 106,
        Signal::ReclaimableBytes => 107,
        Signal::RunningCompactions => 108,
        Signal::RunningFlushes => 109,
        Signal::KeyspaceFlushes => 110,
        Signal::WriteStopped => 111,
        Signal::DelayedWriteRate => 112,
        Signal::StallDelays => 113,
        Signal::StallStops => 114,
        Signal::LevelFiles(level) => 200 + level as u64,
        Signal::Level0FilesLargestKeyspace => 115,
        Signal::Snapshots => 116,
        Signal::OldestSnapshotTime => 117,
        Signal::WalBytes => 118,
        Signal::PhysicalBytes => 119,
        Signal::LiveTableFiles => 120,
        Signal::DiskFreeBytes => u64::MAX,
        Signal::IndexGenerations(state) => 300 + state as u64,
        Signal::IndexJobs(kind, status) => 310 + 10 * kind as u64 + status as u64,
        Signal::BacklogGenerations => 330,
        Signal::BacklogEntries => 331,
        Signal::UnreadableCatalogRows => 332,
        Signal::UnreadableJobRows => 333,
        Signal::UnreadableCountRows => 334,
        Signal::ClassInfo(class) => 400 + place(class),
        Signal::ClassBound(class) => 410 + place(class),
        Signal::ClassUsed(class) => 420 + place(class),
        Signal::ClassSampledHighWater(class) => 430 + place(class),
        Signal::ForegroundPeak => 440,
        Signal::GovernorCeiling => 441,
        Signal::GovernorInUse => 442,
        Signal::GovernorPeak => 443,
        Signal::QueryReserved => 444,
        Signal::QueryReservedPeak => 445,
        Signal::MemtableActive => 446,
        Signal::MemtableUnflushed => 447,
        Signal::MemtableRetained => 448,
        Signal::ResidentBytes => 500,
        Signal::PeakResidentBytes => 501,
        Signal::OpenReads => 502,
        Signal::OpenReadsMax => 503,
        Signal::OldestReadAge => 504,
        Signal::OldestSnapshotAge => 505,
        Signal::RecoveryOpenTime => 506,
        Signal::RecoveryLogBytes => 507,
        Signal::HealthState(state) => 510 + state as u64,
        Signal::BackgroundErrors => 508,
        Signal::ReadinessIs(readiness) => 600 + readiness as u64,
        Signal::ReasonHolds(reason) => 610 + reason as u64,
        Signal::ReadinessGeneration => 630,
        Signal::ServiceStateIs(state) => 640 + state as u64,
        Signal::PressureIs(None) => 650,
        Signal::PressureIs(Some(pressure)) => 651 + pressure as u64,
        Signal::ObservedHealth(state) => 660 + state as u64,
        Signal::HoldObserved(reason, observed) => {
            670 + 2 * u64::from(reason == Served::MemoryPressure) + observed as u64
        }
        Signal::HoldRemaining(reason) => 680 + u64::from(reason == Served::MemoryPressure),
        Signal::ResidentOverCeiling => 690,
        Signal::PressureRaised(kind) => 520 + kind as u64,
        Signal::DroppedLogRecords => 509,
        Signal::LostLogLines => 542,
        Signal::QueryThreadsInUse => 540,
        Signal::QueryThreadsUnserved => 541,
    }
}

fn place(class: MemoryClassName) -> u64 {
    match class {
        MemoryClassName::SharedCache => 0,
        MemoryClassName::WriteBuffers => 1,
        MemoryClassName::ForegroundWriteBatches => 2,
        MemoryClassName::PinnedCachePressure => 3,
        MemoryClassName::GovernedReadReservations => 4,
        MemoryClassName::CompactionWork => 5,
        MemoryClassName::NativeOverhead => 6,
        other => panic!("a new class: {other:?}"),
    }
}

fn series_count() -> usize {
    METRICS.iter().map(|metric| metric.series.len()).sum()
}

#[test]
fn a_fresh_registry_gives_no_value_and_says_every_series_is_not_sampled() {
    let found = parse(&Registry::new().render(Instant::now()));
    for metric in METRICS {
        assert!(found.types.contains_key(metric.name));
        assert!(found.named(metric.name).is_empty(), "{}", metric.name);
    }
    assert!(found.named("store_sample_age_seconds").is_empty());
    let unavailable = found.listed("store_metric_unavailable");
    assert_eq!(unavailable.len(), series_count());
    assert!(unavailable.values().all(|reason| reason == "not_sampled"));
    let stall = ("store_write_stalls_total".into(), "kind=stop".into());
    assert!(unavailable.contains_key(&stall));
    let plain = ("store_wal_bytes".into(), String::new());
    assert!(unavailable.contains_key(&plain));

    let info = found.named("store_engine_info");
    assert_eq!(info.len(), 1);
    assert_eq!(info[0].labels["engine"], "rocksdb");
    let gaps: Vec<_> = found
        .named("store_signal_unimplemented")
        .iter()
        .map(|sample| sample.labels["signal"].as_str())
        .collect();
    let wanted = vec![
        "compaction_work_memory",
        "read_reservation_bytes",
        "pinned_bytes_outside_shared_cache",
        "native_memory_beyond_table_readers",
        "exact_engine_memory_peak",
        "replayed_log_volume",
        "recovery_flush_count",
        #[cfg(not(target_os = "linux"))]
        "process_resident_memory",
    ];
    assert_eq!(gaps, wanted);
}

#[test]
fn every_series_shows_the_value_published_for_it() {
    let registry = Registry::new();
    let start = Instant::now();
    for group in Group::ALL {
        registry.publish(group, start, |signal| Reading::Value(distinct(signal)));
    }
    let text = registry.render(start);
    assert!(text.len() < 64 * 1024, "{}", text.len());
    let found = parse(&text);
    // Written out, not taken from the catalogue, so a series that is dropped, renamed or fed from
    // the wrong reading shows.
    let meta = [
        "store_engine_info",
        "store_sample_age_seconds",
        "store_signal_unimplemented",
    ];
    let shown: BTreeSet<String> = text
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter(|line| !meta.iter().any(|name| line.starts_with(name)))
        .map(str::to_owned)
        .collect();
    let wanted: BTreeSet<String> = [
        "store_compaction_pending_bytes 101",
        "store_entries_estimate 102",
        "store_live_data_bytes_estimate 103",
        "store_live_table_bytes 104",
        "store_held_table_bytes 105",
        "store_stored_bytes 106",
        "store_reclaimable_bytes_estimate 107",
        "store_compactions_running 108",
        "store_flushes_running 109",
        "store_keyspace_flushes_total 110",
        "store_write_stopped 111",
        "store_write_delay_rate_bytes_per_second 112",
        "store_write_stalls_total{kind=\"delay\"} 113",
        "store_write_stalls_total{kind=\"stop\"} 114",
        "store_level_files{level=\"0\"} 200",
        "store_level_files{level=\"1\"} 201",
        "store_level_files{level=\"2\"} 202",
        "store_level_files{level=\"3\"} 203",
        "store_level_files{level=\"4\"} 204",
        "store_level_files{level=\"5\"} 205",
        "store_level_files{level=\"6\"} 206",
        "store_level0_files_largest_keyspace 115",
        "store_snapshots 116",
        "store_oldest_snapshot_timestamp_seconds 117",
        "store_wal_bytes 118",
        "store_physical_bytes 119",
        "store_sst_count 120",
        "store_disk_free_bytes 18446744073709551615",
        "store_index_generations{state=\"building\"} 300",
        "store_index_generations{state=\"online\"} 301",
        "store_index_generations{state=\"failed\"} 302",
        "store_index_generations{state=\"dropping\"} 303",
        "store_index_jobs{kind=\"create\",status=\"building\"} 310",
        "store_index_jobs{kind=\"create\",status=\"online\"} 311",
        "store_index_jobs{kind=\"create\",status=\"failed\"} 312",
        "store_index_jobs{kind=\"create\",status=\"cancelled\"} 313",
        "store_index_jobs{kind=\"create\",status=\"dropping\"} 314",
        "store_index_jobs{kind=\"create\",status=\"removed\"} 315",
        "store_index_jobs{kind=\"drop\",status=\"building\"} 320",
        "store_index_jobs{kind=\"drop\",status=\"online\"} 321",
        "store_index_jobs{kind=\"drop\",status=\"failed\"} 322",
        "store_index_jobs{kind=\"drop\",status=\"cancelled\"} 323",
        "store_index_jobs{kind=\"drop\",status=\"dropping\"} 324",
        "store_index_jobs{kind=\"drop\",status=\"removed\"} 325",
        "store_index_cleanup_backlog_generations 330",
        "store_index_cleanup_backlog_entries 331",
        "store_index_unreadable_rows{rows=\"catalog\"} 332",
        "store_index_unreadable_rows{rows=\"count\"} 334",
        "store_index_unreadable_rows{rows=\"job\"} 333",
        "store_memory_class_info{class=\"shared_cache\",kind=\"capacity\"} 400",
        "store_memory_class_info{class=\"write_buffers\",kind=\"soft_threshold\"} 401",
        "store_memory_class_info{class=\"foreground_write_batches\",kind=\"configured_limit\"} 402",
        "store_memory_class_info{class=\"pinned_cache_pressure\",kind=\"soft_capacity\"} 403",
        "store_memory_class_info{class=\"governed_read_reservations\",kind=\"count_limit\"} 404",
        "store_memory_class_info{class=\"compaction_work\",kind=\"none\"} 405",
        "store_memory_class_info{class=\"native_overhead\",kind=\"none\"} 406",
        "store_memory_bound_bytes{class=\"shared_cache\"} 410",
        "store_memory_bound_bytes{class=\"write_buffers\"} 411",
        "store_memory_bound_bytes{class=\"foreground_write_batches\"} 412",
        "store_memory_bound_bytes{class=\"pinned_cache_pressure\"} 413",
        "store_memory_bound_reads{class=\"governed_read_reservations\"} 414",
        "store_memory_used_bytes{class=\"shared_cache\"} 420",
        "store_memory_used_bytes{class=\"write_buffers\"} 421",
        "store_memory_used_bytes{class=\"foreground_write_batches\"} 422",
        "store_memory_used_bytes{class=\"pinned_cache_pressure\"} 423",
        "store_memory_used_bytes{class=\"native_overhead\"} 426",
        "store_memory_sampled_high_water_bytes{class=\"shared_cache\"} 430",
        "store_memory_sampled_high_water_bytes{class=\"write_buffers\"} 431",
        "store_memory_sampled_high_water_bytes{class=\"pinned_cache_pressure\"} 433",
        "store_memory_sampled_high_water_bytes{class=\"native_overhead\"} 436",
        "store_memory_peak_bytes{class=\"foreground_write_batches\"} 440",
        "store_memory_ceiling_bytes 441",
        "store_memory_governed_bytes 442",
        "store_memory_governed_peak_bytes 443",
        "store_query_reserved_bytes 444",
        "store_query_reserved_peak_bytes 445",
        "store_memtable_active_bytes 446",
        "store_memtable_unflushed_bytes 447",
        "store_memtable_retained_bytes 448",
        "store_process_resident_bytes 500",
        "store_process_resident_peak_bytes 501",
        "store_open_reads 502",
        "store_open_reads_max 503",
        "store_oldest_read_age_seconds 504",
        "store_oldest_snapshot_age_seconds 505",
        "store_recovery_open_seconds 506",
        "store_recovery_log_bytes_before_open 507",
        "store_health_state{state=\"healthy\"} 510",
        "store_health_state{state=\"stalled\"} 511",
        "store_health_state{state=\"unknown\"} 512",
        "store_health_state{state=\"write_unavailable\"} 513",
        "store_health_state{state=\"failed\"} 514",
        "store_background_errors 508",
        "store_readiness{state=\"ready\"} 600",
        "store_readiness{state=\"degraded\"} 601",
        "store_readiness{state=\"not_ready\"} 602",
        "store_readiness_reason{reason=\"lifecycle_failed\"} 610",
        "store_readiness_reason{reason=\"stopped\"} 611",
        "store_readiness_reason{reason=\"stopping\"} 612",
        "store_readiness_reason{reason=\"draining\"} 613",
        "store_readiness_reason{reason=\"storage_failed\"} 614",
        "store_readiness_reason{reason=\"write_unavailable\"} 615",
        "store_readiness_reason{reason=\"write_check_failing\"} 616",
        "store_readiness_reason{reason=\"read_check_failing\"} 617",
        "store_readiness_reason{reason=\"storage_unknown\"} 618",
        "store_readiness_reason{reason=\"maintenance\"} 619",
        "store_readiness_reason{reason=\"writer_stopped\"} 620",
        "store_readiness_reason{reason=\"scheduler_stopped\"} 621",
        "store_readiness_reason{reason=\"stalled\"} 622",
        "store_readiness_reason{reason=\"memory_pressure\"} 623",
        "store_readiness_reason{reason=\"scheduler_failing\"} 624",
        "store_readiness_generation 630",
        "store_service_state{state=\"running\"} 640",
        "store_service_state{state=\"draining\"} 641",
        "store_service_state{state=\"stopping\"} 642",
        "store_service_state{state=\"stopped\"} 643",
        "store_service_state{state=\"failed\"} 644",
        "store_memory_pressure{state=\"clear\"} 651",
        "store_memory_pressure{state=\"pressured\"} 652",
        "store_memory_pressure{state=\"unknown\"} 650",
        "store_observed_storage_health{state=\"healthy\"} 660",
        "store_observed_storage_health{state=\"stalled\"} 661",
        "store_observed_storage_health{state=\"unknown\"} 662",
        "store_observed_storage_health{state=\"write_unavailable\"} 663",
        "store_observed_storage_health{state=\"failed\"} 664",
        "store_readiness_hold_condition_observed{condition=\"stalled\",observed=\"absent\"} 670",
        "store_readiness_hold_condition_observed{condition=\"stalled\",observed=\"unknown\"} 671",
        "store_readiness_hold_condition_observed{condition=\"memory_pressure\",observed=\"absent\"} 672",
        "store_readiness_hold_condition_observed{condition=\"memory_pressure\",observed=\"unknown\"} 673",
        "store_readiness_hold_remaining_seconds{condition=\"stalled\"} 680",
        "store_readiness_hold_remaining_seconds{condition=\"memory_pressure\"} 681",
        "store_resident_over_memory_ceiling 690",
        "store_memory_pressure_raised{bound=\"governed\"} 520",
        "store_memory_pressure_raised{bound=\"write_buffers\"} 521",
        "store_memory_pressure_raised{bound=\"cache\"} 522",
        "store_memory_pressure_raised{bound=\"pinned\"} 523",
        "store_log_records_dropped_total 509",
        "store_log_write_failures_total 542",
        "store_query_extra_threads_in_use 540",
        "store_query_splits_without_threads_total 541",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(shown, wanted);
    assert!(found.listed("store_metric_unavailable").is_empty());
    assert!(found.listed("store_metric_partial").is_empty());
}

#[test]
fn an_unreadable_series_has_no_sample_and_a_partial_one_is_flagged() {
    let registry = Registry::new();
    let start = Instant::now();
    registry.publish(Group::Files, start, |signal| match signal {
        Signal::WalBytes => Reading::Unavailable(Reason::ReadFailed),
        Signal::PhysicalBytes => Reading::Partial(7),
        Signal::DiskFreeBytes => Reading::Unavailable(Reason::UnsupportedPlatform),
        _ => Reading::Value(0),
    });
    let found = parse(&registry.render(start));
    assert!(found.named("store_wal_bytes").is_empty());
    assert!(found.named("store_disk_free_bytes").is_empty());
    assert_eq!(found.named("store_physical_bytes")[0].value, 7.0);
    // A zero that was read is a value.
    assert_eq!(found.named("store_sst_count")[0].value, 0.0);
    let unavailable = found.listed("store_metric_unavailable");
    let reason = |metric: &str| unavailable[&(metric.to_owned(), String::new())].as_str();
    assert_eq!(reason("store_wal_bytes"), "read_failed");
    assert_eq!(reason("store_disk_free_bytes"), "unsupported_platform");
    // The group that was not published is untouched.
    assert_eq!(reason("store_snapshots"), "not_sampled");
    let partial: Vec<_> = found.listed("store_metric_partial").into_keys().collect();
    assert_eq!(partial, [("store_physical_bytes".into(), String::new())]);
}

#[test]
fn a_failed_group_loses_its_values_and_keeps_its_age() {
    let registry = Registry::new();
    let start = Instant::now();
    registry.publish(Group::Engine, start, |_| Reading::Value(5));
    registry.fail(Group::Engine, Reason::TimedOut);
    let found = parse(&registry.render(start + Duration::from_millis(2500)));
    assert!(found.named("store_snapshots").is_empty());
    let unavailable = found.listed("store_metric_unavailable");
    let key = ("store_snapshots".to_owned(), String::new());
    assert_eq!(unavailable[&key], "timed_out");
    let ages = found.named("store_sample_age_seconds");
    assert_eq!(ages.len(), 1);
    assert_eq!(ages[0].labels["group"], "engine");
    assert_eq!(ages[0].value, 2.5);
}

#[test]
fn help_and_label_text_is_escaped() {
    let mut out = String::new();
    let odd = "a\\b \"c\"\nd";
    header(&mut out, "m", "gauge", odd);
    sample(&mut out, "m", &[("first", odd), ("second", "x,y=z}")], 3);
    assert_eq!(out.lines().count(), 3, "{out}");
    let found = parse(&out);
    assert_eq!(found.helps["m"], r#"a\\b "c"\nd"#);
    assert_eq!(found.samples[0].labels["first"], odd);
    assert_eq!(found.samples[0].labels["second"], "x,y=z}");
}

#[test]
fn names_say_their_type_and_unit_and_no_engine() {
    let mut names = BTreeSet::new();
    for metric in METRICS {
        assert!(names.insert(metric.name), "{}", metric.name);
        assert!(is_name(metric.name) && metric.name.starts_with("store_"));
        assert_eq!(
            metric.name.ends_with("_total"),
            metric.kind == Kind::Counter,
            "{}",
            metric.name
        );
        let unit = match metric.unit {
            Unit::Bytes => "bytes",
            Unit::BytesPerSecond => "bytes_per_second",
            Unit::Seconds => "seconds",
            Unit::Count => "",
        };
        assert!(metric.name.contains(unit), "{}", metric.name);
        if metric.unit == Unit::Count {
            let unit_word = ["bytes", "seconds"]
                .iter()
                .any(|word| metric.name.split('_').any(|part| part == *word));
            assert!(!unit_word, "{}", metric.name);
        }
        for series in metric.series {
            let labels: Vec<_> = series.labels.iter().map(|(name, _)| name).collect();
            assert!(labels.windows(2).all(|pair| pair[0] < pair[1]));
        }
    }

    let registry = Registry::new();
    let start = Instant::now();
    for group in Group::ALL {
        registry.publish(group, start, |_| Reading::Partial(1));
    }
    let filled = registry.render(start);
    for text in [filled, Registry::new().render(start)] {
        names_no_engine(&text);
    }

    let operations = OperatorMetrics::default();
    for kind in [OperationKind::Compaction, OperationKind::Backup] {
        operations.started(kind);
        operations.ended(kind, RequestOutcome::Succeeded, Duration::from_millis(1500));
    }
    let mut text = String::new();
    operations.write(&mut text);
    names_no_engine(&text);
    let found = parse(&text);
    assert_eq!(found.types.len(), operator::NAMES.len());
    for (name, kind) in &found.types {
        assert!(operator::NAMES.contains(&name.as_str()), "{name}");
        assert!(name.starts_with("store_"), "{name}");
        assert_eq!(name.ends_with("_total"), kind == "counter", "{name}");
    }
    let durations = found.named("store_operator_last_duration_seconds");
    assert_eq!(durations.len(), 2);
    assert_eq!(durations[0].value, 1.5);
}

/// The one place an engine may be named is the label of `store_engine_info`.
fn names_no_engine(text: &str) {
    let rest = text.replace("engine=\"rocksdb\"", "").to_lowercase();
    // Whole words, as ordinary words can hold a brand's letters.
    for word in rest.split(|c: char| !c.is_ascii_alphanumeric()) {
        let brands = ["rocksdb", "redb", "leveldb", "sled", "lmdb"];
        assert!(!brands.contains(&word), "{word}");
    }
}

/// The body as the route writes it: what the registry renders, then the scheduler's families.
#[tokio::test]
async fn the_whole_answer_of_the_route_parses_and_names_no_engine() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("metrics-body").unwrap());
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service =
        ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
    service.first_observation().await;
    let mut snapshot = service.readiness();
    snapshot.evaluation.held = [Served::Stalled, Served::MemoryPressure]
        .map(|reason| HeldCondition {
            reason,
            observed: ObservedCondition::Absent,
            remaining: Duration::from_secs(1),
        })
        .to_vec();
    let report = SchedulerReport {
        failures: SchedulerFailures {
            entries: vec![SchedulerFailure {
                subject: FailureSubject::Job(IndexJobId(1)),
                code: ErrorCode::WriteTooLarge,
                consecutive: 1,
            }],
            truncated: false,
            ended_by: Some(ErrorCode::IoError),
        },
        segments_started: 1,
        idle_waits: 1,
    };

    let registry = Registry::new();
    let start = Instant::now();
    for group in Group::ALL {
        registry.publish(group, start, |_| Reading::Partial(1));
    }
    let mut body = registry.render_with(start, Some(&snapshot));
    scheduler::write(&mut body, snapshot.scheduler, Some(&report));
    let found = parse(&body);
    assert!(found.types.keys().all(|name| name.starts_with("store_")));
    assert_eq!(found.named("store_scheduler_failing_subjects").len(), 1);
    assert!(!found.named("store_readiness").is_empty());
    assert!(!found.named("store_scheduler_state").is_empty());
    names_no_engine(&body);
    crate::shutdown(service).await.unwrap();
}
