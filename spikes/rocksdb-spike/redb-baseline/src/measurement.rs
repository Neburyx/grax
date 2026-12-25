use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PROCESS_IO_PATH: &str = "/proc/self/io";
const DISKSTATS_PATH: &str = "/proc/diskstats";
const MOUNTINFO_PATH: &str = "/proc/self/mountinfo";
const SECTOR_BYTES: u64 = 512;
const HIGHEST_TRACKABLE_NS: u64 = 3_600_000_000_000;
const SUB_BUCKETS: u32 = 16;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct MeasurementScope {
    pub schema_version: u32,
    pub storage_engine: String,
    pub redb_version: String,
    pub result_purpose: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct UtcBoundary {
    pub unix_seconds: u64,
    pub subsecond_nanos: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CounterSource {
    pub process_path: String,
    pub diskstats_path: String,
    pub device_name: String,
    pub major: u32,
    pub minor: u32,
    pub sector_bytes: u64,
    pub scope: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CounterSnapshot {
    pub process_write_bytes: u64,
    pub device_sectors_written: u64,
    pub device_write_bytes: u64,
    pub database_file_bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CounterDelta {
    pub before: CounterSnapshot,
    pub after: CounterSnapshot,
    pub process_write_bytes: u64,
    pub device_write_bytes: u64,
    pub database_storage_delta_bytes: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AmplificationRatio {
    pub numerator_bytes: u64,
    pub denominator_database_storage_delta_bytes: u64,
    pub ratio: Option<f64>,
    pub unavailable_reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyHistogramConfig {
    pub unit: String,
    pub highest_trackable_ns: u64,
    pub sub_buckets_per_power_of_two: u32,
    pub quantile_method: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyBucket {
    pub upper_bound_ns: u64,
    pub count: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommitLatencyDistribution {
    pub config: LatencyHistogramConfig,
    pub sample_count: u64,
    pub exact_min_ns: u64,
    pub exact_max_ns: u64,
    #[serde(with = "u128_decimal")]
    pub exact_sum_ns: u128,
    pub buckets: Vec<LatencyBucket>,
    pub p50_upper_bound_ns: u64,
    pub p95_upper_bound_ns: u64,
    pub p99_upper_bound_ns: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SustainedEdgeRate {
    pub committed_edges: u64,
    #[serde(with = "u128_decimal")]
    pub elapsed_ns: u128,
    pub edges_per_second: f64,
}

mod u128_decimal {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &u128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u128, D::Error> {
        let value = String::deserialize(deserializer)?;
        if value.is_empty()
            || (value.len() > 1 && value.starts_with('0'))
            || !value.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(serde::de::Error::custom("u128 decimal is noncanonical"));
        }
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct WholeRunMeasurements {
    pub scope: MeasurementScope,
    pub started_utc: UtcBoundary,
    pub finished_utc: UtcBoundary,
    pub sustained_edge_rate: SustainedEdgeRate,
    pub commit_latency: CommitLatencyDistribution,
    pub counter_source: CounterSource,
    pub counters: CounterDelta,
    pub process_write_amplification: AmplificationRatio,
    pub device_write_amplification: AmplificationRatio,
}

pub(crate) struct MeasurementSession {
    database_path: PathBuf,
    source: CounterSource,
    before: CounterSnapshot,
    started_utc: UtcBoundary,
    started: Instant,
    latencies: CommitLatencyRecorder,
}

impl MeasurementSession {
    pub(crate) fn start(database_path: &Path, device_name: &str) -> Result<Self, String> {
        let source = resolve_source(database_path, device_name)?;
        let before = read_snapshot(database_path, &source)?;
        let started_utc = utc_now()?;
        Ok(Self {
            database_path: database_path.to_path_buf(),
            source,
            before,
            started_utc,
            started: Instant::now(),
            latencies: CommitLatencyRecorder::new(),
        })
    }

    pub(crate) fn record_commit(&mut self, duration: Duration) -> Result<(), String> {
        self.latencies.record(duration)
    }

    pub(crate) fn finish(
        self,
        committed_edges: u64,
        expected_physical_commits: u64,
    ) -> Result<WholeRunMeasurements, String> {
        let elapsed_ns = self.started.elapsed().as_nanos();
        if elapsed_ns == 0 {
            return Err("whole-run monotonic elapsed time is zero".into());
        }
        let finished_utc = utc_now()?;
        let after = read_snapshot(&self.database_path, &self.source)?;
        let counters = checked_delta(self.before, after)?;
        let commit_latency = self.latencies.finish(expected_physical_commits)?;
        let sustained_edge_rate = sustained_rate(committed_edges, elapsed_ns)?;
        Ok(WholeRunMeasurements {
            scope: MeasurementScope {
                schema_version: 1,
                storage_engine: "redb".into(),
                redb_version: "4.2.0".into(),
                result_purpose: "unadmitted_whole_edge_run".into(),
            },
            started_utc: self.started_utc,
            finished_utc,
            sustained_edge_rate,
            commit_latency,
            counter_source: self.source,
            process_write_amplification: amplification(
                counters.process_write_bytes,
                counters.database_storage_delta_bytes,
            )?,
            device_write_amplification: amplification(
                counters.device_write_bytes,
                counters.database_storage_delta_bytes,
            )?,
            counters,
        })
    }
}

struct CommitLatencyRecorder {
    count: u64,
    min: u64,
    max: u64,
    sum: u128,
    buckets: BTreeMap<u64, u64>,
}

impl CommitLatencyRecorder {
    fn new() -> Self {
        Self {
            count: 0,
            min: u64::MAX,
            max: 0,
            sum: 0,
            buckets: BTreeMap::new(),
        }
    }

    fn record(&mut self, duration: Duration) -> Result<(), String> {
        let ns = u64::try_from(duration.as_nanos())
            .map_err(|_| "commit latency does not fit u64 nanoseconds".to_string())?;
        if ns > HIGHEST_TRACKABLE_NS {
            return Err(format!(
                "commit latency {ns} exceeds highest trackable {HIGHEST_TRACKABLE_NS} ns"
            ));
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| "commit latency sample count overflowed".to_string())?;
        self.sum = self
            .sum
            .checked_add(u128::from(ns))
            .ok_or_else(|| "commit latency sum overflowed".to_string())?;
        self.min = self.min.min(ns);
        self.max = self.max.max(ns);
        let upper = bucket_upper(ns);
        let bucket = self.buckets.entry(upper).or_default();
        *bucket = bucket
            .checked_add(1)
            .ok_or_else(|| "commit latency bucket count overflowed".to_string())?;
        Ok(())
    }

    fn finish(self, expected_count: u64) -> Result<CommitLatencyDistribution, String> {
        if self.count == 0 {
            return Err("commit latency distribution is empty".into());
        }
        if self.count != expected_count {
            return Err(format!(
                "commit latency sample count drifted: expected {expected_count}, observed {}",
                self.count
            ));
        }
        let quantile = |percent: u64| -> Result<u64, String> {
            let rank = self
                .count
                .checked_mul(percent)
                .and_then(|value| value.checked_add(99))
                .map(|value| value / 100)
                .ok_or_else(|| "commit latency quantile rank overflowed".to_string())?;
            let mut cumulative = 0u64;
            for (&upper, &count) in &self.buckets {
                cumulative = cumulative
                    .checked_add(count)
                    .ok_or_else(|| "commit latency cumulative count overflowed".to_string())?;
                if cumulative >= rank {
                    return Ok(upper);
                }
            }
            Err("commit latency quantile rank was not found".into())
        };
        let p50 = quantile(50)?;
        let p95 = quantile(95)?;
        let p99 = quantile(99)?;
        Ok(CommitLatencyDistribution {
            config: LatencyHistogramConfig {
                unit: "nanoseconds".into(),
                highest_trackable_ns: HIGHEST_TRACKABLE_NS,
                sub_buckets_per_power_of_two: SUB_BUCKETS,
                quantile_method: "upper_bound_of_bucket".into(),
            },
            sample_count: self.count,
            exact_min_ns: self.min,
            exact_max_ns: self.max,
            exact_sum_ns: self.sum,
            buckets: self
                .buckets
                .into_iter()
                .map(|(upper_bound_ns, count)| LatencyBucket {
                    upper_bound_ns,
                    count,
                })
                .collect(),
            p50_upper_bound_ns: p50,
            p95_upper_bound_ns: p95,
            p99_upper_bound_ns: p99,
        })
    }
}

pub(crate) fn bucket_upper(ns: u64) -> u64 {
    if ns == 0 {
        return 0;
    }
    let base = 1u64 << ns.ilog2();
    let subdivisions = u64::from(SUB_BUCKETS).min(base);
    let width = base / subdivisions;
    let slot = (ns - base) / width;
    base.saturating_add((slot + 1).saturating_mul(width))
        .saturating_sub(1)
        .min(HIGHEST_TRACKABLE_NS)
}

pub(crate) fn bucket_lower(upper: u64) -> Option<u64> {
    if bucket_upper(upper) != upper {
        return None;
    }
    if upper == 0 {
        return Some(0);
    }
    let base = 1u64 << upper.ilog2();
    let subdivisions = u64::from(SUB_BUCKETS).min(base);
    let width = base / subdivisions;
    Some(base + ((upper - base) / width) * width)
}

fn utc_now() -> Result<UtcBoundary, String> {
    let value = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("UTC boundary is before Unix epoch: {error}"))?;
    Ok(UtcBoundary {
        unix_seconds: value.as_secs(),
        subsecond_nanos: value.subsec_nanos(),
    })
}

fn sustained_rate(committed_edges: u64, elapsed_ns: u128) -> Result<SustainedEdgeRate, String> {
    if elapsed_ns == 0 {
        return Err("whole-run monotonic elapsed time is zero".into());
    }
    let edges_per_second = crate::artifact::stable_json_f64(
        committed_edges as f64 * 1_000_000_000f64 / elapsed_ns as f64,
    )?;
    if !edges_per_second.is_finite() {
        return Err("sustained edge rate is not finite".into());
    }
    Ok(SustainedEdgeRate {
        committed_edges,
        elapsed_ns,
        edges_per_second,
    })
}

fn resolve_source(database_path: &Path, requested_device: &str) -> Result<CounterSource, String> {
    if requested_device.is_empty() || requested_device.trim() != requested_device {
        return Err("device name must be non-empty and have no surrounding whitespace".into());
    }
    let canonical = database_path
        .canonicalize()
        .map_err(|error| format!("database path cannot be canonicalized: {error}"))?;
    if !canonical
        .metadata()
        .map_err(|error| format!("database metadata unavailable: {error}"))?
        .is_file()
    {
        return Err("database counter target is not a regular file".into());
    }
    let mountinfo = std::fs::read_to_string(MOUNTINFO_PATH).map_err(|error| {
        format!("device scope unavailable: cannot read {MOUNTINFO_PATH}: {error}")
    })?;
    let (major, minor) = resolve_mount(&mountinfo, &canonical)?;
    let diskstats = std::fs::read_to_string(DISKSTATS_PATH)
        .map_err(|error| format!("device write-bytes counter unavailable: {error}"))?;
    parse_diskstats(&diskstats, requested_device, major, minor)?;
    Ok(CounterSource {
        process_path: PROCESS_IO_PATH.into(),
        diskstats_path: DISKSTATS_PATH.into(),
        device_name: requested_device.into(),
        major,
        minor,
        sector_bytes: SECTOR_BYTES,
        scope: "whole_device_may_include_unrelated_writes".into(),
    })
}

fn read_snapshot(path: &Path, source: &CounterSource) -> Result<CounterSnapshot, String> {
    let process = std::fs::read_to_string(PROCESS_IO_PATH)
        .map_err(|error| format!("process write-bytes counter unavailable: {error}"))?;
    let process_write_bytes = parse_process_io(&process)?;
    let diskstats = std::fs::read_to_string(DISKSTATS_PATH)
        .map_err(|error| format!("device write-bytes counter unavailable: {error}"))?;
    let device_sectors_written =
        parse_diskstats(&diskstats, &source.device_name, source.major, source.minor)?;
    let device_write_bytes = device_sectors_written
        .checked_mul(SECTOR_BYTES)
        .ok_or_else(|| "device sector-to-byte conversion overflowed".to_string())?;
    let database_file_bytes = path
        .metadata()
        .map_err(|error| format!("database size unavailable: {error}"))?
        .len();
    Ok(CounterSnapshot {
        process_write_bytes,
        device_sectors_written,
        device_write_bytes,
        database_file_bytes,
    })
}

fn parse_process_io(input: &str) -> Result<u64, String> {
    let values = input
        .lines()
        .filter_map(|line| line.strip_prefix("write_bytes:"))
        .map(|value| {
            value.trim().parse::<u64>().map_err(|_| {
                "process write-bytes counter unavailable: malformed write_bytes".to_string()
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    match values.as_slice() {
        [value] => Ok(*value),
        [] => Err("process write-bytes counter unavailable: missing write_bytes".into()),
        _ => Err("process write-bytes counter unavailable: duplicate write_bytes".into()),
    }
}

fn parse_diskstats(input: &str, device: &str, major: u32, minor: u32) -> Result<u64, String> {
    let mut matches = Vec::new();
    for line in input.lines() {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        if fields.get(2).copied() != Some(device) {
            continue;
        }
        if fields.len() < 10 {
            return Err(format!("device counter row for {device:?} is truncated"));
        }
        let row_major = fields[0]
            .parse::<u32>()
            .map_err(|_| "device counter row has malformed major".to_string())?;
        let row_minor = fields[1]
            .parse::<u32>()
            .map_err(|_| "device counter row has malformed minor".to_string())?;
        if row_major != major || row_minor != minor {
            return Err(format!(
                "device {device:?} scope mismatch: requested {major}:{minor}, observed {row_major}:{row_minor}"
            ));
        }
        matches.push(
            fields[9]
                .parse::<u64>()
                .map_err(|_| "device sectors-written counter is malformed".to_string())?,
        );
    }
    match matches.as_slice() {
        [value] => Ok(*value),
        [] => Err(format!(
            "device write-bytes counter unavailable for {device:?}"
        )),
        _ => Err(format!(
            "device write-bytes counter is ambiguous for {device:?}"
        )),
    }
}

fn resolve_mount(input: &str, path: &Path) -> Result<(u32, u32), String> {
    let mut candidates = Vec::new();
    for line in input.lines() {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        let Some(separator) = fields.iter().position(|field| *field == "-") else {
            return Err("device scope unavailable: malformed mountinfo row".into());
        };
        if separator < 6 || fields.len() < separator + 4 {
            return Err("device scope unavailable: malformed mountinfo row".into());
        }
        let (major, minor) = fields[2]
            .split_once(':')
            .ok_or_else(|| "device scope unavailable: malformed mount major:minor".to_string())?;
        let mount = PathBuf::from(decode_mount_field(fields[4])?);
        if path.starts_with(&mount) {
            candidates.push((
                mount.as_os_str().len(),
                major.parse::<u32>(),
                minor.parse::<u32>(),
            ));
        }
    }
    let longest = candidates
        .iter()
        .map(|candidate| candidate.0)
        .max()
        .ok_or_else(|| "device scope unavailable: database has no mountinfo match".to_string())?;
    let matches = candidates
        .into_iter()
        .filter(|candidate| candidate.0 == longest)
        .collect::<Vec<_>>();
    if matches.len() != 1 {
        return Err("device scope unavailable: ambiguous longest mountinfo match".into());
    }
    let (_, major, minor) = matches.into_iter().next().unwrap();
    Ok((
        major.map_err(|_| "device scope has malformed major".to_string())?,
        minor.map_err(|_| "device scope has malformed minor".to_string())?,
    ))
}

fn decode_mount_field(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' {
            if index + 3 >= bytes.len() {
                return Err("device scope has truncated mountinfo escape".into());
            }
            let decoded = match &bytes[index + 1..index + 4] {
                b"040" => b' ',
                b"011" => b'\t',
                b"012" => b'\n',
                b"134" => b'\\',
                _ => return Err("device scope has unsupported mountinfo escape".into()),
            };
            output.push(decoded);
            index += 4;
        } else {
            output.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(output).map_err(|_| "device scope mount path is not UTF-8".into())
}

fn checked_delta(before: CounterSnapshot, after: CounterSnapshot) -> Result<CounterDelta, String> {
    let subtract = |name: &str, old: u64, new: u64| {
        new.checked_sub(old).ok_or_else(|| {
            format!("{name} decreased ({old} -> {new}); counter reset or inconsistent snapshots")
        })
    };
    let process_write_bytes = subtract(
        "process write-bytes counter",
        before.process_write_bytes,
        after.process_write_bytes,
    )?;
    let device_sectors = subtract(
        "device sectors-written counter",
        before.device_sectors_written,
        after.device_sectors_written,
    )?;
    let device_write_bytes = subtract(
        "device write-bytes counter",
        before.device_write_bytes,
        after.device_write_bytes,
    )?;
    if device_write_bytes
        != device_sectors
            .checked_mul(SECTOR_BYTES)
            .ok_or_else(|| "device delta sector-to-byte conversion overflowed".to_string())?
    {
        return Err("device sector and byte deltas disagree".into());
    }
    let database_storage_delta_bytes = subtract(
        "database file size",
        before.database_file_bytes,
        after.database_file_bytes,
    )?;
    Ok(CounterDelta {
        before,
        after,
        process_write_bytes,
        device_write_bytes,
        database_storage_delta_bytes,
    })
}

fn amplification(numerator: u64, denominator: u64) -> Result<AmplificationRatio, String> {
    let (ratio, unavailable_reason) = if denominator == 0 {
        (None, Some("zero_database_storage_delta".into()))
    } else {
        let ratio = crate::artifact::stable_json_f64(numerator as f64 / denominator as f64)?;
        if !ratio.is_finite() {
            return Err("write amplification is not finite".into());
        }
        (Some(ratio), None)
    };
    Ok(AmplificationRatio {
        numerator_bytes: numerator,
        denominator_database_storage_delta_bytes: denominator,
        ratio,
        unavailable_reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_is_bounded_ordered_and_ranked() {
        let mut recorder = CommitLatencyRecorder::new();
        for ns in [0, 1, 2, 3, 16, 17, 31, 32, 1_000, 1_000] {
            recorder.record(Duration::from_nanos(ns)).unwrap();
        }
        let result = recorder.finish(10).unwrap();
        assert_eq!(
            (
                result.sample_count,
                result.exact_min_ns,
                result.exact_max_ns
            ),
            (10, 0, 1_000)
        );
        assert_eq!(result.exact_sum_ns, 2_102);
        assert!(result
            .buckets
            .windows(2)
            .all(|pair| pair[0].upper_bound_ns < pair[1].upper_bound_ns));
        assert_eq!(result.p50_upper_bound_ns, 16);
        assert_eq!(result.p95_upper_bound_ns, 1_023);
        assert_eq!(result.p99_upper_bound_ns, 1_023);
        assert!(CommitLatencyRecorder::new()
            .finish(0)
            .unwrap_err()
            .contains("empty"));
        let mut range = CommitLatencyRecorder::new();
        range
            .record(Duration::from_nanos(HIGHEST_TRACKABLE_NS))
            .unwrap();
        assert_eq!(range.finish(1).unwrap().exact_max_ns, HIGHEST_TRACKABLE_NS);
        let mut wrong = CommitLatencyRecorder::new();
        wrong.record(Duration::from_nanos(1)).unwrap();
        assert!(wrong.finish(2).unwrap_err().contains("drifted"));
        let mut count_overflow = CommitLatencyRecorder::new();
        count_overflow.count = u64::MAX;
        assert!(count_overflow
            .record(Duration::ZERO)
            .unwrap_err()
            .contains("count"));
        let mut sum_overflow = CommitLatencyRecorder::new();
        sum_overflow.sum = u128::MAX;
        assert!(sum_overflow
            .record(Duration::from_nanos(1))
            .unwrap_err()
            .contains("sum"));
        let mut bucket_overflow = CommitLatencyRecorder::new();
        bucket_overflow.buckets.insert(0, u64::MAX);
        assert!(bucket_overflow
            .record(Duration::ZERO)
            .unwrap_err()
            .contains("bucket"));
        let mut rank_overflow = CommitLatencyRecorder::new();
        rank_overflow.count = u64::MAX;
        rank_overflow.min = 0;
        rank_overflow.buckets.insert(0, u64::MAX);
        assert!(rank_overflow.finish(u64::MAX).unwrap_err().contains("rank"));
        let mut over_range = CommitLatencyRecorder::new();
        assert!(over_range
            .record(Duration::from_nanos(HIGHEST_TRACKABLE_NS + 1))
            .unwrap_err()
            .contains("exceeds"));
    }

    #[test]
    fn process_and_diskstats_parsers_fail_closed_and_preserve_real_zero() {
        assert_eq!(parse_process_io("write_bytes: 0\n").unwrap(), 0);
        assert!(parse_process_io("read_bytes: 0\n").is_err());
        assert!(parse_process_io("write_bytes: nope\n").is_err());
        assert!(parse_process_io("write_bytes: 1\nwrite_bytes: 2\n").is_err());
        let row = "259 1 nvme1n1 0 0 0 0 0 0 42 0";
        assert_eq!(parse_diskstats(row, "nvme1n1", 259, 1).unwrap(), 42);
        assert!(parse_diskstats("", "nvme1n1", 259, 1).is_err());
        assert!(parse_diskstats("259 1 nvme1n1 0", "nvme1n1", 259, 1).is_err());
        assert!(parse_diskstats("bad 1 nvme1n1 0 0 0 0 0 0 1", "nvme1n1", 259, 1).is_err());
        assert!(parse_diskstats("259 bad nvme1n1 0 0 0 0 0 0 1", "nvme1n1", 259, 1).is_err());
        assert!(parse_diskstats("259 1 nvme1n1 0 0 0 0 0 0 bad", "nvme1n1", 259, 1).is_err());
        assert!(parse_diskstats(row, "nvme1n1", 259, 2).is_err());
        assert!(parse_diskstats(&format!("259 1 nvme1n1 0\n{row}"), "nvme1n1", 259, 1).is_err());
        assert!(parse_diskstats(&format!("{row}\n{row}"), "nvme1n1", 259, 1).is_err());
    }

    #[test]
    fn mount_resolution_is_component_aware_and_decodes_escapes() {
        let input = "1 0 8:1 / / rw - ext4 /dev/root rw\n2 1 259:1 / /bench rw - ext4 /dev/nvme1n1 rw\n3 1 7:1 / /bench-other rw - ext4 /dev/loop1 rw";
        assert_eq!(
            resolve_mount(input, Path::new("/bench/db.redb")).unwrap(),
            (259, 1)
        );
        assert_eq!(decode_mount_field("/a\\040b").unwrap(), "/a b");
        assert!(decode_mount_field("/a\\999b").is_err());
        assert!(resolve_mount("1 0 8:1 / / rw", Path::new("/x")).is_err());
        assert!(resolve_mount(
            "1 0 8:1 / /bench rw - ext4 /dev/a rw\n2 0 8:2 / /bench rw - ext4 /dev/b rw",
            Path::new("/bench/db")
        )
        .is_err());
        assert!(resolve_mount(
            "2 1 259:1 / /bench rw - ext4 /dev/nvme1n1 rw",
            Path::new("/outside/db")
        )
        .is_err());
    }

    #[test]
    fn sustained_rate_retains_exact_operands_and_rejects_zero_elapsed() {
        let rate = sustained_rate(25, 2_000_000_000).unwrap();
        assert_eq!(rate.committed_edges, 25);
        assert_eq!(rate.elapsed_ns, 2_000_000_000);
        assert_eq!(rate.edges_per_second, 12.5);
        assert!(sustained_rate(1, 0).unwrap_err().contains("zero"));
    }

    fn snapshot(process: u64, sectors: u64, file: u64) -> CounterSnapshot {
        CounterSnapshot {
            process_write_bytes: process,
            device_sectors_written: sectors,
            device_write_bytes: sectors * SECTOR_BYTES,
            database_file_bytes: file,
        }
    }

    #[test]
    fn deltas_reject_resets_and_distinguish_genuine_zero_growth() {
        assert!(checked_delta(snapshot(2, 1, 1), snapshot(1, 1, 1)).is_err());
        assert!(checked_delta(snapshot(1, 2, 1), snapshot(1, 1, 1)).is_err());
        assert!(checked_delta(snapshot(1, 1, 2), snapshot(1, 1, 1)).is_err());
        let zero = checked_delta(snapshot(1, 1, 1), snapshot(1, 1, 1)).unwrap();
        assert_eq!(zero.process_write_bytes, 0);
        let ratio = amplification(0, zero.database_storage_delta_bytes).unwrap();
        assert_eq!(ratio.ratio, None);
        assert_eq!(
            ratio.unavailable_reason.as_deref(),
            Some("zero_database_storage_delta")
        );
        assert_eq!(amplification(20, 10).unwrap().ratio, Some(2.0));
    }
}
