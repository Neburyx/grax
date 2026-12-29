//! The last reading of every series, and its rendering as text.

use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use grax_query::QueryThreads;

use super::catalogue::{Group, Kind, Metric, Signal, ENGINE, METRICS, UNIMPLEMENTED};
use super::memory::HighWater;
use super::readiness;
use crate::host_log::LogCounts;
use crate::readiness::ReadinessSnapshot;

/// How long a read may be out before its group is shown as timed out.
pub(super) const READ_LIMIT: Duration = Duration::from_secs(10);

/// Why a series has no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reason {
    NotSampled,
    ReadFailed,
    TimedOut,
    UnsupportedPlatform,
    /// A stored row the figure depends on cannot be read.
    UnreadableRows,
    /// More rows than one read walks.
    RowBudget,
    /// The store takes no new read now, as during a compaction.
    Busy,
}

impl Reason {
    fn label(self) -> &'static str {
        match self {
            Self::NotSampled => "not_sampled",
            Self::ReadFailed => "read_failed",
            Self::TimedOut => "timed_out",
            Self::UnsupportedPlatform => "unsupported_platform",
            Self::UnreadableRows => "unreadable_rows",
            Self::RowBudget => "row_budget",
            Self::Busy => "busy",
        }
    }
}

/// What was last read for one series. A value that could not be read is a reason, never a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reading {
    Value(u64),
    /// A value that leaves part of what it names uncounted.
    Partial(u64),
    /// A time in milliseconds, shown in seconds.
    Millis(u64),
    Unavailable(Reason),
    /// The series names something that is not so now: it has no sample and nothing to explain.
    DoesNotApply,
}

/// One group's readings, in catalogue order.
struct Sample {
    observed: Option<Instant>,
    /// When the read of this group now under way began.
    reading_since: Option<Instant>,
    readings: Vec<Reading>,
}

/// Holds one reading for each series of the catalogue, so it never grows.
pub(super) struct Registry {
    samples: Mutex<[Sample; Group::ALL.len()]>,
    /// Kept here to outlast each read.
    pub(super) high_water: HighWater,
    /// Read at each render.
    pub(super) log: OnceLock<LogCounts>,
    /// Read at each render.
    pub(super) query_threads: OnceLock<Arc<QueryThreads>>,
}

fn series_of(group: Group) -> impl Iterator<Item = Signal> {
    METRICS
        .iter()
        .filter(move |metric| metric.group == group)
        .flat_map(|metric| metric.series.iter().map(|series| series.signal))
}

fn index(group: Group) -> usize {
    match group {
        Group::Engine => 0,
        Group::Files => 1,
        Group::Index => 2,
        Group::Process => 3,
        Group::Recovery => 4,
        Group::Health => 5,
        Group::Readiness => 6,
        Group::Log => 7,
        Group::QueryThreads => 8,
    }
}

impl Registry {
    pub(super) fn new() -> Self {
        Self {
            high_water: HighWater::default(),
            log: OnceLock::new(),
            query_threads: OnceLock::new(),
            samples: Mutex::new(Group::ALL.map(|group| {
                Sample {
                    observed: None,
                    reading_since: None,
                    readings: series_of(group)
                        .map(|_| Reading::Unavailable(Reason::NotSampled))
                        .collect(),
                }
            })),
        }
    }

    /// The samples. No change to them can panic part way, so they stay whole even if a holder of
    /// the lock panicked.
    fn samples(&self) -> MutexGuard<'_, [Sample; Group::ALL.len()]> {
        self.samples.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records that a read of `group` began at `began`. It is under way until it publishes, fails
    /// or [ends](Self::end).
    pub(super) fn begin(&self, group: Group, began: Instant) {
        self.samples()[index(group)].reading_since = Some(began);
    }

    /// Records that no read of `group` is under way.
    pub(super) fn end(&self, group: Group) {
        self.samples()[index(group)].reading_since = None;
    }

    /// When the oldest read still under way began.
    pub(super) fn reading_since(&self) -> Option<Instant> {
        let samples = self.samples();
        samples
            .iter()
            .filter_map(|sample| sample.reading_since)
            .min()
    }

    /// Replaces every reading of `group` with what `read` gives for it, observed at `observed`.
    /// `read` runs outside the lock. When every series that [shows a read](Signal::shows_a_read)
    /// failed to read, the group fails as a whole instead and keeps the time of its last
    /// observation. Its other values are withdrawn with it though they could be had, as the group
    /// has one age.
    pub(super) fn publish(
        &self,
        group: Group,
        observed: Instant,
        read: impl FnMut(Signal) -> Reading,
    ) {
        let readings: Vec<_> = series_of(group).map(read).collect();
        let failed = Reading::Unavailable(Reason::ReadFailed);
        let mut evidence = series_of(group)
            .zip(&readings)
            .filter(|(signal, _)| signal.shows_a_read());
        if evidence.all(|(_, reading)| *reading == failed) {
            return self.fail(group, Reason::ReadFailed);
        }
        self.samples()[index(group)] = Sample {
            observed: Some(observed),
            reading_since: None,
            readings,
        };
    }

    /// Withdraws every value of `group` for `reason`. The time of its last observation stays, so
    /// its age goes on growing.
    pub(super) fn fail(&self, group: Group, reason: Reason) {
        let sample = &mut self.samples()[index(group)];
        sample.reading_since = None;
        sample.readings.fill(Reading::Unavailable(reason));
    }

    /// [`render_with`](Self::render_with) without a readiness answer.
    #[cfg(test)]
    pub(super) fn render(&self, now: Instant) -> String {
        self.render_with(now, None)
    }

    /// The exposition of every metric, with ages and reads under way measured to `now`. A group
    /// whose read has been out for [`READ_LIMIT`] shows no value. The groups that `readiness`
    /// carries are taken from it here and not stored, so one exposition holds one answer.
    pub(super) fn render_with(
        &self,
        now: Instant,
        readiness: Option<&ReadinessSnapshot>,
    ) -> String {
        // Copied out, so the lock is held neither while formatting nor for long.
        let (mut ages, mut readings): (Vec<_>, Vec<_>) = self
            .samples()
            .iter()
            .map(|sample| {
                let age = sample
                    .observed
                    .map(|observed| now.saturating_duration_since(observed));
                let mut readings = sample.readings.clone();
                let out = sample
                    .reading_since
                    .map(|began| now.saturating_duration_since(began));
                if out.is_some_and(|out| out >= READ_LIMIT) {
                    readings.fill(Reading::Unavailable(Reason::TimedOut));
                }
                (age, readings.into_iter())
            })
            .unzip();
        if let Some(readiness) = readiness {
            for group in Group::ALL {
                if let Some((observed, answered)) = answered(group, readiness) {
                    ages[index(group)] =
                        observed.map(|observed| now.saturating_duration_since(observed));
                    readings[index(group)] = answered.into_iter();
                }
            }
        }

        if let Some(log) = self.log.get() {
            ages[index(Group::Log)] = Some(Duration::ZERO);
            readings[index(Group::Log)] = vec![
                Reading::Value(log.dropped.count()),
                Reading::Value(log.lost.count()),
            ]
            .into_iter();
        }
        if let Some(threads) = self.query_threads.get() {
            ages[index(Group::QueryThreads)] = Some(Duration::ZERO);
            readings[index(Group::QueryThreads)] = vec![
                Reading::Value(u64::try_from(threads.in_use()).unwrap_or(u64::MAX)),
                Reading::Value(threads.unserved()),
            ]
            .into_iter();
        }

        let mut out = String::new();
        let mut unavailable = Vec::new();
        let mut partial = Vec::new();
        header(
            &mut out,
            "store_engine_info",
            "gauge",
            "The storage engine.",
        );
        sample(&mut out, "store_engine_info", &[("engine", ENGINE)], 1);

        for metric in METRICS {
            header(&mut out, metric.name, type_name(metric), metric.help);
            let group = &mut readings[index(metric.group)];
            for (series, reading) in metric.series.iter().zip(group) {
                match reading {
                    Reading::Value(value) => sample(&mut out, metric.name, series.labels, value),
                    Reading::Millis(millis) => {
                        let seconds = format!("{}.{:03}", millis / 1000, millis % 1000);
                        sample(&mut out, metric.name, series.labels, seconds);
                    }
                    Reading::Partial(value) => {
                        sample(&mut out, metric.name, series.labels, value);
                        partial.push((metric.name, series_label(series.labels)));
                    }
                    Reading::Unavailable(reason) => {
                        unavailable.push((metric.name, series_label(series.labels), reason));
                    }
                    Reading::DoesNotApply => {}
                }
            }
        }

        let name = "store_sample_age_seconds";
        header(
            &mut out,
            name,
            "gauge",
            "Seconds since the group was last observed. A group never observed has none.",
        );
        for (group, age) in Group::ALL.into_iter().zip(ages) {
            if let Some(age) = age {
                let age = format!("{:.3}", age.as_secs_f64());
                sample(&mut out, name, &[("group", group.label())], age);
            }
        }

        let name = "store_metric_unavailable";
        header(&mut out, name, "gauge", "1 for a series with no value now.");
        for (metric, series, reason) in &unavailable {
            let labels = [
                ("metric", *metric),
                ("series", series.as_str()),
                ("reason", reason.label()),
            ];
            sample(&mut out, name, &labels, 1);
        }

        let name = "store_metric_partial";
        header(
            &mut out,
            name,
            "gauge",
            "1 for a series whose value leaves something uncounted.",
        );
        for (metric, series) in &partial {
            let labels = [("metric", *metric), ("series", series.as_str())];
            sample(&mut out, name, &labels, 1);
        }

        let name = "store_signal_unimplemented";
        header(
            &mut out,
            name,
            "gauge",
            "1 for a signal that is not published at all.",
        );
        for signal in UNIMPLEMENTED {
            sample(&mut out, name, &[("signal", signal)], 1);
        }
        out
    }
}

/// The readings of `group` that `readiness` gives, and when what they rest on was observed, if the
/// group has an age. `None` if the group is not read from it, or if it holds no observation for the
/// group yet.
fn answered(
    group: Group,
    readiness: &ReadinessSnapshot,
) -> Option<(Option<Instant>, Vec<Reading>)> {
    match group {
        Group::Health => {
            let last = readiness.last_reading?;
            // The evaluated health, which lets go of an old reading; the last one's own does not.
            let health = readiness.evaluation.assessment.health;
            let readings = series_of(group).map(|signal| match signal {
                Signal::HealthState(state) => Reading::Value(u64::from(state == health)),
                Signal::BackgroundErrors => last
                    .background_errors
                    .map_or(Reading::Unavailable(Reason::ReadFailed), Reading::Value),
                _ => Reading::Unavailable(Reason::NotSampled),
            });
            Some((Some(last.observed_at), readings.collect()))
        }
        // Nothing here is stored, so it has no age.
        Group::Readiness => {
            let readings = series_of(group).map(|signal| readiness::reading(readiness, signal));
            Some((None, readings.collect()))
        }
        Group::Engine
        | Group::Files
        | Group::Index
        | Group::Process
        | Group::Recovery
        | Group::Log
        | Group::QueryThreads => None,
    }
}

fn type_name(metric: &Metric) -> &'static str {
    match metric.kind {
        Kind::Gauge => "gauge",
        Kind::Counter => "counter",
    }
}

/// A series' whole label tuple written one way: `name=value` in name order, joined by commas.
fn series_label(labels: &[(&str, &str)]) -> String {
    labels
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Writing to a `String` cannot fail, so the results of `write!` are dropped.
pub(super) fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let help = help.replace('\\', r"\\").replace('\n', r"\n");
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

pub(super) fn sample(
    out: &mut String,
    name: &str,
    labels: &[(&str, &str)],
    value: impl std::fmt::Display,
) {
    out.push_str(name);
    for (position, (label, text)) in labels.iter().enumerate() {
        let open = if position == 0 { '{' } else { ',' };
        let text = text
            .replace('\\', r"\\")
            .replace('"', "\\\"")
            .replace('\n', r"\n");
        let _ = write!(out, "{open}{label}=\"{text}\"");
    }
    if !labels.is_empty() {
        out.push('}');
    }
    let _ = writeln!(out, " {value}");
}
