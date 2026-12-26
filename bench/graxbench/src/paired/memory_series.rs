//! The memory a run uses as it goes: a baseline and then samples, each written to a side file as
//! it is taken, so that a run that is killed leaves what it had read.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    thread::{self, Scope, ScopedJoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use grax_core::MemoryGovernor;
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    memory::{self, Pressure},
    record::{Figure, Figures},
    Outcome,
};
use crate::arm;

/// What differs between the two builds: how `maintain` is sampled.
#[path = "../../../paired-arms/series_arm.rs"]
mod series_arm;

/// Reads a file of the host, from any thread.
pub type Read<'a> = dyn Fn(&str) -> io::Result<String> + Sync + 'a;

/// One line of the side file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// Since the baseline, at the start of the sample's reading.
    pub at_ms: u64,
    /// The time of day of the first line, in milliseconds since 1970, to set the file beside other
    /// records; absent from every other line.
    pub wall_ms: Option<u64>,
    pub point: String,
    /// A figure that was not to be had says so. One that this sample does not take is absent.
    pub figures: Figures,
    /// Absent where the sample does not take it.
    pub pressure: Option<Result<Pressure, String>>,
}

/// What a sample holds besides where and when it was taken.
pub type Taken = (Figures, Option<Result<Pressure, String>>);

#[derive(Debug)]
pub struct Series {
    file: File,
    baseline: Instant,
    /// Until the first line has taken it.
    wall_ms: Option<u64>,
}

impl Series {
    /// Makes the file, which must not exist, with everything read from the open store as its first
    /// line.
    pub fn start(path: &Path, database: &Database, read: &Read) -> Outcome<Self> {
        let mut series = Series {
            file: File::create_new(path)?,
            baseline: Instant::now(),
            wall_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()
                .and_then(|since| u64::try_from(since.as_millis()).ok()),
        };
        series.boundary("baseline", database, read)?;
        Ok(series)
    }

    /// Everything, at a point where the caller holds the store.
    pub fn boundary(&mut self, point: &str, database: &Database, read: &Read) -> Outcome<()> {
        let at_ms = self.now_ms();
        let figures = process(database.governor(), read);
        self.record(at_ms, point, figures, arm::engine_memory(database))
    }

    /// Writes the line and then fails if the engine could not be read.
    fn record(
        &mut self,
        at_ms: u64,
        point: &str,
        figures: Figures,
        engine: Outcome<(Figures, Pressure)>,
    ) -> Outcome<()> {
        let (figures, pressure) = with_engine(figures, engine);
        let failed = pressure.as_ref().and_then(|read| read.clone().err());
        self.append(at_ms, point, (figures, pressure))?;
        failed.map_or(Ok(()), |reason| Err(reason.into()))
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.baseline.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// One write for the whole line: a process that is stopped leaves it or does not.
    fn append(&mut self, at_ms: u64, point: &str, (figures, pressure): Taken) -> io::Result<()> {
        let entry = Entry {
            at_ms,
            wall_ms: self.wall_ms.take(),
            point: point.to_owned(),
            figures,
            pressure,
        };
        let mut line = serde_json::to_vec(&entry).map_err(io::Error::other)?;
        line.push(b'\n');
        self.file.write_all(&line)
    }
}

/// The lines of a side file. A last line without its end was being written and is left out.
pub fn entries(path: &Path) -> Outcome<Vec<Entry>> {
    let text = fs::read_to_string(path)?;
    let whole = text.split_inclusive('\n');
    whole
        .filter(|line| line.ends_with('\n'))
        .map(|line| Ok(serde_json::from_str(line)?))
        .collect()
}

/// What can be read without the store: the host's figures and the governor's.
pub fn process(governor: &MemoryGovernor, read: &Read) -> Figures {
    let mut figures = memory::host(read);
    for (name, value) in [
        ("governor_cap_bytes", governor.cap()),
        ("governor_in_use_bytes", governor.in_use()),
    ] {
        let value = value as u64;
        figures.insert(name.into(), Figure::Measured { value });
    }
    figures
}

/// Adds what was read of the engine. A read that failed marks every name of the engine's as failed
/// and stands, with its error, in place of the pressure.
pub fn with_engine(mut figures: Figures, engine: Outcome<(Figures, Pressure)>) -> Taken {
    let pressure = match engine {
        Ok((engine, pressure)) => {
            figures.extend(engine);
            Ok(pressure)
        }
        Err(error) => {
            let reason = error.to_string();
            for name in memory::ENGINE_FIGURES {
                let reason = reason.clone();
                figures.insert(name.into(), Figure::Failed { reason });
            }
            Err(reason)
        }
    };
    (figures, Some(pressure))
}

/// A thread that takes a sample each time one is due until it is stopped. Its caller never waits
/// for a sample but in [`Beside::stop`].
pub struct Beside<'scope> {
    points: mpsc::Sender<&'static str>,
    sampler: ScopedJoinHandle<'scope, io::Result<Series>>,
}

impl<'scope> Beside<'scope> {
    /// Samples are filed under `point` until another is named. Should the handle be dropped, the
    /// thread ends by itself.
    pub fn start<'env>(
        scope: &'scope Scope<'scope, 'env>,
        mut series: Series,
        mut point: &'static str,
        interval: Duration,
        mut take: impl FnMut() -> Taken + Send + 'scope,
    ) -> Self {
        let (points, named) = mpsc::channel();
        let sampler = scope.spawn(move || {
            let mut due = Instant::now() + interval;
            loop {
                match named.recv_timeout(due.saturating_duration_since(Instant::now())) {
                    Ok(next) => point = next,
                    Err(RecvTimeoutError::Timeout) => {
                        due = Instant::now() + interval;
                        let at_ms = series.now_ms();
                        series.append(at_ms, point, take())?;
                    }
                    Err(RecvTimeoutError::Disconnected) => return Ok(series),
                }
            }
        });
        Beside { points, sampler }
    }

    pub fn point(&self, point: &'static str) {
        // A sampler that has ended gives its error when it is stopped.
        let _ = self.points.send(point);
    }

    pub fn stop(self) -> io::Result<Series> {
        drop(self.points);
        let joined = self.sampler.join();
        joined.map_err(|_| io::Error::other("the sampling thread panicked"))?
    }
}

/// Runs `work` while another thread takes a sample before it, one every `interval`, and one after
/// it. A sample taken wholly while `work` ran is filed under `point`, any other under
/// `point-edge`.
pub fn sample_while<T>(
    series: &mut Series,
    point: &str,
    interval: Duration,
    mut take: impl FnMut() -> Taken + Send,
    work: impl FnOnce() -> T,
) -> io::Result<T> {
    let running = AtomicBool::new(false);
    let edge = format!("{point}-edge");
    thread::scope(|scope| {
        let (ready, started) = mpsc::channel();
        let (done, ended) = mpsc::channel::<()>();
        let running = &running;
        let sampler = scope.spawn(move || -> io::Result<()> {
            let mut sample = || {
                let before = running.load(Ordering::SeqCst);
                let at_ms = series.now_ms();
                let taken = take();
                let inside = before && running.load(Ordering::SeqCst);
                series.append(at_ms, if inside { point } else { &edge }, taken)
            };
            sample()?;
            // The caller may be gone, which the wait below sees.
            let _ = ready.send(());
            while ended.recv_timeout(interval) == Err(RecvTimeoutError::Timeout) {
                sample()?;
            }
            sample()
        });
        // An error here is the sampler's, which the join gives.
        let _ = started.recv();
        running.store(true, Ordering::SeqCst);
        let worked = work();
        running.store(false, Ordering::SeqCst);
        drop(done);
        sampler
            .join()
            .map_err(|_| io::Error::other("the sampling thread panicked"))??;
        Ok(worked)
    })
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };

    use super::{
        super::{memory::tests::host_answers, settings::Requested, tests::Scratch},
        *,
    };

    fn store(scratch: &Scratch) -> Database {
        arm::create(&scratch.0.join("store"), &Requested::defaults(32 << 20)).unwrap()
    }

    fn measured(entry: &Entry, name: &str) -> Option<u64> {
        match entry.figures.get(name) {
            Some(Figure::Measured { value } | Figure::Partial { value, .. }) => Some(*value),
            _ => None,
        }
    }

    #[test]
    fn the_baseline_and_each_boundary_hold_every_reading_in_order() {
        let scratch = Scratch::new("series-boundary");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        assert_eq!(entries(&side).unwrap().len(), 1);
        series.boundary("after", &database, &host_answers).unwrap();
        let read = entries(&side).unwrap();
        let points: Vec<_> = read.iter().map(|entry| entry.point.as_str()).collect();
        assert_eq!(points, ["baseline", "after"]);
        assert!(read[0].at_ms <= read[1].at_ms);
        // After the first of 2020, in milliseconds.
        assert!(read[0].wall_ms > Some(1_577_836_800_000));
        assert_eq!(read[1].wall_ms, None);
        let mut wanted: Vec<_> = memory::names()
            .filter(|name| !name.starts_with("start_"))
            .collect();
        wanted.sort_unstable();
        for entry in &read {
            assert_eq!(entry.figures.keys().collect::<Vec<_>>(), wanted);
            assert_eq!(measured(entry, "end_resident_bytes"), Some(3072));
            assert!(entry.pressure.as_ref().is_some_and(Result::is_ok));
        }
        assert!(Series::start(&side, &database, &host_answers).is_err());
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_sampler_beside_the_work_changes_its_point_without_making_the_caller_wait() {
        let scratch = Scratch::new("series-beside");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let series = Series::start(&side, &database, &host_answers).unwrap();
        let lines = || entries(&side).unwrap().len();
        let wait_for = |wanted| {
            let began = Instant::now();
            while lines() < wanted {
                assert!(began.elapsed() < Duration::from_secs(60), "no sample");
                thread::sleep(Duration::from_millis(5));
            }
        };
        let slow = Duration::from_millis(400);
        let taking = AtomicBool::new(false);
        let taking = &taking;
        thread::scope(|scope| {
            let mut sample = Series::sampler(&database, &host_answers);
            let take = move || {
                taking.store(true, Ordering::SeqCst);
                thread::sleep(slow);
                sample()
            };
            let beside = Beside::start(scope, series, "burst", Duration::from_millis(10), take);
            while !taking.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            // Named while a sample is in flight.
            let began = Instant::now();
            beside.point("reads");
            assert!(began.elapsed() < slow / 2);
            wait_for(3);
            beside.stop().unwrap();
        });
        let read = entries(&side).unwrap();
        let points: Vec<_> = read.iter().map(|entry| entry.point.as_str()).collect();
        assert_eq!(points[..3], ["baseline", "burst", "reads"]);
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_reading_not_to_be_had_is_written_as_that_and_never_as_zero() {
        let scratch = Scratch::new("series-failed");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let no_host = |_: &str| -> io::Result<String> { Err(io::ErrorKind::NotFound.into()) };
        Series::start(&side, &database, &no_host).unwrap();
        let entry = &entries(&side).unwrap()[0];
        for name in [
            "end_resident_bytes",
            "cgroup_peak_bytes",
            "cgroup_events_oom",
        ] {
            assert!(
                matches!(&entry.figures[name], Figure::Failed { reason } if !reason.is_empty()),
                "{name}"
            );
        }
        if arm::ARM == "redb" {
            for name in memory::ENGINE_FIGURES {
                assert!(
                    matches!(entry.figures[name], Figure::Inapplicable { .. }),
                    "{name}"
                );
            }
        }
        let zero = Figure::Measured { value: 0 };
        for name in ["end_resident_bytes", "peak_resident_bytes"] {
            assert_ne!(entry.figures[name], zero, "{name}");
        }
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn an_engine_that_cannot_be_read_is_written_as_failed_before_the_caller_is_told() {
        let scratch = Scratch::new("series-engine");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        let figures = process(database.governor(), &host_answers);
        let gone = Err("the engine is gone".into());
        let said = series.record(5, "after", figures, gone).unwrap_err();
        assert_eq!(said.to_string(), "the engine is gone");
        let entry = &entries(&side).unwrap()[1];
        assert_eq!((entry.at_ms, entry.point.as_str()), (5, "after"));
        let reason = "the engine is gone".to_owned();
        for name in memory::ENGINE_FIGURES {
            let failed = Figure::Failed {
                reason: reason.clone(),
            };
            assert_eq!(entry.figures[name], failed, "{name}");
        }
        assert_eq!(entry.pressure, Some(Err(reason)));
        assert_eq!(measured(entry, "end_resident_bytes"), Some(3072));
        assert_eq!(measured(entry, "governor_cap_bytes"), Some(1 << 30));
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_thread_samples_the_process_and_the_governor_while_the_work_runs() {
        let scratch = Scratch::new("series-thread");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        let governor = database.governor().clone();
        let (seen, taken) = mpsc::channel();
        let take = move || {
            let _ = seen.send(());
            (process(&governor, &host_answers), None)
        };
        // The work ends once three samples have been taken since the one before it.
        let work = || {
            for _ in 0..4 {
                taken.recv_timeout(Duration::from_secs(60)).unwrap();
            }
            7
        };
        let interval = Duration::from_millis(1);
        let worked = sample_while(&mut series, "work", interval, take, work).unwrap();
        assert_eq!(worked, 7);
        let read = entries(&side).unwrap();
        assert_eq!(read[1].point, "work-edge");
        assert_eq!(read.last().unwrap().point, "work-edge");
        let inside: Vec<_> = read.iter().filter(|entry| entry.point == "work").collect();
        assert!(inside.len() >= 2, "{}", inside.len());
        for entry in inside {
            assert_eq!(measured(entry, "governor_cap_bytes"), Some(1 << 30));
            assert!(measured(entry, "governor_in_use_bytes") >= Some(32 << 20));
            assert_eq!(measured(entry, "end_resident_file_bytes"), Some(2048));
            assert!(!entry.figures.contains_key("engine_cache_bytes"));
            assert!(entry.pressure.is_none());
        }
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_call_shorter_than_the_interval_has_a_sample_before_it_and_one_after() {
        let scratch = Scratch::new("series-short");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        let slow = Duration::from_millis(200);
        let baseline = series.baseline;
        let mut reading = Vec::new();
        let take = || {
            reading.push(baseline.elapsed().as_millis());
            thread::sleep(slow);
            (Figures::new(), None)
        };
        let hour = Duration::from_secs(3600);
        sample_while(&mut series, "work", hour, take, || ()).unwrap();
        let read = entries(&side).unwrap();
        let points: Vec<_> = read.iter().map(|entry| entry.point.as_str()).collect();
        assert_eq!(points, ["baseline", "work-edge", "work-edge"]);
        // A sample is stamped when its reading starts, not when it ends.
        assert_eq!(reading.len(), 2);
        for (entry, began) in read[1..].iter().zip(reading) {
            assert!(u128::from(entry.at_ms) <= began, "{entry:?} {began}");
        }
        assert!(read[2].at_ms >= read[1].at_ms + 200, "{read:?}");
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    #[test]
    fn a_sample_that_ends_after_the_work_is_not_filed_inside_it() {
        let scratch = Scratch::new("series-overrun");
        let database = store(&scratch);
        let side = scratch.0.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        let entered = AtomicBool::new(false);
        let (taking, taken) = mpsc::channel();
        let take = || {
            if entered.load(Ordering::SeqCst) {
                // Begun inside the work, which ends long before this does.
                let _ = taking.send(());
                thread::sleep(Duration::from_millis(200));
            }
            (Figures::new(), None)
        };
        let work = || {
            entered.store(true, Ordering::SeqCst);
            taken.recv_timeout(Duration::from_secs(60)).unwrap();
        };
        let interval = Duration::from_millis(1);
        sample_while(&mut series, "work", interval, take, work).unwrap();
        let read = entries(&side).unwrap();
        assert!(read.len() >= 4);
        assert!(read.iter().all(|entry| entry.point != "work"), "{read:?}");
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
    }

    /// Not a test of its own: the process that the next test kills. It writes a baseline and three
    /// boundaries, says so and waits.
    #[test]
    fn the_child_that_is_killed_while_it_samples() {
        let Some(folder) = std::env::var_os("PAIRED_SERIES_CHILD") else {
            return;
        };
        let folder = Path::new(&folder);
        let database = arm::create(&folder.join("store"), &Requested::defaults(32 << 20)).unwrap();
        let side = folder.join("side");
        let mut series = Series::start(&side, &database, &host_answers).unwrap();
        for point in ["one", "two", "three"] {
            series.boundary(point, &database, &host_answers).unwrap();
        }
        println!("\nwritten");
        let mut line = String::new();
        io::stdin().read_line(&mut line).unwrap();
    }

    #[test]
    fn what_was_written_survives_a_killed_process() {
        let scratch = Scratch::new("series-killed");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "paired::memory_series::tests::the_child_that_is_killed_while_it_samples",
                "--nocapture",
            ])
            .env("PAIRED_SERIES_CHILD", &scratch.0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let reached = lines.any(|line| line.unwrap() == "written");
        // Held until the child is gone, so that it cannot go on by itself.
        let held = child.stdin.take();
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        drop(held);
        assert!(reached);

        let side = scratch.0.join("side");
        let points = |read: Vec<Entry>| -> Vec<String> {
            read.into_iter().map(|entry| entry.point).collect()
        };
        let written = ["baseline", "one", "two", "three"];
        assert_eq!(points(entries(&side).unwrap()), written);
        // A line cut off in its writing is not an entry and does not lose the others.
        let mut file = File::options().append(true).open(&side).unwrap();
        file.write_all(b"{\"at_ms\":1,\"point\":\"fo").unwrap();
        assert_eq!(points(entries(&side).unwrap()), written);
        file.write_all(b"\n").unwrap();
        assert!(entries(&side).is_err());
    }
}
