use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use super::limits::{Limits, STEP_TIME};
use super::{check, write_line, RunError};

type Reader<'a> = Box<dyn FnMut() -> Option<u64> + 'a>;
/// The sample time the stop marker holds, if there is one.
type Marker<'a> = Box<dyn FnMut() -> Result<Option<u64>, RunError> + 'a>;

pub(super) struct Probe<'a> {
    resident: Reader<'a>,
    folder: Reader<'a>,
    /// Read when the folder is, so the timed interval gains at most one reading a second.
    memory: Box<dyn FnMut() -> Value + 'a>,
    now_ms: Box<dyn FnMut() -> u64 + 'a>,
    marker: Marker<'a>,
    limits: Limits,
    folder_read_ms: Option<u64>,
    started_ms: u64,
    end: Option<Value>,
}

impl<'a> Probe<'a> {
    pub(super) fn of(
        store: &'a Path,
        limits: Limits,
        memory: Box<dyn FnMut() -> Value + 'a>,
    ) -> Self {
        Probe {
            resident: Box::new(|| {
                let status = fs::read_to_string("/proc/self/status").ok()?;
                status_bytes(&status, "VmRSS:")
            }),
            folder: Box::new(|| folder_bytes(store).ok()),
            memory,
            now_ms: Box::new(|| {
                let since = SystemTime::now().duration_since(UNIX_EPOCH);
                since.map_or(0, |since| since.as_millis() as u64)
            }),
            marker: Box::new(|| stop_marker(&store.with_extension("stop"))),
            limits,
            folder_read_ms: None,
            started_ms: 0,
            end: None,
        }
    }

    /// Writes the start line, then stamps the operation's actual start, which the caller begins at
    /// once. Later records carry that stamp, since the line's flush may take long.
    pub(super) fn start(&mut self, out: &mut dyn Write) -> Result<(), RunError> {
        let mut line = self.stamp(json!({"event": "operation_start"}), true);
        line["at_ms"] = json!((self.now_ms)());
        let over = self.limits.over(&line);
        write_line(out, line)?;
        if !over.is_empty() {
            let names = over.join(", ");
            return Err(check(format!(
                "{names} over the limit at the start reading"
            )));
        }
        self.started_ms = (self.now_ms)();
        Ok(())
    }

    /// Stamps a step record and lists the limits it is over. Also returns the limit the run stops
    /// at, if any; a step over its own time limit does not stop it. The observation of a boundary
    /// that ends the run also becomes the `end` line.
    pub(super) fn boundary(
        &mut self,
        record: Value,
    ) -> (Value, Result<Option<&'static str>, RunError>) {
        let last = record["outcome"] == "completed" || record["event"] == "unconfirmed_step";
        let mut record = self.stamp(record, last);
        record["started_ms"] = json!(self.started_ms);
        let mut over = self.limits.over(&record);
        // A marker sampled before the start or after this boundary's stamp is not about it.
        let at_ms = record["at_ms"].as_u64().unwrap_or(0);
        let stop = (self.marker)().map(|sampled| {
            if sampled.is_some_and(|at| (self.started_ms..=at_ms).contains(&at)) {
                over.push("stop_marker");
            }
            over.iter().copied().find(|&name| name != STEP_TIME)
        });
        if !over.is_empty() {
            record["over"] = json!(over);
        }
        if last || !matches!(stop, Ok(None)) {
            if record["folder"].is_null() {
                record["folder"] = shown((self.folder)());
                record["memory"] = (self.memory)();
            }
            self.end = Some(end_line(&record));
        }
        (record, stop)
    }

    /// The line that ends the timed interval: the observation of the boundary that ended the run,
    /// or a new one when the run failed outside a boundary.
    pub(super) fn end(&mut self, operation_us: u64) -> Value {
        self.end.take().unwrap_or_else(|| {
            let mut now = self.stamp(json!({ "operation_us": operation_us }), true);
            now["started_ms"] = json!(self.started_ms);
            end_line(&now)
        })
    }

    /// Returns `record` stamped with the readings. The folder, which takes longer to read, is left out
    /// within a second of its last reading unless `with_folder` asks for it.
    fn stamp(&mut self, mut record: Value, with_folder: bool) -> Value {
        let at_ms = (self.now_ms)();
        record["at_ms"] = json!(at_ms);
        record["resident"] = shown((self.resident)());
        if with_folder || self.folder_read_ms.is_none_or(|last| at_ms >= last + 1_000) {
            self.folder_read_ms = Some(at_ms);
            record["folder"] = shown((self.folder)());
            record["memory"] = (self.memory)();
        }
        record
    }
}

pub(super) fn shown(reading: Option<u64>) -> Value {
    reading.map_or(json!("unread"), |bytes| json!(bytes))
}

fn end_line(observed: &Value) -> Value {
    json!({"event": "operation_end", "at_ms": observed["at_ms"],
        "started_ms": observed["started_ms"], "operation_us": observed["operation_us"],
        "resident": observed["resident"], "folder": observed["folder"],
        "memory": observed["memory"]})
}

fn stop_marker(path: &Path) -> Result<Option<u64>, RunError> {
    let unreadable = |why: &dyn std::fmt::Display| check(format!("unreadable stop marker: {why}"));
    match fs::read_to_string(path) {
        Ok(text) => text.trim().parse().map(Some).map_err(|e| unreadable(&e)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(unreadable(&error)),
    }
}

/// The line of a process status that starts with `name`, in bytes.
pub(super) fn status_bytes(status: &str, name: &str) -> Option<u64> {
    let line = status.lines().find_map(|line| line.strip_prefix(name))?;
    let kibibytes: u64 = line.trim().strip_suffix(" kB")?.trim().parse().ok()?;
    kibibytes.checked_mul(1024)
}

/// The summed lengths of the files of a store, which may be a folder or one file.
fn folder_bytes(folder: &Path) -> io::Result<u64> {
    let top = fs::metadata(folder)?;
    if !top.is_dir() {
        return Ok(top.len());
    }
    let mut total = 0;
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        match entry.metadata() {
            Ok(found) if found.is_dir() => total += folder_bytes(&entry.path())?,
            Ok(found) => total += found.len(),
            // The engine removed the file between the listing and the look.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::super::tests::SlowFlush;
    use super::super::{drive, engine};
    use super::*;
    use grax_storage::{SegmentOutcome, StorageError};
    use grax_testkit::TemporaryDatabaseTarget;
    use std::cell::Cell;

    const ROOMY: Limits = Limits {
        step_us: 10,
        operation_us: 1_200,
        resident_bytes: 100,
        folder_bytes: 100,
    };

    /// A probe with a clock that reads 50, a folder of 1 byte and the given memory and marker.
    fn probe<'a>(resident: u64, marker: &'a Cell<u64>) -> Probe<'a> {
        Probe {
            resident: Box::new(move || Some(resident)),
            folder: Box::new(|| Some(1)),
            memory: Box::new(|| json!("m")),
            now_ms: Box::new(|| 50),
            marker: Box::new(|| Ok(Some(marker.get()))),
            limits: ROOMY,
            folder_read_ms: None,
            started_ms: 0,
            end: None,
        }
    }

    #[test]
    fn memory_is_read_from_the_status_line_or_not_at_all() {
        let status = "Name:\tx\nVmRSS:\t    12 kB\nThreads:\t1\n";
        assert_eq!(status_bytes(status, "VmRSS:"), Some(12 * 1024));
        for bad in ["", "VmRSS: 12\n", "VmRSS: x kB\n", "VmSize: 12 kB\n"] {
            assert_eq!(status_bytes(bad, "VmRSS:"), None, "{bad}");
        }
    }

    #[test]
    fn a_start_reading_over_a_limit_fails_the_run() {
        let marker = Cell::new(0);
        assert!(probe(100, &marker).start(&mut io::sink()).is_ok());
        assert_eq!(probe(1, &marker).end(7)["operation_us"], 7);
        let error = probe(101, &marker).start(&mut io::sink()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "resident over the limit at the start reading"
        );
    }

    #[test]
    fn a_marker_from_before_the_start_is_ignored_and_a_later_one_stops_the_run() {
        let marker = Cell::new(49);
        let mut probe = probe(1, &marker);
        probe.start(&mut io::sink()).unwrap();
        let (record, stop) = probe.boundary(json!({}));
        assert!(record["over"].is_null() && stop.unwrap().is_none());
        marker.set(51);
        assert!(probe.boundary(json!({"outcome": "completed"})).0["over"].is_null());
        marker.set(50);
        let (record, stop) = probe.boundary(json!({}));
        assert_eq!(record["over"], json!(["stop_marker"]));
        assert_eq!(stop.unwrap(), Some("stop_marker"));
    }

    #[test]
    fn a_recorded_breach_stands_when_a_storage_error_follows() {
        let marker = Cell::new(0);
        let mut probe = probe(1, &marker);
        probe.start(&mut io::sink()).unwrap();
        let mut steps = 0;
        let mut out = Vec::new();
        let step = || {
            steps += 1;
            let read = match steps {
                1 => Ok(512),
                _ => Err(RunError::Storage(StorageError::Corrupt("gone".into()))),
            };
            Ok((SegmentOutcome::Progressed, read, 11))
        };
        let result = drive(&mut out, || 0, |line| probe.boundary(line), step);
        assert!(matches!(result, Err(RunError::Storage(_))));
        let lines: Vec<Value> = serde_json::Deserializer::from_slice(&out)
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(lines[0]["over"], json!([STEP_TIME]));
        assert_eq!(lines[1]["event"], "unconfirmed_step");
        assert_eq!(
            (&lines[1]["elapsed_us"], &lines[1]["over"]),
            (&json!(11), &lines[0]["over"])
        );
        assert_eq!(probe.end(9_000)["operation_us"], lines[1]["operation_us"]);
    }

    #[test]
    fn a_stop_is_decided_on_elapsed_time_and_observed_before_its_record_is_written() {
        let clock = Cell::new(50);
        let marker = Cell::new(0);
        let mut probe = probe(1, &marker);
        probe.now_ms = Box::new(|| clock.get());
        probe.start(&mut io::sink()).unwrap();
        let mut out = SlowFlush(&clock, Vec::new());
        let step = || Ok((SegmentOutcome::Progressed, Ok(512), 0));
        let result = drive(&mut out, || 1_201, |line| probe.boundary(line), step);
        assert!(matches!(
            result,
            Err(RunError::Stopped {
                limit: "operation_time"
            })
        ));
        assert_eq!(
            probe.end(9_000),
            json!({"event": "operation_end", "at_ms": 50, "started_ms": 50, "operation_us": 1_201,
                "resident": 1, "folder": 1, "memory": "m"})
        );
    }

    #[test]
    fn boundaries_are_stamped_and_the_folder_is_read_at_most_once_a_second() {
        // Each memory reading takes 600 ms, so a stamp shows whether it preceded its readings.
        let clock = Cell::new(0);
        let mut resident = [Some(7), None, Some(8), Some(9)].into_iter();
        let mut folder = [Some(1), None, Some(2)].into_iter();
        let mut probe = Probe {
            resident: Box::new(|| {
                clock.set(clock.get() + 600);
                resident.next().unwrap()
            }),
            folder: Box::new(|| folder.next().unwrap()),
            memory: Box::new(|| json!("m")),
            now_ms: Box::new(|| clock.get()),
            marker: Box::new(|| Ok(None)),
            limits: ROOMY,
            folder_read_ms: None,
            started_ms: 0,
            end: None,
        };
        let mut out = SlowFlush(&clock, Vec::new());
        probe.start(&mut out).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&out.1).unwrap(),
            json!({"event": "operation_start", "storage_engine": engine::NAME, "at_ms": 600,
                "resident": 7, "folder": 1, "memory": "m"})
        );
        let completed = json!({"outcome": "completed"});
        assert_eq!(
            [json!({}), json!({}), completed].map(|record| probe.boundary(record).0),
            [
                json!({"at_ms": 800, "started_ms": 800, "resident": "unread"}),
                json!({"at_ms": 1_400, "started_ms": 800, "resident": 8, "folder": "unread",
                    "memory": "m"}),
                json!({"outcome": "completed", "at_ms": 2_000, "started_ms": 800, "resident": 9,
                    "folder": 2, "memory": "m"}),
            ]
        );
        assert_eq!(
            probe.end(0),
            json!({"event": "operation_end", "at_ms": 2_000, "started_ms": 800, "operation_us": null,
                "resident": 9,
                "folder": 2, "memory": "m"})
        );
        let mut reserved = TemporaryDatabaseTarget::reserve("index-run-size").unwrap();
        let nested = reserved.path().to_owned();
        fs::create_dir(&nested).unwrap();
        fs::create_dir(nested.join("inner")).unwrap();
        fs::write(nested.join("inner/b"), [0; 5]).unwrap();
        assert_eq!(folder_bytes(&nested).unwrap(), 5);
        fs::write(nested.join("c"), [0; 2]).unwrap();
        assert_eq!(folder_bytes(&nested).unwrap(), 7);
        assert_eq!(folder_bytes(&nested.join("inner/b")).unwrap(), 5);
        assert!(folder_bytes(&nested.join("absent")).is_err());
        fs::remove_dir_all(nested).unwrap();
        reserved.cleanup().unwrap();
    }
}
