use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use grax_storage::{resident_size, Availability};
use serde_json::{json, Value};

use super::{write_line, RunError};

type Reader<'a> = Box<dyn FnMut() -> Option<u64> + 'a>;

pub(super) struct Probe<'a> {
    resident: Reader<'a>,
    folder: Reader<'a>,
    now_ms: Box<dyn FnMut() -> u64 + 'a>,
    folder_read_ms: Option<u64>,
    started_ms: u64,
}

impl<'a> Probe<'a> {
    pub(super) fn of(store: &'a Path) -> Self {
        Probe {
            resident: Box::new(|| match resident_size() {
                Ok(Availability::Available(bytes)) => Some(bytes),
                _ => None,
            }),
            folder: Box::new(|| folder_bytes(store).ok()),
            now_ms: Box::new(|| {
                let since = SystemTime::now().duration_since(UNIX_EPOCH);
                since.map_or(0, |since| since.as_millis() as u64)
            }),
            folder_read_ms: None,
            started_ms: 0,
        }
    }

    /// Writes the start line, then stamps the operation's actual start, which the caller begins at
    /// once. Later records carry that stamp, since the line's flush may take long.
    pub(super) fn start(&mut self, out: &mut dyn Write) -> Result<(), RunError> {
        let mut line = self.stamp(json!({"event": "operation_start"}), true);
        line["at_ms"] = json!((self.now_ms)());
        write_line(out, line)?;
        self.started_ms = (self.now_ms)();
        Ok(())
    }

    /// Stamps a step record. The completing step's observation also becomes the `end` line.
    pub(super) fn boundary(&mut self, record: Value, end: &mut Value) -> Value {
        let last = record["outcome"] == "completed";
        let mut record = self.stamp(record, last);
        record["started_ms"] = json!(self.started_ms);
        if last {
            *end = json!({"event": "operation_end", "at_ms": record["at_ms"],
                "started_ms": record["started_ms"],
                "resident": record["resident"], "folder": record["folder"]});
        }
        record
    }

    /// Returns `record` stamped with the readings. The folder, which takes longer to read, is left out
    /// within a second of its last reading unless `with_folder` asks for it.
    fn stamp(&mut self, mut record: Value, with_folder: bool) -> Value {
        let at_ms = (self.now_ms)();
        let shown = |reading: Option<u64>| reading.map_or(json!("unread"), |bytes| json!(bytes));
        record["at_ms"] = json!(at_ms);
        record["resident"] = shown((self.resident)());
        if with_folder || self.folder_read_ms.is_none_or(|last| at_ms >= last + 1_000) {
            self.folder_read_ms = Some(at_ms);
            record["folder"] = shown((self.folder)());
        }
        record
    }
}

fn folder_bytes(folder: &Path) -> io::Result<u64> {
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
    use super::*;
    use grax_testkit::TemporaryDatabaseTarget;
    use std::cell::Cell;

    struct SlowFlush<'a>(&'a Cell<u64>, Vec<u8>);

    impl Write for SlowFlush<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.1.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.set(self.0.get() + 200);
            Ok(())
        }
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
            now_ms: Box::new(|| clock.get()),
            folder_read_ms: None,
            started_ms: 0,
        };
        let mut out = SlowFlush(&clock, Vec::new());
        probe.start(&mut out).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&out.1).unwrap(),
            json!({"event": "operation_start", "at_ms": 600, "resident": 7, "folder": 1})
        );
        let mut end = Value::Null;
        let completed = json!({"outcome": "completed"});
        assert_eq!(
            [
                probe.boundary(json!({}), &mut end),
                probe.boundary(json!({}), &mut end),
                probe.boundary(completed, &mut end),
            ],
            [
                json!({"at_ms": 800, "started_ms": 800, "resident": "unread"}),
                json!({"at_ms": 1_400, "started_ms": 800, "resident": 8, "folder": "unread"}),
                json!({"outcome": "completed", "at_ms": 2_000, "started_ms": 800, "resident": 9,
                    "folder": 2}),
            ]
        );
        assert_eq!(
            end,
            json!({"event": "operation_end", "at_ms": 2_000, "started_ms": 800, "resident": 9,
                "folder": 2})
        );
        let mut reserved = TemporaryDatabaseTarget::reserve("index-run-size").unwrap();
        let nested = reserved.path().to_owned();
        fs::create_dir(&nested).unwrap();
        fs::create_dir(nested.join("inner")).unwrap();
        fs::write(nested.join("inner/b"), [0; 5]).unwrap();
        assert_eq!(folder_bytes(&nested).unwrap(), 5);
        fs::remove_dir_all(nested).unwrap();
        reserved.cleanup().unwrap();
    }
}
