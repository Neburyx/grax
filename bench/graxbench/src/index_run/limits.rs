//! The limits an index run is held to, applied to the runner's own boundary readings.

use serde_json::Value;

/// A reading equal to its limit is within it.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub step_us: u64,
    /// Monotonic time since the operation began.
    pub operation_us: u64,
    pub resident_bytes: u64,
    pub folder_bytes: u64,
}

pub(super) const STEP_TIME: &str = "step_time";

impl Limits {
    /// The limits `record` is over. A reading that is absent or unread is over nothing.
    pub(super) fn over(&self, record: &Value) -> Vec<&'static str> {
        let read = |field: &str| record[field].as_u64().unwrap_or(0);
        [
            (STEP_TIME, read("elapsed_us"), self.step_us),
            ("operation_time", read("operation_us"), self.operation_us),
            ("resident", read("resident"), self.resident_bytes),
            ("folder", read("folder"), self.folder_bytes),
        ]
        .into_iter()
        .filter(|&(_, found, limit)| found > limit)
        .map(|(name, ..)| name)
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_reading_equal_to_its_limit_is_within_it_and_one_over_is_not() {
        let limits = Limits {
            step_us: 10,
            operation_us: 20,
            resident_bytes: 30,
            folder_bytes: 40,
        };
        let equal = json!({"elapsed_us": 10, "operation_us": 20, "resident": 30, "folder": 40});
        assert!(limits.over(&equal).is_empty());
        for (field, value, name) in [
            ("elapsed_us", 11, STEP_TIME),
            ("resident", 31, "resident"),
            ("folder", 41, "folder"),
            ("operation_us", 21, "operation_time"),
        ] {
            let mut record = equal.clone();
            record[field] = json!(value);
            assert_eq!(limits.over(&record), [name]);
        }
        assert!(limits.over(&json!({"resident": "unread"})).is_empty());
    }
}
