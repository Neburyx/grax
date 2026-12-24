//! The store settings an index run is given, read from a file and never assumed.

use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::{check, RunError};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub total_ceiling: usize,
    pub store_cache: usize,
    pub write_buffer_percent: u8,
    pub wal_flush_trigger_bytes: u64,
    pub pressure_thresholds: Thresholds,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Thresholds {
    pub governed_percent: u8,
    pub write_buffer_percent_of_limit: u8,
    pub cache_percent_of_capacity: u8,
    pub pinned_percent_of_capacity: u8,
}

impl Settings {
    /// Reads one JSON object holding every setting and nothing else. The engine checks the ranges
    /// when the store is created, before it touches the filesystem.
    pub fn read(path: &Path) -> Result<Self, RunError> {
        let text = fs::read_to_string(path)?;
        serde_json::from_str(&text).map_err(|error| check(format!("bad settings: {error}")))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use serde_json::{json, Value};

    pub(crate) const SETTINGS: Settings = Settings {
        total_ceiling: 768 << 20,
        store_cache: 128 << 20,
        write_buffer_percent: 30,
        wal_flush_trigger_bytes: 64 << 20,
        pressure_thresholds: Thresholds {
            governed_percent: 70,
            write_buffer_percent_of_limit: 90,
            cache_percent_of_capacity: 95,
            pinned_percent_of_capacity: 40,
        },
    };

    #[test]
    fn every_setting_is_required_and_no_other_is_taken() {
        let whole = json!({
            "total_ceiling": 805_306_368,
            "store_cache": 134_217_728,
            "write_buffer_percent": 30,
            "wal_flush_trigger_bytes": 67_108_864,
            "pressure_thresholds": {
                "governed_percent": 70,
                "write_buffer_percent_of_limit": 90,
                "cache_percent_of_capacity": 95,
                "pinned_percent_of_capacity": 40,
            },
        });
        assert_eq!(json!(SETTINGS), whole);
        let parse = |value: &Value| serde_json::from_value::<Settings>(value.clone());
        assert_eq!(json!(parse(&whole).unwrap()), whole);
        for name in whole.as_object().unwrap().keys() {
            let mut short = whole.clone();
            short.as_object_mut().unwrap().remove(name);
            assert!(parse(&short).is_err(), "{name}");
        }
        for at in ["", "/pressure_thresholds"] {
            let mut long = whole.clone();
            long.pointer_mut(at).unwrap()["other"] = json!(1);
            assert!(parse(&long).is_err(), "{at}");
        }
        assert!(Settings::read(Path::new("no-such-settings")).is_err());
    }
}
