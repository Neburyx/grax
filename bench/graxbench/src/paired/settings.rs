//! What a run asks of a store and what each arm says the store then has.

use std::fmt;

use grax_storage::WriteLimits;
use serde::{Deserialize, Serialize};

/// The settings a run names. An arm ignores, and reports as inapplicable, what its engine has not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Requested {
    pub store_cache_bytes: usize,
    pub total_ceiling_bytes: usize,
    pub write_buffer_percent: u8,
    pub log_flush_trigger_bytes: u64,
}

impl Requested {
    /// The product's defaults around the given store cache.
    pub fn defaults(store_cache_bytes: usize) -> Self {
        Requested {
            store_cache_bytes,
            total_ceiling_bytes: 1 << 30,
            write_buffer_percent: 25,
            log_flush_trigger_bytes: 512 << 20,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    /// The value the arm passed; nothing reads it back from the running store.
    Configured(u64),
    /// Read from the running store.
    Observed(u64),
}

/// A setting's name and what the store has, or why its engine has no such setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setting(pub &'static str, pub Result<Reading, &'static str>);

impl fmt::Display for Setting {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = self.0;
        match self.1 {
            Ok(Reading::Configured(value)) => write!(out, "setting {name} configured {value}"),
            Ok(Reading::Observed(value)) => write!(out, "setting {name} observed {value}"),
            Err(reason) => write!(out, "setting {name} inapplicable {reason}"),
        }
    }
}

/// A [`Setting`] as a record holds it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingRecord {
    pub name: String,
    pub value: SettingValue,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingValue {
    Configured(u64),
    Observed(u64),
    Inapplicable(String),
}

impl From<&Setting> for SettingRecord {
    fn from(setting: &Setting) -> Self {
        SettingRecord {
            name: setting.0.into(),
            value: match setting.1 {
                Ok(Reading::Configured(value)) => SettingValue::Configured(value),
                Ok(Reading::Observed(value)) => SettingValue::Observed(value),
                Err(reason) => SettingValue::Inapplicable(reason.into()),
            },
        }
    }
}

/// Refuses a store that has something else than was asked for. `actual` is `None` when the store
/// does not say.
pub fn confirm(name: &str, expected: u64, actual: Option<u64>) -> Result<(), String> {
    if actual == Some(expected) {
        return Ok(());
    }
    Err(format!(
        "setting {name}: expected {expected}, the store has {actual:?}"
    ))
}

/// The product's write limits, which both arms use and neither can read back.
pub fn write_limits(limits: &WriteLimits) -> [Setting; 6] {
    [
        ("max_write_mutations", limits.max_write_mutations),
        ("max_write_bytes", limits.max_write_bytes),
        ("max_detach_relationships", limits.max_detach_relationships),
        ("max_open_read_txns", limits.max_open_read_txns),
        ("max_write_waiters", limits.max_write_waiters as u64),
        (
            "max_index_job_history",
            u64::from(limits.max_index_job_history),
        ),
    ]
    .map(|(name, value)| Setting(name, Ok(Reading::Configured(value))))
}

#[cfg(test)]
pub(super) mod tests {
    use super::{super::tests::Scratch, *};
    use crate::arm;

    /// Both builds' settings, written out.
    pub(in crate::paired) fn written_out() -> String {
        let rocks = arm::ARM == "rocksdb";
        let mut text = String::from(
            "setting store_cache_bytes observed 33554432\n\
             setting total_ceiling_bytes observed 1073741824\n",
        );
        for (name, value) in [
            ("write_buffer_percent", "configured 25"),
            ("write_buffer_limit_bytes", "configured 8388608"),
            ("family_write_buffer_bytes", "configured 262144"),
            ("log_flush_trigger_bytes", "configured 536870912"),
        ] {
            let value = if rocks {
                value.to_owned()
            } else {
                let reason = if name.starts_with("log") {
                    "redb keeps no write-ahead log"
                } else {
                    "redb has no write buffers"
                };
                format!("inapplicable {reason}")
            };
            text += &format!("setting {name} {value}\n");
        }
        text += "setting max_write_mutations configured 1000000\n\
                 setting max_write_bytes configured 268435456\n\
                 setting max_detach_relationships configured 100000\n\
                 setting max_open_read_txns configured 1024\n\
                 setting max_write_waiters configured 1024\n\
                 setting max_index_job_history configured 1000\n";
        for (name, value) in [
            ("governed_percent", "observed 80"),
            ("write_buffer_percent_of_limit", "observed 100"),
            ("cache_percent_of_capacity", "observed 100"),
            ("pinned_percent_of_capacity", "observed 50"),
        ] {
            let value = if rocks {
                value
            } else {
                "inapplicable the redb build has no pressure thresholds"
            };
            text += &format!("setting {name} {value}\n");
        }
        text
    }

    #[test]
    fn a_real_store_has_the_written_out_settings() {
        let scratch = Scratch::new("settings");
        let path = scratch.0.join("store");
        let requested = Requested::defaults(32 << 20);
        drop(arm::create(&path, &requested).unwrap());
        let database = arm::open(&path, &requested).unwrap();
        let settings = arm::effective(&database, &path, &requested).unwrap();
        let lines: String = settings.iter().map(|line| format!("{line}\n")).collect();
        assert_eq!(lines, written_out());
    }

    #[test]
    fn a_store_that_differs_or_does_not_say_is_refused() {
        assert_eq!(confirm("x", 7, Some(7)), Ok(()));
        for actual in [Some(6), Some(8), None] {
            assert!(confirm("x", 7, actual).is_err(), "{actual:?}");
        }
    }
}
