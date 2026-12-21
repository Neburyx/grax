//! The thresholds a database is configured with for judging how close its accounted memory is to
//! its bounds. They are validated with the rest of the memory configuration at every create and
//! open and retained for the life of the handle.

/// Percentages of a bound at which accounted memory counts as nearing it. Each is between 1 and
/// 100 inclusive, so a threshold is a warning at or below its bound and never above it.
///
/// Library configuration only: nothing stores these in the database, so each create or open
/// supplies its own. The defaults are provisional and not derived from any measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PressureThresholds {
    /// Governed use as a percentage of the governor's ceiling.
    pub governed_percent: u8,
    /// Write-buffer manager usage as a percentage of its limit.
    pub write_buffer_percent_of_limit: u8,
    /// Shared block cache usage as a percentage of its capacity.
    pub cache_percent_of_capacity: u8,
    /// Pinned (unevictable) cache usage as a percentage of the cache capacity.
    pub pinned_percent_of_capacity: u8,
}

impl PressureThresholds {
    pub const DEFAULT_GOVERNED_PERCENT: u8 = 80;
    pub const DEFAULT_WRITE_BUFFER_PERCENT_OF_LIMIT: u8 = 100;
    pub const DEFAULT_CACHE_PERCENT_OF_CAPACITY: u8 = 100;
    pub const DEFAULT_PINNED_PERCENT_OF_CAPACITY: u8 = 50;

    /// The first field outside 1 to 100, named.
    pub(crate) fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("governed_percent", self.governed_percent),
            (
                "write_buffer_percent_of_limit",
                self.write_buffer_percent_of_limit,
            ),
            ("cache_percent_of_capacity", self.cache_percent_of_capacity),
            (
                "pinned_percent_of_capacity",
                self.pinned_percent_of_capacity,
            ),
        ] {
            if !(1..=100).contains(&value) {
                return Err(format!(
                    "pressure threshold {name} ({value}) must be between 1 and 100"
                ));
            }
        }
        Ok(())
    }
}

impl Default for PressureThresholds {
    fn default() -> Self {
        PressureThresholds {
            governed_percent: Self::DEFAULT_GOVERNED_PERCENT,
            write_buffer_percent_of_limit: Self::DEFAULT_WRITE_BUFFER_PERCENT_OF_LIMIT,
            cache_percent_of_capacity: Self::DEFAULT_CACHE_PERCENT_OF_CAPACITY,
            pinned_percent_of_capacity: Self::DEFAULT_PINNED_PERCENT_OF_CAPACITY,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::PressureThresholds;

    #[test]
    fn defaults_are_the_documented_values_and_valid() {
        let d = PressureThresholds::default();
        assert_eq!(
            (
                d.governed_percent,
                d.write_buffer_percent_of_limit,
                d.cache_percent_of_capacity,
                d.pinned_percent_of_capacity
            ),
            (80, 100, 100, 50)
        );
        assert!(d.validate().is_ok());
    }

    #[test]
    fn each_field_is_checked_at_both_ends_and_named() {
        type Set = fn(&mut PressureThresholds, u8);
        let setters: [(&str, Set); 4] = [
            ("governed_percent", |t, v| t.governed_percent = v),
            ("write_buffer_percent_of_limit", |t, v| {
                t.write_buffer_percent_of_limit = v
            }),
            ("cache_percent_of_capacity", |t, v| {
                t.cache_percent_of_capacity = v
            }),
            ("pinned_percent_of_capacity", |t, v| {
                t.pinned_percent_of_capacity = v
            }),
        ];
        for (name, set) in setters {
            for ok in [1u8, 100] {
                let mut t = PressureThresholds::default();
                set(&mut t, ok);
                assert!(t.validate().is_ok(), "{name}={ok}");
            }
            for bad in [0u8, 101, 255] {
                let mut t = PressureThresholds::default();
                set(&mut t, bad);
                let text = t.validate().unwrap_err();
                assert!(
                    text.contains(name) && text.contains(&bad.to_string()),
                    "{text}"
                );
            }
        }
    }
}
