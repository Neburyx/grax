//! Bounded, transport-neutral capability inspection data.
//!
//! This module owns representation invariants only. It deliberately contains no shipped facts,
//! support status, or capability registry; those belong to the engine producer.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Maximum entries in one capability inspection snapshot.
pub const MAX_CAPABILITY_ENTRIES: usize = 64;
/// Maximum encoded bytes in one capability identifier.
pub const MAX_CAPABILITY_ID_BYTES: usize = 128;
/// Maximum metadata pairs in one capability entry.
pub const MAX_CAPABILITY_METADATA_ENTRIES: usize = 8;
/// Maximum encoded bytes in one metadata key.
pub const MAX_CAPABILITY_METADATA_KEY_BYTES: usize = 64;
/// Maximum encoded bytes in one metadata value.
pub const MAX_CAPABILITY_METADATA_VALUE_BYTES: usize = 256;

const CAPABILITY_ID_ALPHABET_EXTRA: &[u8] = b"._-";

/// Content-free capability representation failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CapabilityFormatError {
    InvalidIdentifier,
    InvalidMetadata,
    DuplicateIdentifier,
    EntryCountExceeded,
}

impl fmt::Display for CapabilityFormatError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidIdentifier => "invalid capability identifier",
            Self::InvalidMetadata => "invalid capability metadata",
            Self::DuplicateIdentifier => "duplicate capability identifier",
            Self::EntryCountExceeded => "capability entry count exceeded",
        })
    }
}

impl std::error::Error for CapabilityFormatError {}

/// A bounded stable capability identifier.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CapabilityId(String);

impl CapabilityId {
    /// Validate and own a capability identifier.
    pub fn parse(value: &str) -> Result<Self, CapabilityFormatError> {
        let valid = !value.is_empty()
            && value.len() <= MAX_CAPABILITY_ID_BYTES
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || CAPABILITY_ID_ALPHABET_EXTRA.contains(&byte)
            });
        if valid {
            Ok(Self(value.to_owned()))
        } else {
            Err(CapabilityFormatError::InvalidIdentifier)
        }
    }

    /// Return the canonical identifier text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Bounded, deterministically ordered capability metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct CapabilityMetadata(BTreeMap<String, String>);

impl CapabilityMetadata {
    /// Validate raw allowlisted metadata pairs before canonicalizing their order.
    pub fn new(
        entries: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, CapabilityFormatError> {
        let mut canonical = BTreeMap::new();
        for (key, value) in entries {
            if canonical.len() >= MAX_CAPABILITY_METADATA_ENTRIES
                || key.is_empty()
                || key.len() > MAX_CAPABILITY_METADATA_KEY_BYTES
                || value.len() > MAX_CAPABILITY_METADATA_VALUE_BYTES
                || canonical.insert(key, value).is_some()
            {
                return Err(CapabilityFormatError::InvalidMetadata);
            }
        }
        Ok(Self(canonical))
    }

    /// Return metadata in canonical key order.
    pub fn entries(&self) -> &BTreeMap<String, String> {
        &self.0
    }
}

/// One bounded capability inspection entry.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CapabilityEntry {
    id: CapabilityId,
    metadata: CapabilityMetadata,
}

impl CapabilityEntry {
    /// Pair a validated identifier with validated metadata.
    pub fn new(id: CapabilityId, metadata: CapabilityMetadata) -> Self {
        Self { id, metadata }
    }

    /// The stable capability identifier.
    pub fn id(&self) -> &CapabilityId {
        &self.id
    }

    /// The bounded allowlisted metadata.
    pub fn metadata(&self) -> &CapabilityMetadata {
        &self.metadata
    }
}

/// One bounded capability snapshot in deterministic identifier order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct CapabilitySnapshot(Vec<CapabilityEntry>);

impl CapabilitySnapshot {
    /// Validate, canonicalize, and own a complete snapshot.
    pub fn new(mut entries: Vec<CapabilityEntry>) -> Result<Self, CapabilityFormatError> {
        if entries.len() > MAX_CAPABILITY_ENTRIES {
            return Err(CapabilityFormatError::EntryCountExceeded);
        }
        entries.sort_by(|left, right| left.id.cmp(&right.id));
        let mut seen = BTreeSet::new();
        for entry in &entries {
            if !seen.insert(entry.id.clone()) {
                return Err(CapabilityFormatError::DuplicateIdentifier);
            }
        }
        Ok(Self(entries))
    }

    /// Return entries in canonical identifier order.
    pub fn entries(&self) -> &[CapabilityEntry] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str) -> CapabilityEntry {
        CapabilityEntry::new(
            CapabilityId::parse(id).expect("valid test id"),
            CapabilityMetadata::default(),
        )
    }

    #[test]
    fn capability_identifier_enforces_exact_bounds_and_alphabet() {
        let exact = "a".repeat(MAX_CAPABILITY_ID_BYTES);
        assert_eq!(CapabilityId::parse(&exact).unwrap().as_str(), exact);
        for invalid in [
            String::new(),
            "a".repeat(MAX_CAPABILITY_ID_BYTES + 1),
            "cap/a".into(),
        ] {
            assert_eq!(
                CapabilityId::parse(&invalid),
                Err(CapabilityFormatError::InvalidIdentifier)
            );
        }
    }

    #[test]
    fn capability_metadata_enforces_exact_bounds() {
        let mut exact = BTreeMap::new();
        for index in 0..MAX_CAPABILITY_METADATA_ENTRIES {
            exact.insert(
                format!(
                    "{index:02}{}",
                    "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES - 2)
                ),
                "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES),
            );
        }
        assert_eq!(
            CapabilityMetadata::new(exact.clone()).unwrap().entries(),
            &exact
        );

        let mut too_many = exact;
        too_many.insert("extra".into(), String::new());
        for invalid in [
            too_many.into_iter().collect::<Vec<_>>(),
            vec![(String::new(), String::new())],
            vec![(
                "k".repeat(MAX_CAPABILITY_METADATA_KEY_BYTES + 1),
                String::new(),
            )],
            vec![(
                "key".into(),
                "v".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1),
            )],
            vec![
                ("duplicate".into(), "first".into()),
                ("duplicate".into(), "second".into()),
            ],
        ] {
            assert_eq!(
                CapabilityMetadata::new(invalid),
                Err(CapabilityFormatError::InvalidMetadata)
            );
        }
    }

    #[test]
    fn capability_snapshot_orders_entries_and_rejects_duplicates_and_overflow() {
        let snapshot = CapabilitySnapshot::new(vec![entry("cap.z"), entry("cap.a")]).unwrap();
        assert_eq!(
            snapshot
                .entries()
                .iter()
                .map(|entry| entry.id().as_str())
                .collect::<Vec<_>>(),
            ["cap.a", "cap.z"]
        );
        assert_eq!(
            CapabilitySnapshot::new(vec![entry("cap.a"), entry("cap.a")]),
            Err(CapabilityFormatError::DuplicateIdentifier)
        );
        let exact = (0..MAX_CAPABILITY_ENTRIES)
            .map(|index| entry(&format!("cap.entry.{index:03}")))
            .collect();
        assert!(CapabilitySnapshot::new(exact).is_ok());
        let too_many = (0..=MAX_CAPABILITY_ENTRIES)
            .map(|index| entry(&format!("cap.entry.{index:03}")))
            .collect();
        assert_eq!(
            CapabilitySnapshot::new(too_many),
            Err(CapabilityFormatError::EntryCountExceeded)
        );
    }

    #[test]
    fn capability_failures_retain_no_rejected_content() {
        const SENTINEL: &str = "password.correct-horse-battery-staple";
        let error = CapabilityId::parse(&format!("bad/{SENTINEL}")).unwrap_err();
        let rendered = format!("{error:?} {error}");
        assert!(!rendered.contains(SENTINEL));
        assert!(!rendered.contains("correct-horse"));
    }
}
