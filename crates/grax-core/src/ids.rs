//! Strongly-typed id newtypes. Distinct types so ids cannot be mixed at compile time
//! (the `trybuild` compile-fail gate depends on this).

/// A monotonic `u64` commit counter, owned/persisted by `grax-storage` (`meta`). Only the
/// *type* lives here; the value is written inside a write txn and becomes real on commit.
pub type CommitSeq = u64;

macro_rules! id_newtype {
    ($(#[$m:meta])* $name:ident, $inner:ty, $tag:literal) => {
        $(#[$m])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[derive(serde::Serialize, serde::Deserialize)]
        pub struct $name(pub $inner);

        impl $name {
            #[inline]
            pub const fn get(self) -> $inner {
                self.0
            }
        }
        impl core::fmt::Debug for $name {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                write!(f, concat!($tag, "({})"), self.0)
            }
        }
        impl core::fmt::Display for $name {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                write!(f, "{}", self.0)
            }
        }
    };
}

id_newtype!(
    /// Node identity: dense, writer-allocated, no reuse in v1 (deletions tombstone).
    NodeId,
    u64,
    "NodeId"
);
id_newtype!(
    /// Edge identity: dense, writer-allocated, no reuse in v1.
    EdgeId,
    u64,
    "EdgeId"
);
id_newtype!(
    /// Interned label id (dictionary-backed).
    LabelId,
    u32,
    "LabelId"
);
id_newtype!(
    /// Interned relationship-type id (dictionary-backed).
    RelTypeId,
    u32,
    "RelTypeId"
);
id_newtype!(
    /// Interned property-key id (dictionary-backed).
    PropKeyId,
    u32,
    "PropKeyId"
);

/// Database lineage id (a UUID as `u128`). Generated/persisted by `grax-storage` (ADR-043);
/// `grax-core` only carries and compares it. A copied file shares one lineage/UUID.
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct DatabaseId(pub u128);

impl core::fmt::Debug for DatabaseId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "DatabaseId({:032x})", self.0)
    }
}
