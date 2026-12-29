//! `grax-index` — the planner-facing `Index` trait (ADR-023): seek strategies, predicate→scan,
//! cardinality, and DDL. It **consumes** `grax-storage`'s `OrderKey` codec (does not redefine it),
//! keeping the storage↔index cycle broken (ADR-012). Node-only property indexes in v1 (ADR-059).
//!
//! **Slice 3 (this milestone):** [`prop_seek`] — the scalar property index's seek surface against
//! `prop_index` (P3 scope items 2/7/8), plus the now predicate-aware [`Index::cardinality`]. Reads
//! only: rows are manually registered via `grax-storage`'s catalog/`prop_index` primitives (Slice
//! 3's own tests, or a later slice's DDL); this slice does not yet wire the Coordinator's per-mutation
//! diffing (Slice 4) or DDL orchestration (Slice 6). [`label_seek`] (Slice 2) is unchanged.
#![forbid(unsafe_code)]

mod label;
mod prop;

pub use label::{label_seek, LabelSeek};
pub use prop::{
    prepare_encoded_eq_seek, prepare_prop_seek, prepare_selected_prop_seek, prop_seek,
    selected_index_status, PrepareOutcome, PreparedPropSeek, PropIndex, PropSeek, RangeBound,
    SelectedIndexStatus,
};

use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::{Generation, IndexId};
use std::collections::HashMap;
use std::ops::Bound;

/// Index-layer errors.
///
/// `Storage` owns the real, typed [`grax_storage::StorageError`] cause (Phase 5 Slice 05e2b) — never
/// a formatted `String`. `#[from]` gives the standard [`std::error::Error::source`] chain for free,
/// so a caller (or a test) recovers the original storage classification/payload rather than only a
/// display string that had already discarded it. `Encoding` is unchanged — it is not a storage cause
/// and keeps its own stable classification.
#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("index encoding error: {0}")]
    Encoding(String),
    #[error("storage error: {0}")]
    Storage(#[from] grax_storage::StorageError),
}

impl IndexError {
    /// Exhaustive, no wildcard: a future `IndexError` variant must be classified here to compile.
    /// The storage arm delegates to [`grax_storage::StorageError::code`] rather than duplicating its
    /// arms or collapsing every storage failure into `IndexEncodingError`/`InternalError`.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            IndexError::Encoding(_) => grax_core::ErrorCode::IndexEncodingError,
            IndexError::Storage(source) => source.code(),
        }
    }
}

/// Identifies a v1 node property index `(label, property)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IndexKey {
    pub label: LabelId,
    pub prop: PropKeyId,
}

/// The exact physical generation selected for one logical property-index key. Planning retains this
/// value so execution can validate the same ADR-060 generation instead of silently following a
/// replacement registered under the same `(label, property)` definition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SelectedIndex {
    pub key: IndexKey,
    pub index_id: IndexId,
    pub generation: Generation,
}

/// A property-index seek predicate (P3 scope item 7). It describes a *range* over the index's
/// total order, not full query-predicate semantics (no `!=`, no boolean combinators). A seek
/// yields no entry its predicate is false for, so the executor may leave untested what the
/// predicate proves; it tests every other filter as a residual.
#[derive(Clone, Debug)]
pub enum Predicate {
    /// Equality — `1` and `1.0` both match via `OrderKey`'s unified numeric domain.
    Eq(Value),
    /// An ordered range, either end open, closed, or unbounded.
    Range { lo: Bound<Value>, hi: Bound<Value> },
    /// `STARTS WITH` a string prefix.
    Prefix(String),
}

/// The value input to a cardinality estimate (Core-P6B ADR-080, R07/R08). `Concrete` is the
/// pre-existing plan-time-known case (a literal, or any other already-resolved `Predicate`).
/// The value-free variants are for deferred predicates whose concrete value is not known until
/// execution begins. They mirror their concrete family's existing arithmetic without fabricating a
/// placeholder [`Value`]: equality uses `total / distinct`, while range and prefix use `total`.
#[derive(Clone, Copy, Debug)]
pub enum EstimateBasis<'a> {
    Concrete(&'a Predicate),
    Equality,
    Range,
    Prefix,
}

/// Planner-facing index access. Stats never change answers (ADR-062).
pub trait Index {
    /// Estimated matching-row cardinality for planning (`None` when no index/stat is available).
    /// Predicate-aware: an `Eq` (concrete or, per
    /// [`EstimateBasis::Equality`], not-yet-resolved) divides the index's total live entry count by
    /// its maintained distinct-value count; `Range`/`Prefix` (concrete or their corresponding
    /// value-free basis) use the total entry count. `None` remains a valid unavailable estimate.
    fn cardinality(&self, key: IndexKey, basis: EstimateBasis<'_>) -> Option<u64>;

    /// The entries a seek for `predicate` would read, to choose between indexes. For `Eq` the
    /// stored count of the value; otherwise the entries are counted, and the number is known only
    /// when it is under `limit`. `None` when this is not known.
    fn hits(&self, _key: IndexKey, _predicate: &Predicate, _limit: u64) -> Option<u64> {
        None
    }

    /// The most rows a seek for `value` under `key` returns, or for any one value when `value` is
    /// not known. `None` when the stored counts do not tell.
    fn rows_at_most(&self, _key: IndexKey, _value: Option<&Value>) -> Option<u64> {
        None
    }

    /// The statement's parameter values, when the caller planning it holds them.
    fn values(&self) -> Option<&HashMap<String, Value>> {
        None
    }

    /// The exact `Online` generation selected for `(label, prop)`, if one is planner-visible.
    fn selected_index(&self, key: IndexKey) -> Option<SelectedIndex>;

    /// Whether an `(label, prop)` index is `Online` and usable as a seed.
    fn is_online(&self, key: IndexKey) -> bool {
        self.selected_index(key).is_some()
    }
}
