//! [`prop_seek`] and [`PropIndex`] — the scalar property index's seek/cardinality surface (P3 scope
//! items 2/7/8) against `grax-storage`'s `prop_index` + catalog tables. Only `Online` generations
//! are offered: [`prop_seek`]/[`PropIndex::cardinality`] both return `None` for anything else
//! (unregistered, `Building`, `Failed`, `Dropping`), mirroring `label_seek`'s "no special coherence
//! protocol needed" reasoning. A snapshot product uses one MVCC view of catalog state and physical
//! entries; a local product reads both through the live write transaction's own-view, including
//! pending changes. Explicit-product callers preserve their backing
//! behavior through the same generic core.
//!
//! **Predicate → byte-range lowering** is this module's job, not `grax-storage`'s (ADR-012's
//! storage/index split: the codec lives in storage, seek *strategy* lives here). A predicate whose
//! own value can't be encoded (`Null`/`Bytes`/`List`/`Map`, or an oversized `STARTS WITH` prefix) is
//! **provably empty** — nothing indexable could ever match it — so it short-circuits to a seek that
//! yields zero results without touching storage, rather than surfacing as an error (ADR-050: an
//! index seek changing a query's *error* behavior vs. a full scan would be its own correctness bug).
//! An oversized ordered range endpoint is different: short stored values may still satisfy the
//! comparison, so [`prepare_prop_seek`] reports the exact unusable endpoint instead of calling the
//! predicate empty (ADR-085).

use crate::{IndexError, IndexKey, Predicate, SelectedIndex};
use grax_core::{MemoryGovernor, NodeId, Value};
use grax_storage::{order_key, tables, IndexReadProduct, IndexState, SnapshotRead};
use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Bound;

/// One end of a physical `prop_index` byte range, owning its bytes (a [`Bound`] borrowing into a
/// local can't outlive the function that built it, so this holds the bytes themselves until the
/// point of use).
#[derive(Clone, Debug)]
enum RangeEnd {
    Included(Vec<u8>),
    Excluded(Vec<u8>),
    Unbounded,
}

/// Identifies the endpoint that prevented an ordered range from being lowered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeBound {
    Lower,
    Upper,
}

/// An owned physical property-index byte range. It is deliberately opaque: storage owns the key
/// codec and this module owns predicate lowering, while callers may retain and reopen the prepared
/// range without learning either representation.
#[derive(Clone, Debug)]
pub struct PreparedPropSeek {
    lo: RangeEnd,
    hi: RangeEnd,
}

impl PreparedPropSeek {
    /// Open this prepared byte range through `view`. A prepared range owns no cursor or governor
    /// reservation, so it can be retained and opened more than once.
    /// The admission boundary, total charge and release are those of [`prop_seek`].
    pub fn open<'read, R: IndexReadProduct>(
        &self,
        view: &'read R,
        governor: Option<&MemoryGovernor>,
    ) -> Result<PropSeek<'read, R>, IndexError> {
        let cursor = view.prop_index_cursor(self.lo.as_bound(), self.hi.as_bound(), governor)?;
        Ok(PropSeek {
            cursor: Some(cursor),
        })
    }
}

/// Predicate facts produced before a property-index cursor is opened. Index availability is kept
/// separate as the outer `Option` returned by [`prepare_prop_seek`], and storage failures remain
/// [`IndexError`]s.
#[derive(Clone, Debug)]
pub enum PrepareOutcome {
    Prepared(PreparedPropSeek),
    ProvablyEmpty,
    BoundUnusable { bound: RangeBound },
}

/// Execution-view disposition of one exact generation retained by a prepared physical plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectedIndexStatus {
    Usable,
    Unavailable,
}

impl RangeEnd {
    fn as_bound(&self) -> Bound<&[u8]> {
        match self {
            RangeEnd::Included(b) => Bound::Included(b.as_slice()),
            RangeEnd::Excluded(b) => Bound::Excluded(b.as_slice()),
            RangeEnd::Unbounded => Bound::Unbounded,
        }
    }
}

/// The exclusive upper bound of every possible `prop_index` key in generation `(index_id,
/// generation)`: the next generation's own prefix (computed by treating the pair as one `u64` and
/// incrementing it), or [`RangeEnd::Unbounded`] only at the absolute `u32::MAX` ceiling of *both*
/// counters simultaneously — unreachable in practice (that ceiling is already refused by
/// [`grax_storage::WriteTxn::next_index_id`]/`next_generation`'s own checked arithmetic), but handled
/// correctly rather than assumed away.
fn generation_upper(index_id: u32, generation: u32) -> RangeEnd {
    let combined = (u64::from(index_id) << 32) | u64::from(generation);
    match combined.checked_add(1) {
        Some(next) => {
            let next_index_id = (next >> 32) as u32;
            let next_generation = next as u32;
            RangeEnd::Excluded(tables::k_gen(next_index_id, next_generation).to_vec())
        }
        None => RangeEnd::Unbounded,
    }
}

/// Lower `Value → RangeEnd, higher `Value → RangeEnd` for one end of an ordered comparison,
/// factoring the shared "encode, then pick the min- or max-`NodeId` key for that value" logic while
/// preserving the encoding failure class for the predicate-specific caller.
fn value_key(
    index_id: u32,
    generation: u32,
    v: &Value,
    node: u64,
) -> Result<Vec<u8>, order_key::OrderKeyError> {
    let enc = order_key::encode(v)?;
    Ok(tables::k_prop_index(index_id, generation, &enc, node))
}

fn type_boundary_key(index_id: u32, generation: u32, boundary: &[u8]) -> Vec<u8> {
    let mut key = tables::k_gen(index_id, generation).to_vec();
    key.extend_from_slice(boundary);
    key
}

fn range_value_key(
    index_id: u32,
    generation: u32,
    value: &Value,
    node: u64,
    bound: RangeBound,
) -> Result<Vec<u8>, RangeLoweringFailure> {
    value_key(index_id, generation, value, node).map_err(|error| match error {
        order_key::OrderKeyError::NotIndexable(_) => RangeLoweringFailure::ProvablyEmpty,
        order_key::OrderKeyError::TooLarge { .. } => RangeLoweringFailure::BoundUnusable(bound),
    })
}

enum RangeLoweringFailure {
    ProvablyEmpty,
    BoundUnusable(RangeBound),
}

fn range_failure_outcome(failure: RangeLoweringFailure) -> PrepareOutcome {
    match failure {
        RangeLoweringFailure::ProvablyEmpty => PrepareOutcome::ProvablyEmpty,
        RangeLoweringFailure::BoundUnusable(bound) => PrepareOutcome::BoundUnusable { bound },
    }
}

fn range_is_empty(lo: &RangeEnd, hi: &RangeEnd) -> bool {
    let (lo_bytes, lo_inclusive) = match lo {
        RangeEnd::Included(bytes) => (bytes.as_slice(), true),
        RangeEnd::Excluded(bytes) => (bytes.as_slice(), false),
        RangeEnd::Unbounded => return false,
    };
    let (hi_bytes, hi_inclusive) = match hi {
        RangeEnd::Included(bytes) => (bytes.as_slice(), true),
        RangeEnd::Excluded(bytes) => (bytes.as_slice(), false),
        RangeEnd::Unbounded => return false,
    };
    match lo_bytes.cmp(hi_bytes) {
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => !(lo_inclusive && hi_inclusive),
    }
}

fn prepared_outcome(lo: RangeEnd, hi: RangeEnd) -> PrepareOutcome {
    if range_is_empty(&lo, &hi) {
        PrepareOutcome::ProvablyEmpty
    } else {
        PrepareOutcome::Prepared(PreparedPropSeek { lo, hi })
    }
}

fn is_nan(value: &Value) -> bool {
    matches!(value, Value::Float(number) if number.is_nan())
}

/// The range a seek reads never holds an entry the predicate is false for, so a caller may leave
/// the predicate untested. `NaN` needs care: its key sorts above every number, but it equals
/// nothing and compares with nothing.
fn predicate_range(index_id: u32, generation: u32, predicate: &Predicate) -> PrepareOutcome {
    let asks_nan = match predicate {
        Predicate::Eq(v) => is_nan(v),
        Predicate::Range { lo, hi } => [lo, hi]
            .into_iter()
            .any(|end| matches!(end, Bound::Included(v) | Bound::Excluded(v) if is_nan(v))),
        Predicate::Prefix(_) => false,
    };
    if asks_nan {
        return PrepareOutcome::ProvablyEmpty;
    }
    match predicate {
        Predicate::Eq(v) => {
            let Ok(lo) = value_key(index_id, generation, v, 0) else {
                return PrepareOutcome::ProvablyEmpty;
            };
            let Ok(hi) = value_key(index_id, generation, v, u64::MAX) else {
                return PrepareOutcome::ProvablyEmpty;
            };
            prepared_outcome(RangeEnd::Included(lo), RangeEnd::Included(hi))
        }
        Predicate::Range { lo, hi } => {
            let lo_end = match lo {
                Bound::Unbounded => match hi {
                    Bound::Included(v) | Bound::Excluded(v) => {
                        let Ok(boundary) = order_key::type_domain_lower(v) else {
                            return PrepareOutcome::ProvablyEmpty;
                        };
                        RangeEnd::Included(type_boundary_key(index_id, generation, &boundary))
                    }
                    Bound::Unbounded => {
                        RangeEnd::Included(tables::k_gen(index_id, generation).to_vec())
                    }
                },
                Bound::Included(v) => {
                    match range_value_key(index_id, generation, v, 0, RangeBound::Lower) {
                        Ok(key) => RangeEnd::Included(key),
                        Err(failure) => return range_failure_outcome(failure),
                    }
                }
                Bound::Excluded(v) => {
                    match range_value_key(index_id, generation, v, u64::MAX, RangeBound::Lower) {
                        Ok(key) => RangeEnd::Excluded(key),
                        Err(failure) => return range_failure_outcome(failure),
                    }
                }
            };
            let hi_end = match hi {
                Bound::Unbounded => match lo {
                    // Numbers end before `NaN`, the last key of their domain.
                    Bound::Included(Value::Int(_) | Value::Float(_))
                    | Bound::Excluded(Value::Int(_) | Value::Float(_)) => {
                        let Ok(nan) = order_key::encode(&Value::Float(f64::NAN)) else {
                            unreachable!("NaN has a key");
                        };
                        RangeEnd::Excluded(type_boundary_key(index_id, generation, &nan))
                    }
                    Bound::Included(v) | Bound::Excluded(v) => {
                        let Ok(boundary) = order_key::type_domain_upper(v) else {
                            return PrepareOutcome::ProvablyEmpty;
                        };
                        RangeEnd::Excluded(type_boundary_key(index_id, generation, &boundary))
                    }
                    Bound::Unbounded => generation_upper(index_id, generation),
                },
                Bound::Included(v) => {
                    match range_value_key(index_id, generation, v, u64::MAX, RangeBound::Upper) {
                        Ok(key) => RangeEnd::Included(key),
                        Err(failure) => return range_failure_outcome(failure),
                    }
                }
                Bound::Excluded(v) => {
                    match range_value_key(index_id, generation, v, 0, RangeBound::Upper) {
                        Ok(key) => RangeEnd::Excluded(key),
                        Err(failure) => return range_failure_outcome(failure),
                    }
                }
            };
            prepared_outcome(lo_end, hi_end)
        }
        Predicate::Prefix(s) => {
            let prefix = order_key::encode_string_prefix(s);
            if prefix.len() > order_key::MAX_INDEX_KEY_BYTES {
                return PrepareOutcome::ProvablyEmpty;
            }
            let lo = tables::k_prop_index(index_id, generation, &prefix, 0);
            let hi_end = match order_key::successor(&prefix) {
                Some(succ) => {
                    RangeEnd::Excluded(tables::k_prop_index(index_id, generation, &succ, 0))
                }
                None => generation_upper(index_id, generation),
            };
            prepared_outcome(RangeEnd::Included(lo), hi_end)
        }
    }
}

/// The `Online` `(IndexId, Generation)` for `key`, if any — the shared lookup [`PropIndex`] and
/// [`prop_seek`] both need before doing anything else (an absent index, or one in any other state,
/// is not offered to the planner).
fn selected_online_index<R: IndexReadProduct>(
    view: &R,
    key: IndexKey,
) -> Result<Option<SelectedIndex>, IndexError> {
    let Some((index_id, generation)) = view.index_definition(key.label.get(), key.prop.get())?
    else {
        return Ok(None);
    };
    let Some(row) = view.index_catalog(index_id.get(), generation.get())? else {
        return Ok(None);
    };
    if row.state != IndexState::Online {
        return Ok(None);
    }
    Ok(Some(SelectedIndex {
        key,
        index_id,
        generation,
    }))
}

/// Validate the exact generation retained by planning against one execution view. An absent or
/// replacement logical mapping, and an existing exact row outside `Online`, are ordinary
/// unavailability. Once the mapping still names `selected`, however, a missing catalog row violates
/// ADR-060's mapping invariant and remains typed corruption rather than being hidden by fallback.
pub fn selected_index_status<R: IndexReadProduct>(
    view: &R,
    selected: SelectedIndex,
) -> Result<SelectedIndexStatus, IndexError> {
    let Some((index_id, generation)) =
        view.index_definition(selected.key.label.get(), selected.key.prop.get())?
    else {
        return Ok(SelectedIndexStatus::Unavailable);
    };
    if index_id != selected.index_id || generation != selected.generation {
        return Ok(SelectedIndexStatus::Unavailable);
    }
    let row = view
        .index_catalog(index_id.get(), generation.get())?
        .ok_or_else(|| {
            grax_storage::StorageError::Corrupt(format!(
                "selected index definition (label={}, prop={}) points to generation ({}, {}) with no catalog row",
                selected.key.label.get(),
                selected.key.prop.get(),
                index_id.get(),
                generation.get()
            ))
        })?;
    Ok(if row.state == IndexState::Online {
        SelectedIndexStatus::Usable
    } else {
        SelectedIndexStatus::Unavailable
    })
}

/// Lower a predicate against the exact generation retained by planning. Availability validation is
/// deliberately separate and must occur once at operator compilation; this function performs no
/// logical-key lookup and therefore cannot follow a replacement generation.
pub fn prepare_selected_prop_seek(
    selected: SelectedIndex,
    predicate: &Predicate,
) -> PrepareOutcome {
    predicate_range(
        selected.index_id.get(),
        selected.generation.get(),
        predicate,
    )
}

/// [`prepare_selected_prop_seek`] for an equality with a value given by its [`order_key`] bytes.
pub fn prepare_encoded_eq_seek(selected: SelectedIndex, encoded: &[u8]) -> PreparedPropSeek {
    let key = |node| {
        let (id, generation) = (selected.index_id.get(), selected.generation.get());
        RangeEnd::Included(tables::k_prop_index(id, generation, encoded, node))
    };
    PreparedPropSeek {
        lo: key(0),
        hi: key(u64::MAX),
    }
}

/// A property-index seek: yields every node id whose encoded value matches [`Predicate`], in
/// ascending physical-key order (value-major, `NodeId`-minor within a tied value). Identity refs
/// only — no hydration. `None` internally means the predicate was provably empty (see module docs);
/// iterating such a seek simply yields nothing, with no wasted storage access.
pub struct PropSeek<'read, R: IndexReadProduct = SnapshotRead>
where
    R: 'read,
{
    cursor: Option<R::PropIndexCursor<'read>>,
}

impl<R: IndexReadProduct> Iterator for PropSeek<'_, R> {
    type Item = Result<NodeId, IndexError>;
    fn next(&mut self) -> Option<Self::Item> {
        let result = self
            .cursor
            .as_mut()?
            .next()
            .map(|r| r.map(NodeId).map_err(IndexError::from));
        if !matches!(result, Some(Ok(_))) {
            self.cursor = None;
        }
        result
    }
}

/// Prepare `predicate` against `key` without opening a cursor. `Ok(None)` means no `Online`
/// generation exists; `Ok(Some(_))` reports one of the three predicate facts in [`PrepareOutcome`].
pub fn prepare_prop_seek<R: IndexReadProduct>(
    view: &R,
    key: IndexKey,
    predicate: &Predicate,
) -> Result<Option<PrepareOutcome>, IndexError> {
    let Some(selected) = selected_online_index(view, key)? else {
        return Ok(None);
    };
    Ok(Some(prepare_selected_prop_seek(selected, predicate)))
}

/// Seek `key`'s property index for `predicate` through the selected product's transaction view.
/// `Ok(None)` means no
/// `Online` generation exists for `key` — the caller should fall back to a scan, exactly as
/// [`crate::Index::is_online`] would have told it. `governor`, when present, is charged one reservation of a fixed
/// 4096 bytes plus the bytes of the `Included` and `Excluded` range endpoints (the label and neighbour
/// seeks charge only the fixed amount). Predicate preparation and the index availability check
/// come first and need no reservation; the storage cursor then reserves the whole charge before it
/// copies the endpoints or builds its native iterator, and is refused with a resource error when the
/// governor's remaining budget cannot cover it. The charge is released at the seek's terminal
/// result (exhaustion or its first error) or when the seek is dropped, whichever comes first. The
/// same applies to [`PreparedPropSeek::open`].
/// Callers that need to distinguish an oversized ordered endpoint from an empty predicate use
/// [`prepare_prop_seek`] directly.
pub fn prop_seek<'read, R: IndexReadProduct>(
    view: &'read R,
    key: IndexKey,
    predicate: &Predicate,
    governor: Option<&MemoryGovernor>,
) -> Result<Option<PropSeek<'read, R>>, IndexError> {
    let Some(outcome) = prepare_prop_seek(view, key, predicate)? else {
        return Ok(None);
    };
    match outcome {
        PrepareOutcome::Prepared(prepared) => prepared.open(view, governor).map(Some),
        PrepareOutcome::ProvablyEmpty | PrepareOutcome::BoundUnusable { .. } => {
            Ok(Some(PropSeek { cursor: None }))
        }
    }
}

/// The index entries one `PropIndex` reads in all to count ranges and prefixes: some milliseconds.
const COUNT_BUDGET: u64 = 100_000;

/// Every other value has at least one entry. `None` when the two counts contradict each other.
fn most_rows_of_one_value(entries: u64, distinct: u64) -> Option<u64> {
    if distinct == 0 {
        return None;
    }
    entries.checked_sub(distinct)?.checked_add(1)
}

/// The [`Index`](crate::Index) implementor backed by an explicit snapshot/local index-read product.
/// `is_online` and `cardinality` are object-safe
/// (`Option`/`bool`, no `impl Iterator`), unlike [`prop_seek`] — the same `dyn`-avoidance split
/// `label_seek` already follows (ADR: enum dispatch, not `dyn Trait`, for anything returning
/// `impl Iterator`).
pub struct PropIndex<'a, R: IndexReadProduct> {
    view: &'a R,
    values: Option<&'a HashMap<String, Value>>,
    /// What is left of [`COUNT_BUDGET`].
    budget: Cell<u64>,
}

impl<'a, R: IndexReadProduct> PropIndex<'a, R> {
    pub fn new(view: &'a R) -> Self {
        Self {
            view,
            values: None,
            budget: Cell::new(COUNT_BUDGET),
        }
    }

    #[doc(hidden)]
    #[must_use]
    pub fn with_count_budget(self, entries: u64) -> Self {
        self.budget.set(entries);
        self
    }

    #[must_use]
    pub fn with_values(mut self, values: Option<&'a HashMap<String, Value>>) -> Self {
        self.values = values;
        self
    }
}

impl<R: IndexReadProduct> crate::Index for PropIndex<'_, R> {
    fn hits(&self, key: IndexKey, predicate: &Predicate, limit: u64) -> Option<u64> {
        if let Predicate::Eq(value) = predicate {
            let selected = selected_online_index(self.view, key).ok().flatten()?;
            let (id, generation) = (selected.index_id.get(), selected.generation.get());
            let Ok(encoded) = order_key::encode(value) else {
                return Some(0);
            };
            return self.view.index_value_count(id, generation, &encoded).ok()?;
        }
        let limit = limit.min(self.budget.get());
        if limit == 0 {
            return None;
        }
        let entries = prop_seek(self.view, key, predicate, None).ok()??;
        let mut found = 0;
        let read = entries
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .try_for_each(|entry| entry.map(|_| found += 1));
        // What was read before an entry failed counts too.
        self.budget.set(self.budget.get() - found);
        read.ok()?;
        (found < limit).then_some(found)
    }

    fn rows_at_most(&self, key: IndexKey, value: Option<&Value>) -> Option<u64> {
        let selected = selected_online_index(self.view, key).ok().flatten()?;
        let (id, generation) = (selected.index_id.get(), selected.generation.get());
        let entries = self.view.index_entry_count(id, generation).ok()?;
        let distinct = self.view.index_distinct_count(id, generation).ok()?;
        if entries == 0 && distinct == 0 {
            return Some(0);
        }
        match value {
            // A missing count can be a lost one, so it is not read as "no row".
            Some(value) => {
                let encoded = order_key::encode(value).ok()?;
                let count = self.view.index_value_count(id, generation, &encoded);
                count.ok()?
            }
            None => most_rows_of_one_value(entries, distinct),
        }
    }

    fn values(&self) -> Option<&HashMap<String, Value>> {
        self.values
    }

    fn selected_index(&self, key: IndexKey) -> Option<SelectedIndex> {
        selected_online_index(self.view, key).ok().flatten()
    }

    fn cardinality(&self, key: IndexKey, basis: crate::EstimateBasis<'_>) -> Option<u64> {
        let selected = selected_online_index(self.view, key).ok().flatten()?;
        let total = self
            .view
            .index_entry_count(selected.index_id.get(), selected.generation.get())
            .ok()?;
        match basis {
            crate::EstimateBasis::Concrete(Predicate::Eq(_)) | crate::EstimateBasis::Equality => {
                let distinct = self
                    .view
                    .index_distinct_count(selected.index_id.get(), selected.generation.get())
                    .ok()?;
                Some(total.checked_div(distinct).unwrap_or(0))
            }
            crate::EstimateBasis::Concrete(Predicate::Range { .. })
            | crate::EstimateBasis::Range
            | crate::EstimateBasis::Concrete(Predicate::Prefix(_))
            | crate::EstimateBasis::Prefix => Some(total),
        }
    }
}

#[cfg(test)]
mod one_value_tests {
    use super::most_rows_of_one_value;

    #[test]
    fn one_value_has_what_the_others_leave_and_contradictory_counts_tell_nothing() {
        assert_eq!(most_rows_of_one_value(5, 5), Some(1));
        assert_eq!(most_rows_of_one_value(20, 5), Some(16));
        assert_eq!(most_rows_of_one_value(5, 0), None);
        assert_eq!(most_rows_of_one_value(4, 5), None);
        assert_eq!(most_rows_of_one_value(u64::MAX, 1), Some(u64::MAX));
    }
}
