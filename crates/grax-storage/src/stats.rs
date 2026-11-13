//! [`StoreGraphStats`]: the concrete, explicit-product implementation of [`crate::GraphStats`]
//! (`plan/4/phase-4-slices.md` slice 8). Mirrors [`crate::catalog::StoreCatalog`]'s role for
//! [`crate::Catalog`] and `grax-index`'s `PropIndex` (the `Index` impl behind `prop_seek`) —
//! a borrowed read product, not owned — every read here goes through the held product's
//! own public methods, never a fresh transaction, so a planner holding one `StoreGraphStats` across
//! several stat reads gets them all from one snapshot (ADR-068's "pure function of one snapshot"
//! requirement).

use grax_core::{LabelId, RelTypeId};

use crate::{GraphStats, QueryReadProduct, StorageError};

/// Holds an explicit read product by reference, matching `grax-index`'s borrowing `PropIndex`.
/// Callers can share one selected product across multiple accessors without opening another
/// transaction.
pub struct StoreGraphStats<'a, R: QueryReadProduct> {
    view: &'a R,
}

impl<'a, R: QueryReadProduct> StoreGraphStats<'a, R> {
    pub fn new(view: &'a R) -> Self {
        StoreGraphStats { view }
    }
}

impl<R: QueryReadProduct> GraphStats for StoreGraphStats<'_, R> {
    fn node_count(&self) -> Result<u64, StorageError> {
        QueryReadProduct::node_count(self.view)
    }

    fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
        QueryReadProduct::label_cardinality(self.view, label)
    }

    fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        QueryReadProduct::reltype_count(self.view, ty)
    }

    /// Composes two reads from one product (node count + edge/reltype count) — the exact case this
    /// slice exists for: [`crate::Database::avg_degree`] historically composed the *same* two
    /// numbers via two independent fresh-snapshot calls, so a concurrent commit landing between
    /// them could make one `avg_degree()` call return a ratio no snapshot ever actually had. Both
    /// reads here go through the *one* `self.view` the caller already holds.
    fn avg_degree(&self, ty: Option<RelTypeId>) -> Result<f64, StorageError> {
        let nodes = QueryReadProduct::node_count(self.view)?;
        if nodes == 0 {
            return Ok(0.0);
        }
        let edges = match ty {
            Some(t) => self.reltype_count(t)?,
            None => QueryReadProduct::edge_count(self.view)?,
        };
        Ok(edges as f64 / nodes as f64)
    }

    fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
        QueryReadProduct::max_degree_upper_bound(self.view)
    }
}
