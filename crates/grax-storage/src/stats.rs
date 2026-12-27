//! [`StoreGraphStats`]: the concrete, explicit-product implementation of [`crate::GraphStats`].
//! Mirrors [`crate::catalog::StoreCatalog`]'s role for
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

    fn label_degrees(
        &self,
        label: LabelId,
        ty: Option<RelTypeId>,
        dirs: &[u8],
        limit: usize,
    ) -> Result<(u64, u64), StorageError> {
        // A larger label is sampled in `PARTS` places: an import numbers nodes in file order, so
        // its first ids are alike. The places are spread as if the label's ids were consecutive,
        // as an import's are; where they are not, the highest ids are left out.
        const PARTS: u64 = 10;
        let all = QueryReadProduct::label_cardinality(self.view, label)?;
        let parts = if all > limit as u64 { PARTS } else { 1 };
        let Some(first) = self.view.label_cursor(label.get(), None)?.next() else {
            return Ok((0, 0));
        };
        let first = first?;
        let (mut relationships, mut nodes) = (0u64, 0u64);
        for part in 0..parts {
            let from = first + part * (all / parts);
            let end = if part + 1 < parts {
                from + all / parts
            } else {
                u64::MAX
            };
            let cursor = self.view.label_cursor_from(label.get(), from, None)?;
            for node in cursor.take(limit / parts as usize) {
                let node = node?;
                if node >= end {
                    break;
                }
                nodes += 1;
                for &dir in dirs {
                    let degree = self.view.degree(node, dir, ty.map(RelTypeId::get))?;
                    relationships = relationships.saturating_add(degree);
                }
            }
        }
        Ok((relationships, nodes))
    }
}
