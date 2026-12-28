//! The facade's fluent P2 traversal API (Phase 5 Slice 07c). Exposes [`grax_traverse::Plan`] at the
//! `grax` facade, driven through an explicit [`ReadTxn`](crate::ReadTxn) and the **same**
//! reserve-before-hydrate + [`ExecSink`](grax_query::ExecSink) contract the compiled Cypher path uses
//! — via the shared [`grax_query::drive_plan_into_sink`] driver, **not** a parallel drive path.
//!
//! **Lifetime design (non-workaround).** A [`Plan`] borrows the transaction's topology, so the facade
//! must never *return* a `Plan` (it would borrow `self`/a local topology). Instead
//! [`ReadTxn::fluent`] takes a **transaction-scoped closure** with the higher-ranked bound
//! `for<'e> FnOnce(Plan<'e, NoProfile>) -> Plan<'e, NoProfile>`: the caller receives a `Plan` already
//! seeded against the held snapshot's topology, builds it (expand/filter/…), and returns the
//! completed builder; the facade materializes + drives it through the shared driver inside the
//! transaction's scope and returns an owned, snapshot-free [`CollectedResultSet`](crate::CollectedResultSet).
//! The HRTB structurally confines the borrowed `Plan` to the call — nothing borrowing `self`/the
//! topology escapes, only owned rows come back — with no `'static` forging or self-reference
//! (forbidden by `#![forbid(unsafe_code)]` anyway).

use grax_core::NodeId;
use grax_query::{
    drive_plan_into_sink, ExecSink, ResultSet as CollectedResultSet, StatementRecords,
};
use grax_storage::SnapshotRead;
use grax_topology::TopologyImpl;
use grax_traverse::{Caps, Frame, NoProfile, Plan};

use crate::{Error, ReadTxn, Result};

/// The facade's own capturing [`ExecSink`] (Slice 07c ruling #5): `grax-query`'s internal
/// `CapturingSink` is private, so the fluent path defines its own here. [`drive_plan_into_sink`]
/// calls [`ExecSink::accept_rows`] at most once — only on success — stashing the delivered columns +
/// owned [`grax_core::RowBatch`] here for conversion back to a
/// [`CollectedResultSet`](crate::CollectedResultSet). `None` until (and
/// unless) that single success delivery happens.
#[derive(Default)]
struct FluentSink {
    delivered: Option<(Vec<String>, grax_core::RowBatch)>,
}

impl ExecSink for FluentSink {
    fn accept_rows(&mut self, columns: Vec<String>, batch: grax_core::RowBatch) {
        self.delivered = Some((columns, batch));
    }
}

impl ReadTxn {
    /// Build and run a fluent P2 traversal against this transaction's held snapshot, returning an
    /// owned, snapshot-free [`CollectedResultSet`](crate::CollectedResultSet).
    ///
    /// The closure `build` receives a [`Plan`] seeded from `seed_ids` into `seed_slot` and returns
    /// the completed `Plan` (after `expand`/`expand_into`/`var_expand`/`shortest_path`/`filter`/…).
    /// `outputs` names the frame slots the terminal hydrates into result columns, in order, paired
    /// 1:1 with `columns`. Runs through the **same** reserve-before-hydrate + `ExecSink` path
    /// [`ReadTxn::run`] uses (via [`grax_query::drive_plan_into_sink`]) — one execution path, not two.
    ///
    /// **Slots are caller-assigned** (as a planner would assign them). `total_slots` is the size of
    /// the execution [`Frame`]: it **must exceed every slot** any operator writes — the seed slot,
    /// every `to`/`edge`/`path` slot the builder methods bind, and every output slot. A [`Frame`]
    /// allocates exactly `total_slots` cells, so an operator writing an out-of-range slot would
    /// **panic** mid-drive (Slice 07c ruling #3). This method validates what it can up front — the
    /// `seed_slot` and every `outputs` slot must be `< total_slots` — and returns a clean
    /// [`Error::InvalidSlot`] (never a panic) otherwise. It cannot see the intermediate slots the
    /// closure binds, so the caller is responsible for sizing `total_slots` above those too. It also
    /// rejects a length mismatch between `outputs` and `columns` up front with
    /// [`Error::FluentColumnArity`] (they must be 1:1).
    ///
    /// The used-edge trail is sized internally to the default [`Caps::max_path_len`] (a perf-only
    /// pre-sizing, not surfaced).
    pub fn fluent<F>(
        &self,
        seed_ids: Vec<NodeId>,
        seed_slot: usize,
        total_slots: usize,
        outputs: Vec<usize>,
        columns: Vec<String>,
        build: F,
    ) -> Result<CollectedResultSet>
    where
        F: for<'e> FnOnce(
            Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
        ) -> Plan<'e, NoProfile, TopologyImpl<SnapshotRead>>,
    {
        // Arity contract (07f): `outputs` and `columns` are 1:1 — each output slot names exactly one
        // result column. Checked FIRST, before the slot-range guards below and before any
        // build/drive, so a mismatch is a clean `Err` rather than a `CollectedResultSet` whose column
        // count differs from its row width (a malformed result).
        if outputs.len() != columns.len() {
            return Err(Error::FluentColumnArity {
                outputs: outputs.len(),
                columns: columns.len(),
            });
        }

        // Frame-sizing footgun guard (ruling #3): validate every slot this method can see is in
        // range *before* building/driving anything, so an out-of-range slot is a clean `Err`, never
        // a panic partway through the drive. `total_slots` must be strictly greater than every slot.
        if seed_slot >= total_slots {
            return Err(Error::InvalidSlot {
                slot: seed_slot,
                total_slots,
            });
        }
        for &out in &outputs {
            if out >= total_slots {
                return Err(Error::InvalidSlot {
                    slot: out,
                    total_slots,
                });
            }
        }

        // Sub-slice 4b (ADR-084): this raw `grax_traverse::Plan` builder facade never passes through
        // `grax-query`'s bind/plan pipeline -- the caller-supplied `build` closure constructs a `Plan`
        // directly via `expand`/`var_expand`/etc., so a `PhysicalOp::ApplyUnwind` can never appear on
        // this path by construction. `grax_query::default_caps_for`'s own `false` branch would return
        // byte-identical `Caps::default()` here regardless, so calling it would be a no-op wrapped in
        // a needless `grax-query` dependency this crate-internal facade doesn't otherwise need here.
        let caps = Caps::default();
        // Seed a `Plan` against the held snapshot's topology and let the caller build it. The HRTB
        // on `build` confines the borrowed `Plan<'e>` to this call — it cannot escape holding a
        // borrow of `self`/the topology.
        // Nothing the drive reads through stays held while the transaction lives on.
        let _records = StatementRecords(self.read());
        let plan = Plan::from_ids(self.topo(), seed_ids, seed_slot);
        let plan = build(plan);
        let frame = Frame::new(total_slots, caps.max_path_len);

        let mut sink = FluentSink::default();
        let profile = NoProfile;
        // The SAME shared driver the compiled path funnels through (`drive_plan_into_sink` →
        // `drive_materialize_into_sink` → `MaterializeResults::into_batch` + one `accept_rows`).
        drive_plan_into_sink(
            plan,
            self.database().database_id(),
            outputs,
            columns,
            frame,
            self.database().governor(),
            caps,
            &profile,
            &mut sink,
        )?;

        // `drive_plan_into_sink` returned `Ok`, so `accept_rows` fired exactly once (its
        // exactly-once, only-on-success contract) and `delivered` is `Some`. Convert the owned batch
        // to the `Vec<ResultRow>` `CollectedResultSet` shape via `RowBatch::into_rows`, which releases
        // the engine-owned `OutputChannel` charge as the host takes ownership of the rows (ADR-058).
        let (columns, batch) = sink
            .delivered
            .expect("drive_plan_into_sink returned Ok, so accept_rows delivered exactly one batch");
        Ok(CollectedResultSet {
            columns,
            rows: batch.into_rows(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::Cell,
        panic::{catch_unwind, AssertUnwindSafe},
    };

    use grax_core::PropMap;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_traverse::TraverseError;

    use crate::Database;

    #[test]
    fn a_fluent_read_holds_no_iterator_once_it_is_over() {
        let target = TemporaryDatabaseTarget::reserve("fluent-guard").unwrap();
        let authority = TemporaryCleanupAuthority::new(target);
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let ids: Vec<_> = (0..8)
            .map(|_| db.storage().create_node(vec![], PropMap::new()).unwrap())
            .collect();
        let tx = db.begin_read().unwrap();
        // The sixth row ends the read with what `end` gives; `None` lets it finish.
        for end in [None, Some(false), Some(true)] {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                tx.fluent(ids.clone(), 0, 1, vec![0], vec!["n".into()], |plan| {
                    let rows = Cell::new(0);
                    plan.filter(Box::new(move |_| {
                        rows.set(rows.get() + 1);
                        match end {
                            Some(panics) if rows.get() == 6 => {
                                assert!(!panics, "unwinding");
                                Err(TraverseError::Cap("test"))
                            }
                            _ => Ok(true),
                        }
                    }))
                })
            }));
            match end {
                None => assert_eq!(outcome.unwrap().unwrap().rows.len(), 8),
                Some(false) => assert!(outcome.unwrap().is_err()),
                Some(true) => assert!(outcome.is_err()),
            }
            assert!(!tx.read().record_iterator_open_for_test(), "{end:?}");
        }
    }
}
