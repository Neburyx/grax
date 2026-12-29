//! The terminal that turns surviving rows into an owned, charged `RowBatch`: the only output that
//! crosses the engine boundary (ADR-033).

use std::mem::size_of;
use std::num::NonZeroUsize;

use grax_core::{DatabaseId, MemoryOwner, Reservation, ResultCell, RowBatch};
use grax_storage::QueryReadProduct;

use crate::cell::ResultRow;
use crate::error::TraverseError;
use crate::exec::Pace;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::preflight::{cell_extra_bytes, hydrate_cell};
use crate::profile::ProfileSink;

/// Drives its input to the end and hydrates the `outputs` slots of every row into owned
/// `RowBatch`es: one from `into_batch`, one per chunk from `drive_chunked`.
pub struct MaterializeResults<'t, P, R> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    read: &'t R,
    db: DatabaseId,
    outputs: Vec<usize>,
    frame: Frame,
    /// Rows materialized so far, across chunks: `max_rows` is per statement.
    produced: u64,
}

impl<'t, P: ProfileSink + 't, R: QueryReadProduct> MaterializeResults<'t, P, R> {
    pub fn from_product(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        read: &'t R,
        db: DatabaseId,
        outputs: Vec<usize>,
        frame: Frame,
    ) -> Self {
        Self {
            id,
            input,
            read,
            db,
            outputs,
            frame,
            produced: 0,
        }
    }

    /// Materializes every row, refusing the row past `Caps::max_rows` with `Cap("max_rows")`.
    /// Control is checked before every pull, the first included. On any error the whole
    /// `OutputChannel` charge is released.
    pub fn into_batch(mut self, ctx: &ExecCtx<'_, P>) -> Result<RowBatch, TraverseError> {
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::OutputChannel, 0)?;
        let mut rows = Vec::new();
        self.fill(ctx, &mut reservation, &mut rows, usize::MAX)
            .map_err(|error| ctx.settle(error))?;
        Ok(RowBatch::from_reserved_rows(rows, reservation))
    }

    /// The same drive in batches of at most `batch_rows`, each with its own `OutputChannel` charge,
    /// handed to `on_batch` as soon as it is full. An empty chunk is never delivered. A consumer that
    /// wants to stop early cancels the token, which is observed before the next pull.
    pub fn drive_chunked(
        mut self,
        ctx: &ExecCtx<'_, P>,
        batch_rows: NonZeroUsize,
        mut on_batch: impl FnMut(RowBatch),
    ) -> Result<(), TraverseError> {
        loop {
            let mut reservation = ctx.governor.try_reserve(MemoryOwner::OutputChannel, 0)?;
            let mut rows = Vec::new();
            let ended = self
                .fill(ctx, &mut reservation, &mut rows, batch_rows.get())
                .map_err(|error| ctx.settle(error))?;
            if !rows.is_empty() {
                on_batch(RowBatch::from_reserved_rows(rows, reservation));
            }
            if ended {
                return Ok(());
            }
        }
    }

    /// Pulls and materializes rows until `rows` holds `limit` (`Ok(false)`) or the input ends
    /// (`Ok(true)`), checking control before every pull.
    fn fill(
        &mut self,
        ctx: &ExecCtx<'_, P>,
        reservation: &mut Reservation,
        rows: &mut Vec<ResultRow>,
        limit: usize,
    ) -> Result<bool, TraverseError> {
        while rows.len() < limit {
            ctx.check_control()?;
            if !self.input.next(&mut self.frame, ctx)? {
                return Ok(true);
            }
            if self.produced >= ctx.caps().max_rows {
                return Err(TraverseError::Cap("max_rows"));
            }
            rows.push(self.materialize_row(reservation, ctx)?);
            self.produced += 1;
        }
        Ok(false)
    }

    /// Reserves the whole row (fixed slots, then each cell by peek) before hydrating any of it, so a
    /// refusal leaves no entity fetched and no row recorded.
    fn materialize_row(
        &self,
        reservation: &mut Reservation,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<ResultRow, TraverseError> {
        reservation.try_grow(
            size_of::<Vec<ResultCell>>()
                .saturating_add(self.outputs.len().saturating_mul(size_of::<ResultCell>())),
        )?;
        // A row of many cells looks at the control while it is counted and while it is read.
        let mut pace = Pace::default();
        for &slot in &self.outputs {
            let cell = self.frame.get(slot);
            let mut step = || pace.turn(ctx);
            reservation.try_grow(cell_extra_bytes(cell, self.read, self.db, 0, &mut step)?)?;
        }
        let mut row = Vec::with_capacity(self.outputs.len());
        for &slot in &self.outputs {
            let cell = self.frame.get(slot).clone();
            let cell = hydrate_cell(cell, self.read, self.db, self.id, ctx, 0, &mut pace)?;
            row.push(cell);
        }
        ctx.profile().record_row(self.id);
        Ok(row)
    }
}
