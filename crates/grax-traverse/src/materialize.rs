//! The terminal that turns surviving rows into an owned, charged `RowBatch`: the only output that
//! crosses the engine boundary (ADR-033).

use std::mem::size_of;

use grax_core::{DatabaseId, MemoryOwner, Reservation, ResultCell, RowBatch};
use grax_storage::QueryReadProduct;

use crate::cell::ResultRow;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::preflight::{cell_extra_bytes, hydrate_cell};
use crate::profile::ProfileSink;

/// Drives its input to the end and hydrates the `outputs` slots of every row into one `RowBatch`.
pub struct MaterializeResults<'t, P, R> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    read: &'t R,
    db: DatabaseId,
    outputs: Vec<usize>,
    frame: Frame,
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
        }
    }

    /// Materializes every row, refusing the row past `Caps::max_rows` with `Cap("max_rows")`.
    /// Control is checked before every pull, the first included. On any error the whole
    /// `OutputChannel` charge is released.
    pub fn into_batch(mut self, ctx: &ExecCtx<'_, P>) -> Result<RowBatch, TraverseError> {
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::OutputChannel, 0)?;
        let mut rows = Vec::new();
        loop {
            ctx.check_control()?;
            if !self.input.next(&mut self.frame, ctx)? {
                break;
            }
            if rows.len() as u64 >= ctx.caps().max_rows {
                return Err(TraverseError::Cap("max_rows"));
            }
            rows.push(self.materialize_row(&mut reservation, ctx)?);
        }
        Ok(RowBatch::from_reserved_rows(rows, reservation))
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
        for &slot in &self.outputs {
            reservation.try_grow(cell_extra_bytes(
                self.frame.get(slot),
                self.read,
                self.db,
                0,
            )?)?;
        }
        let mut row = Vec::with_capacity(self.outputs.len());
        for &slot in &self.outputs {
            let cell = self.frame.get(slot).clone();
            row.push(hydrate_cell(cell, self.read, self.db, self.id, ctx, 0)?);
        }
        ctx.profile().record_row(self.id);
        Ok(row)
    }
}
