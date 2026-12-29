//! The charge for what one row takes on its way to whatever keeps it.

use grax_core::{MemoryGovernor, MemoryOwner, Reservation};

use crate::error::TraverseError;

/// A row's values that take no more than this in all are not charged until something keeps them.
pub(crate) const UNCHARGED_BYTES: usize = 64 << 10;

/// The values of one row that nothing that keeps them has charged yet, charged past a small
/// allowance and released on drop. Below the allowance it allocates nothing and asks the governor
/// for nothing.
pub(crate) struct Staged<'g> {
    governor: &'g MemoryGovernor,
    owner: MemoryOwner,
    bytes: usize,
    charge: Option<Reservation>,
}

impl<'g> Staged<'g> {
    pub(crate) fn new(governor: &'g MemoryGovernor, owner: MemoryOwner) -> Self {
        Self {
            governor,
            owner,
            bytes: 0,
            charge: None,
        }
    }

    /// Counts `bytes` more, which are to be made or have just been made.
    pub(crate) fn add(&mut self, bytes: usize) -> Result<(), TraverseError> {
        if bytes == 0 {
            return Ok(());
        }
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes <= UNCHARGED_BYTES {
            return Ok(());
        }
        match &mut self.charge {
            Some(charge) => charge.try_grow(self.bytes - charge.bytes())?,
            None => self.charge = Some(self.governor.try_reserve(self.owner, self.bytes)?),
        }
        Ok(())
    }

    /// Counts `bytes` fewer, which have been dropped.
    pub(crate) fn release(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_sub(bytes);
        let Some(charge) = &mut self.charge else {
            return;
        };
        if self.bytes <= UNCHARGED_BYTES {
            self.charge = None;
        } else if charge.bytes() > self.bytes {
            charge.shrink(charge.bytes() - self.bytes);
        }
    }

    /// Takes over `bytes` that `from`, a reservation of the same owner, is charged for and the row
    /// now holds. Nothing is released and charged again.
    pub(crate) fn take(
        &mut self,
        from: &mut Reservation,
        bytes: usize,
    ) -> Result<(), TraverseError> {
        let charge = match &mut self.charge {
            Some(charge) => charge,
            None => self
                .charge
                .insert(self.governor.try_reserve(self.owner, 0)?),
        };
        from.hand_over(charge, bytes);
        self.bytes = self.bytes.saturating_add(bytes);
        Ok(())
    }

    /// Charges `to` with `bytes` for what is kept, moving what is charged here and asking only for
    /// the rest. A refusal leaves both as they were.
    pub(crate) fn keep(&mut self, to: &mut Reservation, bytes: usize) -> Result<(), TraverseError> {
        let given = self
            .charge
            .as_ref()
            .map_or(0, Reservation::bytes)
            .min(bytes);
        if bytes > given {
            to.try_grow(bytes - given)?;
        }
        if let Some(charge) = self.charge.as_mut().filter(|_| given > 0) {
            charge.hand_over(to, given);
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        Ok(())
    }
}

/// [`Staged::keep`] where the row has something staged, else a plain charge.
pub(crate) fn keep(
    held: Option<&mut Staged<'_>>,
    to: &mut Reservation,
    bytes: usize,
) -> Result<(), TraverseError> {
    match held {
        Some(held) => held.keep(to, bytes),
        None => Ok(to.try_grow(bytes)?),
    }
}
