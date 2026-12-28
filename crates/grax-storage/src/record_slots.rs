//! The raw bytes of the last few node and relationship records a snapshot read, so that a row
//! which uses one entity several times reads it from the engine once. A snapshot never changes,
//! so what a slot holds is never stale; the slots are emptied when a statement ends.

use std::cell::RefCell;

use crate::{
    kv::{codec::LogicalValue, family::CfId, point::PointRead},
    StorageError,
};

/// Enough for both ends of a relationship and the relationship, with one to spare.
const SLOTS: usize = 4;
/// A longer record is not kept: copying it costs a scan that reads it once more than about a
/// tenth of its time. This bounds the slots at 8 KiB.
const MAX_RECORD_BYTES: usize = 2 * 1024;

struct Slot {
    family: CfId,
    id: u64,
    bytes: Vec<u8>,
}

/// The least recently used slot is first, and is the one replaced: a node every row of an
/// expansion starts from stays while its relationships and far ends pass through.
#[derive(Default)]
pub(crate) struct RecordSlots(RefCell<Vec<Slot>>);

impl RecordSlots {
    pub(crate) fn clear(&self) {
        self.0.borrow_mut().clear();
    }

    /// `bytes` in the buffer of the slot it will replace, so that a scan does not allocate for
    /// every record. The buffer is never larger than the longest record it has held.
    fn copy(&self, bytes: &[u8]) -> Vec<u8> {
        let mut slots = self.0.borrow_mut();
        let mut buffer = if slots.len() == SLOTS {
            slots.remove(0).bytes
        } else {
            Vec::new()
        };
        buffer.clear();
        buffer.reserve_exact(bytes.len());
        buffer.extend_from_slice(bytes);
        buffer
    }

    pub(crate) fn holds(&self, family: CfId, id: u64) -> bool {
        let slots = self.0.borrow();
        slots.iter().any(|s| s.family == family && s.id == id)
    }

    /// Keeps a record that was read without `inspect`; false if it is too long to keep.
    pub(crate) fn put(&self, family: CfId, id: u64, bytes: &[u8]) -> bool {
        let fits = bytes.len() <= MAX_RECORD_BYTES;
        if fits {
            let bytes = self.copy(bytes);
            self.0.borrow_mut().push(Slot { family, id, bytes });
        }
        fits
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn len(&self) -> usize {
        self.0.borrow().len()
    }

    /// As `reader.inspect_point`, from a slot when one holds the record, and filling none: a
    /// whole record is decoded without a second copy of it being made.
    pub(crate) fn lend<T>(
        &self,
        reader: &impl PointRead,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        if let LogicalValue::U64(id) = key {
            let slots = self.0.borrow();
            if let Some(slot) = slots.iter().find(|s| s.family == family && s.id == id) {
                reader.check_readable()?;
                return inspect(Some(&slot.bytes));
            }
        }
        reader.inspect_point(family, key, inspect)
    }

    /// As `lend`, keeping the record for the next read. An absent record is not remembered.
    pub(crate) fn inspect<T>(
        &self,
        reader: &impl PointRead,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let id = match key {
            LogicalValue::U64(id) if matches!(family, CfId::Nodes | CfId::Edges) => id,
            _ => return reader.inspect_point(family, key, inspect),
        };
        let held = {
            let mut slots = self.0.borrow_mut();
            let at = slots.iter().position(|s| s.family == family && s.id == id);
            at.map(|at| slots.remove(at))
        };
        let mut inspect = Some(inspect);
        let mut inspect = |bytes: Option<&[u8]>| (inspect.take().expect("inspects once"))(bytes);
        let slot = match held {
            Some(slot) => {
                let readable = reader.check_readable();
                if let Err(error) = readable {
                    self.0.borrow_mut().push(slot);
                    return Err(error);
                }
                slot
            }
            None => {
                let read = reader.inspect_point(family, key, |found| match found {
                    Some(bytes) if bytes.len() <= MAX_RECORD_BYTES => Ok(Err(self.copy(bytes))),
                    other => inspect(other).map(Ok),
                })?;
                match read {
                    Ok(done) => return Ok(done),
                    Err(bytes) => Slot { family, id, bytes },
                }
            }
        };
        let result = inspect(Some(&slot.bytes));
        self.0.borrow_mut().push(slot);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records the ids asked of it; an id is its own record.
    struct Engine(RefCell<Vec<u64>>);

    impl PointRead for Engine {
        type Guard = Vec<u8>;

        fn point_get(
            &self,
            _: CfId,
            key: LogicalValue<'_>,
        ) -> Result<Option<Vec<u8>>, StorageError> {
            let LogicalValue::U64(id) = key else {
                panic!("an id key");
            };
            self.0.borrow_mut().push(id);
            Ok(Some(id.to_le_bytes().to_vec()))
        }
    }

    #[test]
    fn a_shared_start_node_stays_while_relationships_and_far_ends_pass() {
        let (slots, engine) = (RecordSlots::default(), Engine(RefCell::default()));
        for row in 1..=10 {
            for (family, id) in [(CfId::Nodes, 500), (CfId::Edges, row), (CfId::Nodes, row)] {
                let held = slots.inspect(&engine, family, LogicalValue::U64(id), |bytes| {
                    Ok(bytes.map(<[u8]>::to_vec))
                });
                assert_eq!(held.unwrap(), Some(id.to_le_bytes().to_vec()));
            }
        }
        // The start node once; a relationship and a node of one id are read apart.
        assert_eq!(engine.0.borrow().len(), 21);
        assert_eq!(slots.0.borrow().len(), SLOTS);
    }
}
