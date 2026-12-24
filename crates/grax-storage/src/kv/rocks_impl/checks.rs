//! Whether the store can accept a write and whether it can be read, each asked of the engine now.

use rocksdb::{ErrorKind, ReadOptions, WriteBatchWithTransaction, WriteOptions};

use super::{
    status::{classify, Site},
    RocksDatabaseOwner,
};
use crate::{kv::family::CfId, StorageError, StoreReadCheck, StoreWriteCheck};

/// How many stored entries without a visible row (deletions, and the versions they cover) the read
/// check steps over in one family before it takes the family as readable, so that a large delete
/// cannot make it slow.
const MAX_SKIPPED_ENTRIES: u64 = 1_000;

/// The engine's whole text for a write it held back only because of a stall. When a background error
/// stops writes, it answers with the same status kind around that error.
const STALL_REFUSAL: &str = "Result incomplete: Write stall";

impl RocksDatabaseOwner {
    /// Sends an empty write that neither waits for a stall nor touches the write-ahead log. It
    /// changes no row, but can carry out work the engine has pending, such as switching a full
    /// memtable. Its failure is classified but not recorded: what it means lasts only as long as the engine says.
    pub(super) fn native_can_accept_write(&self) -> StoreWriteCheck {
        if let Some(failure) = self.latch.failure() {
            return StoreWriteCheck::Refused(failure.clone());
        }
        let mut options = WriteOptions::default();
        options.set_no_slowdown(true);
        options.disable_wal(true);
        match self
            .inner
            .write_opt(WriteBatchWithTransaction::<true>::default(), &options)
        {
            Ok(()) => StoreWriteCheck::Passed,
            Err(error) => refusal_of(&error.kind(), error.as_ref()),
        }
    }

    /// Reads the first entry of every family from the engine, filling no cache.
    pub(super) fn native_can_read(&self) -> StoreReadCheck {
        if let Some(failure @ StorageError::Corrupt(_)) = self.latch.failure() {
            return StoreReadCheck::Failed(failure.clone());
        }
        match CfId::ALL
            .into_iter()
            .try_for_each(|family| self.read_first_entry(family))
        {
            Ok(()) => StoreReadCheck::Passed,
            Err(failure) => StoreReadCheck::Failed(failure),
        }
    }

    fn read_first_entry(&self, family: CfId) -> Result<(), StorageError> {
        self.latch.forced_read()?;
        let handle = self.family_handle(family)?;
        let mut options = ReadOptions::default();
        options.fill_cache(false);
        options.set_max_skippable_internal_keys(MAX_SKIPPED_ENTRIES);
        let mut iter = self.inner.raw_iterator_cf_opt(&handle, options);
        iter.seek_to_first();
        match iter.status() {
            // The bound above ran out: the entries it stepped over were read.
            Err(error) if error.kind() == ErrorKind::Incomplete => Ok(()),
            status => status.map_err(|error| self.latch.engine_status(&error, Site::Read)),
        }
    }
}

fn refusal_of(kind: &ErrorKind, message: &str) -> StoreWriteCheck {
    if *kind == ErrorKind::Incomplete && message == STALL_REFUSAL {
        StoreWriteCheck::Stalled
    } else {
        // Classified as a commit's status is, so that the error inside a stopped engine's refusal
        // is recognised.
        StoreWriteCheck::Refused(classify(kind, message, Site::Commit))
    }
}

#[cfg(test)]
mod tests {
    use rocksdb::ErrorKind;

    use super::{
        super::{
            deleted_entries_skipped,
            fixtures::{damaged_nodes_store, fresh_owner},
            scratch::ScratchDir,
        },
        refusal_of, RocksDatabaseOwner, MAX_SKIPPED_ENTRIES,
    };
    use crate::{kv::family::CfId, StorageError, StoreReadCheck, StoreWriteCheck};

    /// Commits `keys` of `family` and then their deletions, in that order.
    fn put_and_delete(owner: &RocksDatabaseOwner, family: CfId, keys: &[Vec<u8>]) {
        let handle = owner.family_handle(family).unwrap();
        let put = owner.native_txn();
        for key in keys {
            put.put_cf(&handle, key, b"x").unwrap();
        }
        put.commit().unwrap();
        let delete = owner.native_txn();
        for key in keys {
            delete.delete_cf(&handle, key).unwrap();
        }
        delete.commit().unwrap();
    }

    #[test]
    fn the_read_check_meets_a_damaged_block_and_records_it() {
        let dir = ScratchDir::new();
        let owner = damaged_nodes_store(&dir);
        assert!(owner.latch.admit_write().is_ok());

        let check = owner.native_can_read();

        assert!(
            matches!(check, StoreReadCheck::Failed(StorageError::Corrupt(_))),
            "{check:?}"
        );
        let refusal = owner.latch.admit_write();
        assert!(
            matches!(&refusal, Err(StorageError::WriteRefused { cause })
                if matches!(**cause, StorageError::Corrupt(_))),
            "{refusal:?}"
        );
    }

    /// Each family starts with one deleted entry, which the engine counts as it steps over it.
    #[test]
    fn the_read_check_goes_to_the_engine_for_every_family() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        for family in CfId::ALL {
            // The empty key sorts before every row the family holds.
            put_and_delete(&owner, family, &[Vec::new()]);
        }

        let (check, skipped) = deleted_entries_skipped(|| owner.native_can_read());

        assert!(matches!(check, StoreReadCheck::Passed), "{check:?}");
        assert_eq!(skipped, CfId::ALL.len() as u64);
    }

    #[test]
    fn the_read_check_stops_at_its_bound_of_deleted_entries() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        let deleted = MAX_SKIPPED_ENTRIES + 500;
        let keys: Vec<_> = (1..=deleted).map(|id| id.to_be_bytes().to_vec()).collect();
        put_and_delete(&owner, CfId::Nodes, &keys);
        // The flush drops the deleted versions, so only one deletion for each row is stored.
        let nodes = owner.family_handle(CfId::Nodes).unwrap();
        owner.inner.flush_cf(&nodes).unwrap();
        drop(nodes);

        let (check, skipped) = deleted_entries_skipped(|| owner.native_can_read());

        assert!(matches!(check, StoreReadCheck::Passed), "{check:?}");
        assert!(
            (MAX_SKIPPED_ENTRIES..MAX_SKIPPED_ENTRIES + 10).contains(&skipped),
            "{skipped}"
        );
    }

    /// The failed commit's flag refuses nothing, so the check still asks the engine.
    #[test]
    fn a_failed_commit_alone_does_not_answer_for_the_engine() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        owner.latch.note_commit_io_failure();

        let check = owner.native_can_accept_write();

        assert!(matches!(check, StoreWriteCheck::Passed), "{check:?}");
        assert!(owner.latch.commit_failed_io());
    }

    #[test]
    fn only_the_engines_own_stall_text_is_a_stall() {
        let check = |message| refusal_of(&ErrorKind::Incomplete, message);
        assert!(matches!(
            check("Result incomplete: Write stall"),
            StoreWriteCheck::Stalled
        ));
        assert!(matches!(
            check("Result incomplete: IO error: While appending to file: x/000004.log"),
            StoreWriteCheck::Refused(StorageError::Io(_))
        ));
        assert!(matches!(
            check("Result incomplete: IO error: No space left on device: While appending"),
            StoreWriteCheck::Refused(StorageError::WriteStopped)
        ));
        assert!(matches!(
            refusal_of(&ErrorKind::IOError, "IO error: No space left on device"),
            StoreWriteCheck::Refused(StorageError::NoSpace)
        ));
    }
}
