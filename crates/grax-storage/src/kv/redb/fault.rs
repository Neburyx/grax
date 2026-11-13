//! The selected implementation's own fault-injection backend (Phase R Slice 6): the one place a
//! `redb::StorageBackend` is armed by a neutral `FaultPlan`. Portable (`Mutex<File>` + `Seek`), not
//! unix-specific positional I/O (widened in sub-slice 6b) -- FI-02/03/04's own consumer files are
//! cross-platform, unlike FI-01's.
#![cfg(any(test, feature = "fault-injection"))]

use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Mutex;

use super::super::fault::FaultPlan;

/// Wraps a real file; every `write` first checks `plan`'s one-shot commit-failure arm, then its
/// persistent semantic no-space byte budget, then its persistent intermittent-failure arm, then its
/// persistent blocked-commit barrier (which only delays -- it never fails the write), then its
/// one-shot named-thread commit panic, and only delegates to the real file once none of the first
/// four fire, the barrier (if armed) has released, and the panic (if armed) did not match this
/// thread. `sync_data` separately checks `plan`'s one-shot durability-stage panic before delegating.
/// redb buffers a transaction's pages and flushes them at commit, so the first `write`/`sync_data`
/// call after arming any check is the commit flush itself -- no unbounded loop or sleep required,
/// the same shared property the deleted `CommitFailBackend`, `DiskFullBackend`, `FlakyBackend`,
/// `GatedBackend`, `SchedulerPanicBackend`, and `PanicOnSyncBackend` each relied on, though none of
/// the six checks reproduces any deleted backend's own file-offset/growth/condvar-per-instance
/// mechanics. `read`/`set_len` are never intercepted by any mode.
#[derive(Debug)]
pub(crate) struct RedbFaultBackend {
    file: Mutex<std::fs::File>,
    plan: FaultPlan,
}

impl RedbFaultBackend {
    pub(crate) fn new(file: std::fs::File, plan: FaultPlan) -> Self {
        Self {
            file: Mutex::new(file),
            plan,
        }
    }
}

impl redb::StorageBackend for RedbFaultBackend {
    fn len(&self) -> Result<u64, std::io::Error> {
        Ok(self.file.lock().unwrap().metadata()?.len())
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), std::io::Error> {
        let mut f = self.file.lock().unwrap();
        f.seek(SeekFrom::Start(offset))?;
        f.read_exact(out)
    }
    fn set_len(&self, len: u64) -> Result<(), std::io::Error> {
        self.file.lock().unwrap().set_len(len)
    }
    fn sync_data(&self) -> Result<(), std::io::Error> {
        self.plan.check_panic_at_durability_stage();
        self.file.lock().unwrap().sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), std::io::Error> {
        if let Some(payload) = self.plan.take_commit_failure() {
            return Err(std::io::Error::other(payload));
        }
        if self.plan.check_no_space_budget(data.len() as u64) {
            return Err(std::io::Error::other(
                "simulated no-space (neutral fault plan)",
            ));
        }
        if self.plan.check_intermittent_failure() {
            return Err(std::io::Error::other(
                "simulated transient I/O failure (neutral fault plan)",
            ));
        }
        self.plan.wait_if_blocked();
        self.plan.check_commit_panic();
        let mut f = self.file.lock().unwrap();
        f.seek(SeekFrom::Start(offset))?;
        f.write_all(data)
    }
}
