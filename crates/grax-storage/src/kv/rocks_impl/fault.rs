//! The RocksDB fault decorator: an armed [`FaultPlan`] is consulted at the commit boundary, after
//! every write of the commit is pending and before the engine commit. A refusal there applies
//! nothing, and a panic there unwinds through Grax's own frames only. A failure after the engine
//! applied a commit, or a partial sync, is not modeled. Every item is test or fault-injection
//! surface.

#[cfg(all(not(feature = "backend-redb"), any(test, feature = "fault-injection")))]
use std::path::Path;

#[cfg(any(test, feature = "fault-injection"))]
use crate::{kv::fault::FaultPlan, StorageError};

#[cfg(all(not(feature = "backend-redb"), any(test, feature = "fault-injection")))]
use super::definitions::create_reserved;
#[cfg(any(test, feature = "fault-injection"))]
use super::{definitions::NativeTxn, RocksDatabaseOwner};

#[cfg(all(not(feature = "backend-redb"), any(test, feature = "fault-injection")))]
impl RocksDatabaseOwner {
    /// Creates a store as `create` does and hands it `plan`, so the initialization commit is the
    /// first one the plan sees. The cache size is accepted and not applied.
    pub(crate) fn create_with_fault_plan_for_test(
        path: &Path,
        _cache_size: usize,
        plan: FaultPlan,
    ) -> Result<Self, StorageError> {
        let mut owner = Self::from_native(create_reserved(path)?);
        owner.faults = Some(plan);
        Ok(owner)
    }
}

#[cfg(any(test, feature = "fault-injection"))]
impl RocksDatabaseOwner {
    /// Runs the plan's armed faults against one pending commit, in the order the redb decorator
    /// uses.
    pub(super) fn before_commit(&self, txn: &NativeTxn<'_>) -> Result<(), StorageError> {
        let Some(plan) = &self.faults else {
            return Ok(());
        };
        if let Some(payload) = plan.take_commit_failure() {
            return Err(StorageError::Io(payload));
        }
        // A budget rejects only a length above what remains, so the charge must never be zero: the
        // pending batch has a positive size even for the smallest commit.
        if plan.check_no_space_budget(txn.get_writebatch().size_in_bytes() as u64) {
            return Err(StorageError::Io(
                "simulated no-space (neutral fault plan)".to_owned(),
            ));
        }
        if plan.check_intermittent_failure() {
            return Err(StorageError::Io(
                "simulated transient I/O failure (neutral fault plan)".to_owned(),
            ));
        }
        plan.wait_if_blocked();
        plan.check_commit_panic();
        plan.check_panic_at_durability_stage();
        Ok(())
    }
}
