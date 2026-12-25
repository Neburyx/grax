//! The readings of the memory classes, memtables and governor. The storage layer classifies and the
//! governor counts; nothing is classified here.

use std::sync::{Mutex, PoisonError};

use grax_core::{MemoryGovernor, MemoryOwner};
use grax_storage::{
    ClassUse, Figure, MemoryAccounting, MemoryClass, MemoryClassName, MemoryPressure, StorageError,
};

use super::catalogue::Signal;
use super::registry::{Reading, Reason};
use super::sampler::reading;

/// The largest use sampled for each class. A read that gives no use leaves it as it is.
#[derive(Default)]
pub(super) struct HighWater(Mutex<Vec<(MemoryClassName, u64)>>);

impl HighWater {
    /// Takes `value` into the mark of `class` and returns the mark.
    fn raise(&self, class: MemoryClassName, value: u64) -> u64 {
        // Each change is one assignment or push.
        let mut marks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match marks.iter_mut().find(|(marked, _)| *marked == class) {
            Some((_, mark)) => {
                *mark = value.max(*mark);
                *mark
            }
            None => {
                marks.push((class, value));
                value
            }
        }
    }
}

/// What `signal` reads from the classes of `accounting` and from `governor`. `None` if it is read
/// from neither.
pub(super) fn memory_reading(
    accounting: &Result<MemoryAccounting, StorageError>,
    pressure: Option<&MemoryPressure>,
    governor: &MemoryGovernor,
    high_water: &HighWater,
    signal: Signal,
) -> Option<Reading> {
    let failed = Reading::Unavailable(Reason::ReadFailed);
    let row = |name| -> Option<&MemoryClass> {
        let classes = &accounting.as_ref().ok()?.classes;
        classes.iter().find(|class| class.name == name)
    };
    let used = |name| row(name).map_or(failed, |class| class_use(&class.used));
    let memtable = |figure: fn(&MemoryAccounting) -> &Figure<u64>| {
        let accounting = accounting.as_ref().ok();
        accounting.map_or(failed, |accounting| reading(figure(accounting)))
    };
    let counted = |bytes: usize| Reading::Value(bytes as u64);
    Some(match signal {
        Signal::ClassInfo(_) => Reading::Value(1),
        Signal::PressureRaised(kind) => pressure.map_or(failed, |pressure| {
            let raised = pressure.signals.iter().any(|signal| signal.kind == kind);
            Reading::Value(u64::from(raised))
        }),
        Signal::ClassBound(name) => row(name)
            .and_then(|class| class.bound.value)
            .map_or(failed, Reading::Value),
        Signal::ClassUsed(name) => used(name),
        Signal::ClassSampledHighWater(name) => match used(name) {
            Reading::Value(value) => Reading::Value(high_water.raise(name, value)),
            Reading::Partial(value) => Reading::Partial(high_water.raise(name, value)),
            unavailable => unavailable,
        },
        Signal::ForegroundPeak => counted(governor.peak_by(MemoryOwner::WriteOverlay)),
        Signal::GovernorCeiling => counted(governor.cap()),
        Signal::GovernorInUse => counted(governor.in_use()),
        Signal::GovernorPeak => counted(governor.peak()),
        Signal::QueryReserved => counted(governor.in_use_by(MemoryOwner::Query)),
        Signal::QueryReservedPeak => counted(governor.peak_by(MemoryOwner::Query)),
        Signal::MemtableActive => memtable(|accounting| &accounting.engine.memtable_active),
        Signal::MemtableUnflushed => memtable(|accounting| &accounting.engine.memtable_unflushed),
        Signal::MemtableRetained => memtable(|accounting| &accounting.engine.memtable_retained),
        _ => return None,
    })
}

fn class_use(used: &ClassUse) -> Reading {
    match used {
        ClassUse::Available(value) => Reading::Value(*value),
        ClassUse::Partial(value, _) => Reading::Partial(*value),
        ClassUse::NotExposed(_) => Reading::Unavailable(Reason::UnsupportedPlatform),
        _ => Reading::Unavailable(Reason::ReadFailed),
    }
}
