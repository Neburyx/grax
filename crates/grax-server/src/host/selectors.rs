//! Named failures of a start, for tests of the built server. Compiled only with `host-selectors`.
//!
//! `GRAX_HOST_SELECTOR` names one. Each says `event=selector name=<name>`: one that acts from a
//! probe says it on the error stream as it acts, and one that arms a failure inside another part
//! says it there as it arms. One that refuses a line wraps both streams, as the log may be on the
//! output, and says it on the stream it refuses the line on.
//!
//! Besides these failures of a start, a name can hold the server's work (see `holds`), fail the
//! HTTP listener (while it serves, or as it is joined at the shutdown), report the shutdown's
//! commit step as failed once it has done its work, or panic the shutdown coordinator twice, so
//! that the durable work is finished by a second attempt.

use std::any::Any;
use std::ffi::OsString;
use std::hint::black_box;
use std::io::{self, Write};
use std::sync::{Arc, Mutex, PoisonError};

use grax_core::MemoryOwner;
use grax_storage::{arm_scheduler_start_fault_for_test, SchedulerStartFault};

use super::{holds, logging::SharedStream, Diagnostics, Failure, Probes};
use crate::lifecycle::FaultPoint;
use crate::listener::ListenerFault;
use crate::ShutdownStep;

use super::seam_texts::SERVING_NAMES;
pub(super) use super::seam_texts::{NAMES, SELECTOR_VARIABLE as VARIABLE};

#[derive(Clone, Copy)]
enum Selector {
    /// The facade's scheduler does not start.
    Scheduler(SchedulerStartFault),
    FacadeRefused,
    FacadePanic,
    LogRefused,
    /// The line with one of these in it, compact or JSON, is not written.
    Line([&'static str; 2]),
    ServiceClaimed,
    ServiceCapacity,
    ServicePanic,
    HandoverPanic,
    ServingPanic,
    Listener(ListenerFault),
    Hold(holds::Wanted),
    StepFailure,
    CoordinatorPanic,
}

/// In the order of [`NAMES`].
const SELECTORS: [Selector; NAMES.len()] = [
    Selector::Scheduler(SchedulerStartFault::Fail),
    Selector::Scheduler(SchedulerStartFault::Panic),
    Selector::FacadeRefused,
    Selector::FacadePanic,
    Selector::LogRefused,
    Selector::Line(["event=identity", r#""event":"identity""#]),
    Selector::Line(["protocol=grpc address=", r#""protocol":"grpc","address""#]),
    Selector::Line(["event=startup_report", r#""event":"startup_report""#]),
    Selector::ServiceClaimed,
    Selector::ServiceCapacity,
    Selector::ServicePanic,
    Selector::HandoverPanic,
    Selector::ServingPanic,
];

/// In the order of [`SERVING_NAMES`].
const SERVING: [Selector; SERVING_NAMES.len()] = [
    Selector::Listener(ListenerFault::Panic),
    Selector::Listener(ListenerFault::FailAtJoin),
    holding(true, false, false),
    holding(false, true, false),
    holding(false, false, true),
    holding(true, true, false),
    Selector::Hold(holds::Wanted {
        read: false,
        commit: false,
        maintenance: false,
        backup: true,
    }),
    Selector::StepFailure,
    Selector::CoordinatorPanic,
];

const fn holding(read: bool, commit: bool, maintenance: bool) -> Selector {
    Selector::Hold(holds::Wanted {
        read,
        commit,
        maintenance,
        backup: false,
    })
}

/// What a selector holds so that a later step fails, until the database is closed.
type Held = Arc<Mutex<Option<Box<dyn Any + Send>>>>;

/// Says that the selector acted.
#[derive(Clone)]
struct Said {
    stream: SharedStream,
    line: String,
}

impl Said {
    fn say(&self) {
        let mut stream = self.stream.lock();
        let _ = stream.write_all(self.line.as_bytes());
        let _ = stream.flush();
    }
}

/// A stream that refuses every write holding one of `refused`.
struct Refusing {
    inner: Box<dyn Write + Send>,
    refused: [&'static str; 2],
    line: String,
}

impl Write for Refusing {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let text = String::from_utf8_lossy(bytes);
        if self.refused.iter().any(|part| text.contains(part)) {
            self.inner.write_all(self.line.as_bytes())?;
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.inner.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Arm what the variable names. Without it nothing is changed. The configuration reads no such name,
/// so it is left in the environment.
pub(super) fn arm(
    environment: &[(OsString, OsString)],
    output: &SharedStream,
    diagnostics: &Diagnostics,
    probes: &mut Probes,
) -> Result<(), Failure> {
    let mut values = environment
        .iter()
        .filter(|(key, _)| key == black_box(VARIABLE))
        .map(|(_, value)| value);
    let value = match (values.next(), values.next()) {
        (None, _) => return Ok(()),
        (Some(value), None) => value,
        _ => return Err(Failure::new("selector", "repeated")),
    };
    let (name, selector) = NAMES
        .into_iter()
        .zip(SELECTORS)
        .chain(SERVING_NAMES.into_iter().zip(SERVING))
        .find(|(name, _)| value == name)
        .ok_or_else(|| Failure::new("selector", "unknown"))?;

    let line = format!(
        "engine_identity={} event=selector name={name}\n",
        diagnostics.engine
    );
    let said = Said {
        stream: diagnostics.stream.clone(),
        line: line.clone(),
    };
    match selector {
        Selector::Scheduler(fault) => {
            probes.before_construction = Some(Box::new(move |_| {
                said.say();
                arm_scheduler_start_fault_for_test(fault);
            }));
        }
        Selector::FacadeRefused => {
            let held = held_until_close(probes);
            probes.before_construction = Some(Box::new(move |storage| {
                said.say();
                // Less is left than the facade's scheduler reserves.
                let governor = storage.governor();
                let room = governor.cap() - governor.in_use() - 100;
                hold(&held, governor.try_reserve(MemoryOwner::Query, room));
            }));
        }
        Selector::FacadePanic => {
            probes.before_construction = Some(Box::new(move |_| {
                said.say();
                panic!("selected panic before the facade");
            }));
        }
        Selector::LogRefused => {
            probes.before_construction = Some(Box::new(move |_| {
                said.say();
                // The host's own log then finds one installed.
                let _ = tracing::subscriber::set_global_default(
                    tracing::subscriber::NoSubscriber::default(),
                );
            }));
        }
        Selector::Line(refused) => {
            // A required line goes to the log's stream, which may be the output.
            for stream in [&diagnostics.stream, output] {
                let mut stream = stream.lock();
                let inner = std::mem::replace(&mut *stream, Box::new(io::sink()));
                *stream = Box::new(Refusing {
                    inner,
                    refused,
                    line: line.clone(),
                });
            }
        }
        Selector::ServiceClaimed => {
            let held = held_until_close(probes);
            probes.after_construction = Some(Box::new(move |database| {
                said.say();
                hold(&held, database.try_claim_service(1));
            }));
        }
        Selector::ServiceCapacity => {
            let held = held_until_close(probes);
            probes.after_construction = Some(Box::new(move |database| {
                said.say();
                // Enough is left for the host's log, and not for the service's after it.
                let governor = database.governor();
                let room = governor.cap() - governor.in_use() - (100 << 20);
                hold(&held, governor.try_reserve(MemoryOwner::Query, room));
            }));
        }
        Selector::ServicePanic => {
            probes.before_construction = Some(Box::new(move |_| {
                said.say();
                // For the service's start, which this thread makes.
                crate::hosted::arm_start_panic();
            }));
        }
        Selector::HandoverPanic => {
            probes.before_handover = Some(Box::new(move || {
                said.say();
                panic!("selected panic before the handover");
            }));
        }
        Selector::Listener(fault) => {
            said.say();
            // For the bind, which this thread makes.
            crate::listener::arm_fault(fault);
        }
        Selector::Hold(wanted) => {
            let directory = environment
                .iter()
                .find(|(key, _)| key == black_box(holds::DIRECTORY))
                .ok_or_else(|| Failure::new("selector", "no_hold_directory"))?;
            said.say();
            holds::arm(wanted, directory.1.clone().into(), probes);
        }
        Selector::StepFailure => {
            probes.serving = Some(Box::new(move |service| {
                Box::pin(async move {
                    said.say();
                    let coordinator = service.shutdown_coordinator();
                    coordinator.fail_step_for_test(ShutdownStep::FinishCommits);
                })
            }));
        }
        Selector::CoordinatorPanic => {
            probes.serving = Some(Box::new(move |service| {
                Box::pin(async move {
                    said.say();
                    // The second is while it recovers from the first, so its task fails.
                    let coordinator = service.shutdown_coordinator();
                    let before = FaultPoint::BeforeBarrier(ShutdownStep::CancelWork);
                    let after = FaultPoint::BarrierRecorded(ShutdownStep::FinishCommits);
                    coordinator.arm_fault_for_test(before);
                    coordinator.arm_fault_for_test(after);
                })
            }));
        }
        Selector::ServingPanic => {
            probes.serving = Some(Box::new(move |_| {
                Box::pin(async move {
                    said.say();
                    panic!("selected panic while serving");
                })
            }));
        }
    }
    Ok(())
}

fn held_until_close(probes: &mut Probes) -> Held {
    let held = Held::default();
    let release = Arc::clone(&held);
    probes.close = Some(Box::new(move |_| {
        release
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }));
    held
}

/// Panics if it was not to be had, as the selector would then do nothing.
fn hold<T: Send + 'static, E: std::fmt::Debug>(held: &Held, taken: Result<T, E>) {
    let taken = taken.expect("what the selector takes is free");
    *held.lock().unwrap_or_else(PoisonError::into_inner) = Some(Box::new(taken));
}
