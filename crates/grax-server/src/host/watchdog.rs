//! Ends the process if something blocks once a run has been allowed to end: the caller's streams,
//! the teardown of the runtime, what an embedder drops and the exit handlers.
//!
//! It is one thread, started before anything is acquired and only where the caller asked for it. It
//! is told the class of each failure and, once, to start its limit. When the limit passes it ends
//! the process without exit handlers and writes nothing: no write could be made sure not to block.
//! So it waits on its own channel and the monotonic clock alone, never on the runtime, a stream or
//! the log. It is never disarmed.

use std::io;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use super::ExitClass;
use crate::bootstrap::DEFAULT_SHUTDOWN_LIMITS;

/// What the limit adds to the runtime teardown limit, which runs inside it.
const MARGIN: Duration = Duration::from_secs(5);

enum Message {
    /// A failure of the run was decided.
    Class(ExitClass),
    /// Nothing is left that the process must be kept alive for.
    Arm(Duration),
}

/// What the thread has been told.
struct Watch {
    /// The exit number of a forced end.
    code: u8,
    deadline: Option<Instant>,
}

impl Watch {
    fn new() -> Self {
        // A forced end is never clean.
        Watch {
            code: ExitClass::ShutdownStepFailed.code(),
            deadline: None,
        }
    }

    fn take(&mut self, message: Message, now: Instant) {
        match message {
            Message::Class(ExitClass::Clean) => {}
            Message::Class(class) => self.code = class.code(),
            // The first one fixes the deadline.
            Message::Arm(limit) => {
                self.deadline.get_or_insert(now + limit);
            }
        }
    }
}

/// The run's end of the watchdog. One that was not started does nothing.
pub(super) struct Watchdog {
    thread: Option<Sender<Message>>,
    teardown: Duration,
}

impl Default for Watchdog {
    fn default() -> Self {
        Watchdog {
            thread: None,
            teardown: DEFAULT_SHUTDOWN_LIMITS.runtime_teardown(),
        }
    }
}

impl Watchdog {
    /// Start the thread.
    #[cfg(unix)]
    pub(super) fn start(&mut self) -> io::Result<()> {
        let (thread, told) = mpsc::channel();
        thread::Builder::new()
            .name("grax-watchdog".to_owned())
            .spawn(move || watch(told))?;
        self.thread = Some(thread);
        Ok(())
    }

    /// The configured runtime teardown limit, in place of the default one.
    pub(super) fn set_teardown(&mut self, teardown: Duration) {
        self.teardown = teardown;
    }

    /// A failure of the run was decided. The last one told is the number of a forced end.
    pub(super) fn class(&self, class: ExitClass) {
        self.tell(Message::Class(class));
    }

    /// Start the limit, unless it has started. Call it only when the database close has returned or
    /// will not run, or no database is held, no durable work is unfinished and no late close is due
    /// or running.
    pub(super) fn arm(&self) {
        self.tell(Message::Arm(self.teardown.saturating_add(MARGIN)));
    }

    fn tell(&self, message: Message) {
        if let Some(thread) = &self.thread {
            // The thread outlives every sender unless it is ending the process.
            let _ = thread.send(message);
        }
    }
}

#[cfg(unix)]
fn watch(told: Receiver<Message>) {
    let mut watch = Watch::new();
    loop {
        let message = match watch.deadline {
            None => match told.recv() {
                Ok(message) => message,
                // The run ended without being allowed to be ended.
                Err(_) => return,
            },
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                match told.recv_timeout(left) {
                    Ok(message) => message,
                    Err(RecvTimeoutError::Timeout) => break,
                    // The run returned. What follows it can still block.
                    Err(RecvTimeoutError::Disconnected) => {
                        thread::sleep(deadline.saturating_duration_since(Instant::now()));
                        break;
                    }
                }
            }
        };
        watch.take(message, Instant::now());
    }
    signal_hook::low_level::exit(i32::from(watch.code));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn after(messages: impl IntoIterator<Item = Message>) -> Watch {
        let (mut watch, now) = (Watch::new(), Instant::now());
        for message in messages {
            watch.take(message, now);
        }
        watch
    }

    #[test]
    fn the_first_limit_stands() {
        let (mut watch, now) = (Watch::new(), Instant::now());
        assert_eq!(watch.deadline, None);
        watch.take(Message::Arm(Duration::from_secs(7)), now);
        let later = now + Duration::from_secs(3);
        watch.take(Message::Arm(Duration::from_secs(60)), later);
        assert_eq!(watch.deadline, Some(now + Duration::from_secs(7)));
    }

    #[test]
    fn the_number_is_the_last_failure_told_before_or_after_the_limit() {
        use ExitClass::{Clean, ListenerBindFailure, TaskPanicked};

        let arm = || Message::Arm(Duration::from_secs(1));
        assert_eq!(after([]).code, 7);
        assert_eq!(after([Message::Class(Clean), arm()]).code, 7);
        let told = [Message::Class(ListenerBindFailure), arm()];
        assert_eq!(after(told).code, 5);
        let told = [
            Message::Class(ListenerBindFailure),
            arm(),
            Message::Class(TaskPanicked),
            Message::Class(Clean),
        ];
        assert_eq!(after(told).code, 6);
    }
}
