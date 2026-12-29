//! How many client connections are kept, over all the listeners that share a [`Connections`].
//!
//! A connection takes a [`Slot`] when it is accepted. The slot is held by the connection's record,
//! which the connection's socket, every request in progress and every piece of an answer not yet
//! sent hold, so it is given back only when the last of them has gone.
//!
//! When every slot is taken, the connection that has gone longest without a request is closed, one
//! with no write waiting on its client first, and the newcomer is used once that one has ended. A
//! connection with a request in progress is never closed for this. A newcomer is closed instead,
//! with nothing read from it or written to it, where there is no connection to close for it, or
//! where too many already wait.
//!
//! A request is in progress from the moment a service takes it on until its answer has been handed
//! on; a head or a body that is on its way before then does not count. An HTTP/1 client that sends a
//! further request early and then leaves is not noticed, so its slot is held until the handler ends.
//!
//! A closing connection of the HTTP port is shut down by its server: HTTP/2 says which requests it
//! still takes. One of the gRPC port is given nothing to read for [`CLOSE_PAUSE`], and after that
//! the end of its input once its driver has had a turn in which it wrote nothing. What either writes
//! still goes out,
//! until its socket is failed at [`CLOSE_GRACE`], to the moment where the connection is polled; a
//! stopping listener cuts both times to its own limit. So an answer whose request was over before
//! the close is written whole, unless the client does not take it in that time or had sent more
//! that was never read. A request that the server had read and refused is told so where its task
//! runs within the pause: by the status, and the text beside it only as far as the client has given
//! room. Anything else sees a plain disconnect, and may or may not be told.
//!
//! A connection with no request in progress is also closed once it has had none for too long: see
//! [`crate::connection_clock`].
//!
//! The listeners accept before they look here, so each may have one socket besides the count while
//! it is being looked at.
//!
//! Nothing here reads or writes: what drives a connection asks its [`Admitted`] whether the
//! connection may be used, and its [`Gate`] whether it is closing.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
#[cfg(test)]
use std::sync::atomic::AtomicU8;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::{Instant, Sleep};

use crate::connection_clock::{Limit, Limits};

/// The most client connections a server keeps, unless the limit on open files allows fewer.
pub(crate) const DEFAULT_MAX_CONNECTIONS: usize = 1024;

/// How long a newcomer waits for the connection closed for it to end.
const ADMISSION_WAIT: Duration = Duration::from_secs(1);

/// The most newcomers that wait at once: they are open sockets besides the connections kept, and
/// this many are enough to take a burst while those closed for them end.
const MOST_WAITING: usize = 16;

/// How long a closing connection is given nothing to read, so that a task which is ready to run,
/// such as the one refusing a request already read, has its turn. A pause, not a promise.
pub(crate) const CLOSE_PAUSE: Duration = Duration::from_millis(50);

/// When the socket of a closing connection is failed: half of the newcomer's wait, so that the
/// newcomer is still there when the slot comes back.
pub(crate) const CLOSE_GRACE: Duration = Duration::from_millis(500);

/// How often the longest idle connection is looked for again, when the one found has had a request.
/// After that the newcomer is refused, though another may be idle.
const CHOICES: usize = 3;

/// The least time between two lines of one kind.
const LINE_INTERVAL: Duration = Duration::from_secs(60);

/// The bit of [`Gate::state`] that says the connection is being closed; the others count its calls.
const CLOSING: usize = 1 << (usize::BITS - 1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether one connection has requests in progress or is being closed, and never both.
#[derive(Default)]
pub(crate) struct Gate {
    state: AtomicUsize,
    /// The count goes down, and the connection is closed, only under this lock.
    times: Mutex<Times>,
    /// Set while a write waits for the client.
    write_stalled: AtomicBool,
    /// Set while the connection waits for the one closed for it.
    waiting: AtomicBool,
    /// The task driving the connection.
    task: Mutex<Option<Waker>>,
    /// [`REFUSE_THE_CALL`] or [`CLOSE_AFTER_THE_CALL`], to close at a fixed point of a request.
    #[cfg(test)]
    at_call: AtomicU8,
}

#[derive(Default)]
struct Times {
    /// When it was accepted, became usable or last ended a request.
    idle_since: Option<Instant>,
    closed_at: Option<Instant>,
    /// Set once a request has ended.
    requested: bool,
}

#[cfg(test)]
pub(crate) const REFUSE_THE_CALL: u8 = 1;
#[cfg(test)]
pub(crate) const CLOSE_AFTER_THE_CALL: u8 = 2;
/// With either: nothing else runs until the pause is over.
#[cfg(test)]
pub(crate) const THEN_HOLD: u8 = 4;

impl Gate {
    /// Count a request in; `false` if the connection is being closed, so that it must not be run.
    pub(crate) fn enter(&self) -> bool {
        #[cfg(test)]
        self.close_at(REFUSE_THE_CALL);
        self.state
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |state| {
                (state & CLOSING == 0).then(|| state + 1)
            })
            .is_ok()
    }

    pub(crate) fn leave(&self) {
        let mut times = lock(&self.times);
        times.idle_since = Some(Instant::now());
        times.requested = true;
        let last = self.state.fetch_sub(1, Ordering::SeqCst) == 1;
        drop(times);
        if last {
            // The driver sets its clock for the time without a request.
            self.wake();
        }
        #[cfg(test)]
        self.close_at(CLOSE_AFTER_THE_CALL);
    }

    #[cfg(test)]
    fn close_at(&self, point: u8) {
        let at = self.at_call.load(Ordering::SeqCst);
        if at & point != 0 && self.close_if_idle() && at & THEN_HOLD != 0 {
            // The tests' runtime has one thread, so the driver is not polled meanwhile.
            std::thread::sleep(CLOSE_PAUSE + Duration::from_millis(1));
        }
    }

    /// The requests in progress.
    pub(crate) fn calls(&self) -> usize {
        self.state.load(Ordering::SeqCst) & !CLOSING
    }

    fn idle_since(&self) -> Option<Instant> {
        lock(&self.times).idle_since
    }

    /// With no request in progress and not closing: since when, and whether there has been a
    /// request at all.
    pub(crate) fn without_a_call(&self) -> Option<(Instant, bool)> {
        // A busy connection pays no lock for this at each poll.
        if self.state.load(Ordering::SeqCst) != 0 {
            return None;
        }
        let times = lock(&self.times);
        let none = self.state.load(Ordering::SeqCst) == 0;
        times
            .idle_since
            .filter(|_| none)
            .map(|since| (since, times.requested))
    }

    /// Start closing, if there is no request in progress and it is not closing yet; with `since`,
    /// only if it has been without one since then. The caller wakes the driver.
    pub(crate) fn close(&self, since: Option<Instant>) -> bool {
        let mut times = lock(&self.times);
        if since.is_some() && times.idle_since != since {
            return false;
        }
        let closed = self
            .state
            .compare_exchange(0, CLOSING, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        if closed {
            times.closed_at = Some(Instant::now());
        }
        closed
    }

    /// Start closing the connection, if it has no request in progress and is not closing yet.
    #[cfg(test)]
    pub(crate) fn close_if_idle(&self) -> bool {
        let closed = self.close(None);
        if closed {
            self.wake();
        }
        closed
    }

    fn is_closing(&self) -> bool {
        self.state.load(Ordering::SeqCst) & CLOSING != 0
    }

    /// Since when the connection has been closing, if it is.
    pub(crate) fn closed_at(&self) -> Option<Instant> {
        if !self.is_closing() {
            return None;
        }
        lock(&self.times).closed_at
    }

    pub(crate) fn set_write_stalled(&self, stalled: bool) {
        self.write_stalled.store(stalled, Ordering::SeqCst);
    }

    /// Note the task to wake when something here changes.
    pub(crate) fn watch(&self, cx: &Context<'_>) {
        *lock(&self.task) = Some(cx.waker().clone());
    }

    pub(crate) fn wake(&self) {
        let task = lock(&self.task).take();
        if let Some(task) = task {
            task.wake();
        }
    }
}

struct Entry {
    gate: Arc<Gate>,
    /// Told when this connection has ended: the newcomer it was closed for.
    successor: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
struct Table {
    next: u64,
    entries: BTreeMap<u64, Entry>,
}

/// One kind of line, at most one in [`LINE_INTERVAL`].
#[derive(Default)]
struct Lines {
    written_at: Option<Instant>,
    unreported: u64,
}

impl Lines {
    /// Count one at `now`. `Some` is the number to report: those since the last line.
    fn count(&mut self, now: Instant) -> Option<u64> {
        self.unreported += 1;
        let quiet = self
            .written_at
            .is_some_and(|at| now.saturating_duration_since(at) < LINE_INTERVAL);
        if quiet {
            return None;
        }
        self.written_at = Some(now);
        Some(std::mem::take(&mut self.unreported))
    }
}

/// The client connections of the listeners that share this.
pub(crate) struct Connections {
    most: usize,
    most_waiting: usize,
    /// The newcomers that wait, counted up under the table's lock.
    waiting: AtomicUsize,
    #[cfg(test)]
    pub(crate) at_call: AtomicU8,
    table: Mutex<Table>,
    refused: Mutex<Lines>,
    closed: Mutex<Lines>,
    /// How long a connection may go without a request.
    pub(crate) limits: Limits,
    silent: Mutex<Lines>,
    slow_head: Mutex<Lines>,
}

/// The most connections to keep, and newcomers to have waiting, where `configured` are asked for
/// and the process may have `open_files`: together at most half of them, so that the database has
/// the rest.
fn within(configured: usize, open_files: Option<u64>) -> (usize, usize) {
    let half = open_files.map_or(usize::MAX, |limit| {
        usize::try_from(limit / 2).unwrap_or(usize::MAX)
    });
    let waiting = (half / 4).clamp(1, MOST_WAITING);
    (configured.min(half.saturating_sub(waiting)).max(1), waiting)
}

impl Connections {
    #[cfg(test)]
    pub(crate) fn new(most: usize) -> Arc<Self> {
        Self::with(most, MOST_WAITING)
    }

    fn with(most: usize, most_waiting: usize) -> Arc<Self> {
        Arc::new(Self {
            most,
            most_waiting,
            waiting: AtomicUsize::new(0),
            #[cfg(test)]
            at_call: AtomicU8::new(0),
            table: Mutex::default(),
            refused: Mutex::default(),
            closed: Mutex::default(),
            limits: Limits::default(),
            silent: Mutex::default(),
            slow_head: Mutex::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn with_limits(most: usize, limits: Limits) -> Arc<Self> {
        let mut connections = Self::new(most);
        Arc::get_mut(&mut connections).expect("not shared").limits = limits;
        connections
    }

    /// Note that a connection was closed for passing `limit`. An idle one is not worth a line.
    pub(crate) fn timed_out(&self, limit: Limit) {
        match limit {
            Limit::FirstRequest => self.note(&self.silent, "a connection sent no request in time"),
            Limit::Head => self.note(&self.slow_head, "a request head did not arrive in time"),
            Limit::Idle => {}
        }
    }

    /// Keep at most `configured` connections, or what the limit on open files allows.
    pub(crate) fn within_file_limit(configured: usize) -> Arc<Self> {
        let limit = grax_storage::open_file_limits().map(|(soft, _)| soft);
        let (most, most_waiting) = within(configured, limit);
        if most < configured {
            tracing::warn!(
                configured,
                most,
                "fewer client connections are kept than configured: \
                 they may use half of the files this process may have open"
            );
        }
        Self::with(most, most_waiting)
    }

    /// A slot for a newcomer, or `None` if it must be closed.
    pub(crate) fn admit(self: &Arc<Self>) -> Option<(Slot, Admitted)> {
        let gate = Arc::new(Gate::default());
        lock(&gate.times).idle_since = Some(Instant::now());
        #[cfg(test)]
        gate.at_call
            .store(self.at_call.load(Ordering::SeqCst), Ordering::SeqCst);
        let mut victim = None;
        let mut wait = Wait::None;
        let id = {
            let mut table = lock(&self.table);
            if table.entries.len() >= self.most {
                let room = (self.waiting.load(Ordering::SeqCst) < self.most_waiting)
                    .then(|| make_room(&table))
                    .flatten();
                let Some((of, woken)) = room else {
                    drop(table);
                    self.note(&self.refused, "new connections closed: no room can be made");
                    return None;
                };
                let (told, freed) = oneshot::channel();
                table.entries.get_mut(&of)?.successor = Some(told);
                gate.waiting.store(true, Ordering::SeqCst);
                self.waiting.fetch_add(1, Ordering::SeqCst);
                victim = woken;
                let deadline = Instant::now() + ADMISSION_WAIT;
                wait = Wait::For {
                    freed,
                    deadline,
                    timer: Box::pin(tokio::time::sleep_until(deadline)),
                    connections: Arc::clone(self),
                };
            }
            let id = table.next;
            table.next += 1;
            table.entries.insert(
                id,
                Entry {
                    gate: Arc::clone(&gate),
                    successor: None,
                },
            );
            id
        };
        if let Some(victim) = victim {
            victim.wake();
            self.note(&self.closed, "idle connections closed to take new ones");
        }
        let slot = Slot {
            connections: Arc::clone(self),
            id,
        };
        Some((slot, Admitted { gate, wait }))
    }

    /// The newcomer with `gate` waits no more, if it did.
    fn waits_no_more(&self, gate: &Gate) {
        if gate.waiting.swap(false, Ordering::SeqCst) {
            self.waiting.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn note(&self, lines: &Mutex<Lines>, message: &'static str) {
        let due = lock(lines).count(Instant::now());
        if let Some(count) = due {
            tracing::warn!(count, most = self.most, "{message}");
        }
    }

    #[cfg(test)]
    pub(crate) fn calls(&self) -> usize {
        let table = lock(&self.table);
        table.entries.values().map(|entry| entry.gate.calls()).sum()
    }

    /// The slots that are taken.
    #[cfg(test)]
    pub(crate) fn open(&self) -> usize {
        lock(&self.table).entries.len()
    }
}

/// The id of a connection for a newcomer to wait for: one already closing that nobody waits for any
/// more, or else the one that has been without a request the longest, which is closed and whose gate
/// is given to be woken. One with a write waiting on its client goes after those without.
fn make_room(table: &Table) -> Option<(u64, Option<Arc<Gate>>)> {
    for _ in 0..CHOICES {
        let mut oldest = None;
        for (&id, entry) in &table.entries {
            let gate = &entry.gate;
            if gate.is_closing() {
                if entry.successor.as_ref().is_none_or(|told| told.is_closed()) {
                    return Some((id, None));
                }
                continue;
            }
            if gate.waiting.load(Ordering::SeqCst) || gate.calls() > 0 {
                continue;
            }
            let stalled = gate.write_stalled.load(Ordering::SeqCst);
            let key = (stalled, gate.idle_since(), id);
            if oldest.is_none_or(|oldest| key < oldest) {
                oldest = Some(key);
            }
        }
        let (_, since, id) = oldest?;
        let gate = &table.entries[&id].gate;
        // It may have had a request since the look.
        if gate.close(since) {
            return Some((id, Some(Arc::clone(gate))));
        }
    }
    None
}

/// A connection's place among those kept, given back when dropped.
pub(crate) struct Slot {
    connections: Arc<Connections>,
    id: u64,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let entry = lock(&self.connections.table).entries.remove(&self.id);
        let Some(entry) = entry else { return };
        self.connections.waits_no_more(&entry.gate);
        if let Some(successor) = entry.successor {
            // One that has given up is no longer there to be told.
            let _ = successor.send(());
        }
    }
}

/// The wait for the connection closed for a newcomer.
#[derive(Default)]
enum Wait {
    #[default]
    None,
    For {
        freed: oneshot::Receiver<()>,
        deadline: Instant,
        timer: Pin<Box<Sleep>>,
        connections: Arc<Connections>,
    },
    /// Its time passed.
    Over,
}

/// Whether a connection may be used: for what drives it to ask before it reads or writes.
#[derive(Default)]
pub(crate) struct Admitted {
    gate: Arc<Gate>,
    wait: Wait,
}

impl Admitted {
    /// Whether it has not been given its place.
    pub(crate) fn waits(&self) -> bool {
        !matches!(self.wait, Wait::None)
    }

    pub(crate) fn gate(&self) -> Arc<Gate> {
        Arc::clone(&self.gate)
    }

    /// Ready once the connection has its place; an error if it did not get one in time. Also notes
    /// the task to wake, before the caller reads whether the connection is closing.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.gate.watch(cx);
        let timed_out = || Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        let Wait::For {
            freed,
            deadline,
            timer,
            connections,
        } = &mut self.wait
        else {
            return match self.wait {
                Wait::Over => timed_out(),
                _ => Poll::Ready(Ok(())),
            };
        };
        // A sender that is gone says the same as one that sends.
        let released = Pin::new(freed).poll(cx).is_ready();
        // The clock is read after the release was seen: a place that comes free late is not taken.
        let late = Instant::now() >= *deadline;
        if released && !late {
            // The stamp first: once it waits no more it may be chosen, by the stamp.
            lock(&self.gate.times).idle_since = Some(Instant::now());
            connections.waits_no_more(&self.gate);
            self.wait = Wait::None;
            return Poll::Ready(Ok(()));
        }
        if late || timer.as_mut().poll(cx).is_ready() {
            self.wait = Wait::Over;
            return timed_out();
        }
        Poll::Pending
    }
}

/// How long after an accept error the next connection is asked for. An error of the one connection
/// needs no wait; others, such as no file left to open, would come again at once.
pub(crate) async fn pause_after(error: &io::Error) {
    use io::ErrorKind::{ConnectionAborted, ConnectionRefused, ConnectionReset};
    if matches!(
        error.kind(),
        ConnectionRefused | ConnectionAborted | ConnectionReset
    ) {
        return;
    }
    tracing::error!(%error, "a connection could not be accepted");
    tokio::time::sleep(Duration::from_secs(1)).await;
}

#[cfg(test)]
mod tests;
