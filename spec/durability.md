# Grax storage model, durability, ACID & lifecycle

The written statement of the storage engine's guarantees and operational contracts, with the concrete
(provisional) constants. Cross-refs ADR-002/018/052/055/058/063/065/087.

The storage engine is RocksDB. `main` is a pre-release line: Grax is not yet production-qualified.

Companion vectors: `../testkit/vectors/errors.json` (the named error surface for the caps below).

---

## 1. Storage engine

- **RocksDB**, through the `rocksdb` crate pinned to one exact version: a log-structured merge tree
  with a write-ahead log. Each record family has its own column family, and a database is a
  **directory**. Grax serves many snapshot readers and a single writer on top of it.
- The engine's on-disk format **upgrade policy** is a **distinct contract** from Grax's own
  schema/codec migration (§6).
- **Memory:** the configured store budget is reserved in the memory governor and applied to the
  engine at create and open: one shared block cache of that size, and one write-buffer manager whose
  limit is the configured share of it, charged to the same cache. The manager does not stall
  writers; flushed memtables kept for conflict checking stay charged, so write-buffer use can exceed
  its limit, and `Database::engine_memory` reports that overshoot. The governor does not yet account
  for the engine's own figures, so the memory ceiling in `perf-contract.md` is not established.
- **Larger-than-RAM:** data is on disk; performance depends on the hot set, which is to be measured,
  never assumed.
- **Table settings:** each column family's codecs, block size and filter apply to a table file when
  the file is written. A store made with other settings opens and reads as it is, and its files take
  the current settings only when the engine rewrites them. `maintain` does not force a rewrite of a
  file already at the bottom level that nothing overlaps, so such a file can keep its old settings
  indefinitely; the engine may still rewrite it on its own, for example after a snapshot is
  released.

## 2. Durability = synced commits (ADR-018)

- A successful return from `commit()` means **the write-ahead log has been synced** —
  persisted-when-it-returns.
  Grax calls this `Immediate` durability.
- **macOS drive cache** — on macOS the engine's sync is the system's `fsync`, which does not flush the
  drive's own cache. A commit that returned can therefore still be lost if power fails before the drive
  has written it out.
- **Failed commit** → a transaction is committed as one engine write batch. A failure ahead of the
  engine's commit leaves **no partial state**, the database stays consistent, and the failure is
  returned as it is: for instance the `StorageError::NoSpace` of the simulated case below. What is
  demonstrated is that case: a simulated no-space condition, injected after the commit's writes are
  pending and before the engine commit (test: `disk_full_mid_commit_leaves_consistent_db`). An error
  from the engine's commit itself does not prove that nothing was written, so it does not say whether
  the transaction is durable. `WriteTxn::commit` and its variants, and what commits through them,
  then return `StorageError::CommitUnknown`; its `cause` is the failure the commit reported, such as
  `Io`, `NoSpace`, `WriteStopped` or `Corrupt`, and its code is
  `OutcomeUnknown`. The exception is a conflict the engine reports from validating the commit, which
  writes nothing and is `StorageError::Busy`. The two public maintenance calls report an uncertain
  outcome in `StorageError::PartialCompletion` instead (§5). A real failure after the engine applied
  a commit, a partial sync, and how a handle behaves after a real device failure are **not
  qualified**; a caller should be prepared to close and reopen the database. A simulated failure,
  reported after a commit that did apply, is used only to test how such an error is reported.
- **Writes refused after a store-level failure.** An open store remembers a failure that says it can
  no longer write: engine-reported corruption, a full device, a flush or compaction that failed with
  an I/O error where a caller received it (`BackgroundFailure`), a commit refused because the engine
  had stopped writes for lack of space (`WriteStopped`), and an exhausted commit sequence. From then
  on every new write transaction is refused with `StorageError::WriteRefused`, which carries that
  failure, and only opening the database again clears it; one already open finishes or fails on its
  own. A plain I/O error, a commit conflict, a full device reported
  by the backup's checkpoint, and corruption found by Grax's own checks of stored rows do not latch.
  A failure of the engine's own background work that reaches no caller in one of these forms is not
  remembered, so a store can fail writes without refusing them. Reads, `maintain`, `backup` and
  `close` are not refused on this ground, though each can still fail for its own reason.
  `Database::write_refusal` returns the refusal a write would get, without calling the engine.
- **Crash model precision** — the process-abort and `SIGKILL` tests exercise **process crashes**
  only. They are not a crash qualification, and **power-loss / device** durability is not verified: it
  rests on the engine's synced write-ahead log and on the operating system and device below it.
- **Atomic flush and the log flush trigger.** Every create and open turns atomic flush on. The
  flushes the engine starts itself (a full write buffer, the log trigger) and the preliminary
  flush of a whole-range compaction then cover the families holding unflushed rows together; a flush
  requested for one family names only that family, so a maintenance flush step writes that family's
  table file, while a maintenance compaction step can also write the files of other dirty families.
  Every create and open also sets the engine's total log size trigger, 512 MiB by default and set
  through `RecoveryConfig` (accepted range 1 MiB to 1 TiB; zero is refused). It is a soft trigger:
  past it the engine flushes the families holding the oldest log and, under atomic flush, the other
  eligible dirty families with them, so old log files can be retired. It does not bound the replay at open, and one commit can
  exceed it. It is an open option and is not stored in the database.
- **Recovery of the write-ahead log is strict.** Every open that can replay the log requests the
  engine's absolute-consistency recovery mode. A clean close flushes what is held in memory to the
  table files, so it leaves no commit that an open must replay; a store whose process ended without
  a close, or whose handle was dropped, can require log replay. A truncated or malformed log
  record that the engine detects makes the open fail (as `StorageError::Corrupt`, without the
  engine's text) instead of being skipped. A process killed while a record was half-written can
  therefore leave a database that refuses to open. There is **no repair or lenient-open path** today:
  the refusal is the whole behaviour. Nothing is claimed about damage the engine cannot detect. What
  is detected of a damaged `MANIFEST`, and what is not, is in section 7.
  **Limit of the layout check:** when the engine reports corruption while the manifest is listed
  (a junk `CURRENT` file, or a damaged `CURRENT` or `MANIFEST` of an established store), the open is
  refused as `StorageError::Io` with fixed text, never `Corrupt`, because the engine returns the same
  corruption status for both and the two cannot be told apart. The one exception is a verified
  no-space status, which is still reported as `NoSpace`.
- **What the tests cover today.** Four kinds of change are covered: a graph write (nodes and an
  edge), the same write with an online property index, a schema registration (new names and an index
  registration), and a bulk delete of indexed nodes. For each, a whole-store comparison of every row of
  every family against an independently written expected change shows:
  - a successful commit is whole after the commit and after a reopen;
  - after an injected one-shot commit failure (and, for two of the kinds, an intermittent one), after a
    panic on the committing thread and after a panic at the durability step, no row changed and no
    effect, name or wake was published, the write lane is free, and a reopen shows the same rows;
  - a process aborted with the change staged in a live transaction, and a process killed with
    `SIGKILL` while its commit is held before the engine applies it, reopen to exactly the rows before
    the change;
  - a process aborted after a commit returned reopens with the whole change applied.

  Recovery after a damaged log is covered separately: a log truncated or byte-flipped so that
  recovery is required is refused on open, repeatedly, and the same store opens once the log is
  restored. Replay of unflushed committed data is also shown by two fixtures: a process aborted after
  its commits returned, and a handle dropped without a close (a drop flushes nothing), each reopening
  with every family's rows intact and the log bytes in front of the open reported. The other reopen
  checks hold whether or not replay was needed.

  **Not shown:** power loss, an operating-system crash, a partially synced log, or a crash at an
  arbitrary point in time (the kills are at fixed, deterministic points). The behaviour when the
  engine's own commit returns an I/O error is **not demonstrated**: no test here can produce one, and
  it is carried to a later file-system or device-level fault harness. A create that is ended at the fixed points
  tested leaves one of the states section 4 lists; a kill inside the engine's own create is not shown.

## 3. ACID for the declared model (ADR-018)

Not "ACID-ish": **Atomicity** (all-or-nothing txn), **Consistency** (preserves the invariants Grax
*declares* — structural integrity, no dangling edges, index/data agreement incl. the
indexed-property-mutation atomicity rule of `value-semantics.md` §4), **Isolation** (snapshot readers
+ single writer; read-your-own-writes within a `WriteTxn`, ADR-065), **Durability** (`Immediate`).
v1 declares **no general user constraints** — a *smaller declared model*, **not** weaker ACID.

## 4. Single-owner file ownership (ADR-063)

- A **process-local canonical-path registry** and the **engine's own lock file** in the database
  directory guard a database path. An independent same-process `open` or a second process gets
  **`DatabaseBusy`**; clones/sessions share the original outer handle.
- Both are **held for the database's whole lifetime**, exclusive maintenance included, which runs on
  the open store (§6). A crash releases the engine's lock via OS handle semantics (**no stale PID
  files**).
- **Explicit close.** `Database::close` consumes the last handle and releases the path for another
  open in this process. It is refused, returning the handle usable and changing nothing, while a
  clone, a snapshot or an unfinished cursor (a read pin retained by a lease or an unfinished
  cursor), an index scheduler or a registered write transaction (a leaked one stays registered)
  holds the database; nothing waits for a holder. The refusal names what it saw. `shared_core` is
  authoritative for exclusivity only: the registry and the scheduler are checked independently and
  each refuses on its own (a leaked write transaction refuses with `shared_core` false), and the
  other figures are observations that can disagree when holders come and go.
  A compaction or backup that was cancelled or refused holds nothing once its call has returned. A
  database sealed for shutdown (§6) closes, and flushes, as any other: new reads that a sealed run
  keeps refused are not a holder, but a read a caller still has open refuses the close until it
  ends, since the seal ends no read.
  A close is also refused when its time limit (`CloseLimits::time_limit`, thirty seconds by
  default, counted from the start of the call) has passed, which includes zero, and a limit too
  long to add to the clock, or above 2^62 microseconds (itself accepted), is an I/O error. That
  figure is the API's conservative safety ceiling, and acceptance below it also depends on the
  clock's representable range. When nothing holds the database the close goes on in steps that can
  still refuse and return the handle. A storage failure at a step can leave that handle refusing
  every write until the database is opened again (§2; `Database::write_refusal` says whether it
  does), and dropping the handle frees the path. The steps are: a sync of the write-ahead log, then the request
  for one atomic flush of everything held in memory to the table files, then a wait for the
  engine's outstanding flush and compaction jobs, that flush among them, that is given the time left of the limit (never
  open-ended; a wait that runs out of time is a spent limit, any other failure is the step's error),
  then a limit check and an informational reading of the disk's free bytes, whose failure or
  absence is a field of the report and never refuses the close, then a last limit check. The log is
  synced before the flush is asked for, so a flush that fails or does not finish in time loses no
  acknowledged commit: the close reports the step, and the next open replays the log. A close can
  therefore fail, on a full disk or a flush error, where the log alone would have been sound; after
  such an error the handle can refuse writes. The close returns at its limit while a flush is slow
  or stuck reading or writing a table file: another thread runs it and the close waits with a
  timeout. The waits also need the engine's internal lock, which has no timeout and which a job can
  hold while it lists the store directory (after a failed job, and periodically), so a listing that
  is stuck holds the close. In the storage close itself, four things run on the calling thread and
  are not interrupted: the log sync, the flush request (which starts
  a new log file), the reading of free space, and the destruction of the handle. **Destroying a
  handle waits for any flush or compaction job still running, with no bound.** So if a job is stuck
  in a file operation, the close returns at its limit, but dropping the handle it returned blocks
  until that operation ends. A normal process exit can wait in the same way, because the engine
  joins its worker threads then; `process::exit` does too. No acknowledged commit is at risk in
  either wait, since the log was synced first, and killing such a process loses no acknowledged commit; as with any kill, see §2. Destroying a
  handle never starts a flush, whether it
  follows a close, a failed close or no close: the engine is opened with
  `avoid_flush_during_shutdown`, and without it a write that skipped the log would make the
  destructor flush every family with no bound. The engine refuses a flush request, or holds it back
  with no bound, while writes are stalled, so the jobs already outstanding are first waited for
  within the limit, and with no writer left that is expected to end any stall. Before the storage
  close, a server or facade close (`grax::Database::close_with`) and the command-line shell stop and
  join the index scheduler with no limit, and a commit it has begun can be held by a write stall
  behind the same stuck flush. The longer
  shutdown grows with the data held in memory, which the write-buffer limit bounds only softly; the
  close limit (`storage.close_time_limit_ms` on the server) bounds the wait for it, and nothing
  here promises a figure. If the engine's flush and compaction work is paused, the wait fails,
  which is an error at that step with the handle returned. A step that has begun is not interrupted, so a close can overrun its limit by
  one step. The last step is the destruction of the handle: the engine closes, then the path lock is
  released. The report's elapsed time includes that destruction, which is not interrupted, and
  carries the limit and the disk reading. A failure carries the elapsed time and the limit. `Database::oldest_read_age` reports the age of
  the oldest retained read pin.
- **Canonical-path / symlink** aliases are resolved so they cannot bypass the lock.
- **Hard links are not refused:** a database is a directory, and nothing checks for hard links to the
  files inside it. Size figures count a shared file in each directory that holds it.
- **An interrupted create** leaves, at the points the tests end it, one of three things: no directory
  (ended before the directory was reserved); an empty directory, or one holding only engine files
  without the Grax initialization, which `open` rejects (as not a Grax store, or as lacking its
  schema); or a complete store (ended after the initialization commit was durable). `destroy` removes
  a directory only if the engine can read its family inventory and it is exactly the Grax families
  plus the engine's own `default` family (25 plus `default`); it refuses anything else, and `create`
  never adopts any of them. On Unix `destroy` also refuses, before removing anything, a store it
  cannot write to, a path ending in `.` or `..`, a store directory that is a mount point, and a store
  whose parent has the sticky bit when the process owns neither the store nor that parent and cannot
  override it. These are checks made before removal, not a guarantee: the filesystem can change
  afterwards. On Linux before 5.8 a bind mount from the same filesystem is not detected. Only a
  directory confirmed to be the leftover of an interrupted create (empty, or engine files without the
  Grax initialization, as described above) that `destroy` refuses is **deleted by hand**; Grax writes
  no marker file in it. A refusal because the store is held elsewhere (busy), because the directory
  is not removable (permission, mount point, sticky parent), or because an inventory could not be
  read for lack of permission does not show a leftover: those clear when the holder ends or the
  permission, mount or ownership is fixed, and nothing is deleted by hand on that evidence. A crash
  leaves no process-held state: the engine's lock goes with the process.

### Lifecycle summary

Each lifecycle operation, what it needs, and what it reports. Nothing here is a claim about power
loss or a crash at an arbitrary point.

| Operation | Needs | Bounded by | Reports |
|---|---|---|---|
| `create` | a path that does not exist | none | typed refusals; a failure after the engine exists can leave a directory (see above) |
| `open` | a complete store, held by no one else | none; replay cannot be stopped | `DatabaseBusy`, `MigrationRequired`, `Corrupt` for a strict-log failure, a configuration-validation failure |
| `open_reported` | as `open` | a stated budget, reported and never enforced | the native open attempt's time and the log bytes before it, each against the budget; the disk headroom after it; how far a failed open got |
| `close` | the last handle, no write transaction, no scheduler | `CloseLimits` (refusing, checked before each step, the wait for background work included) | a refusal that names what holds the database, a spent limit (at or before a named step) or a step's storage failure, each returning the handle; a panic inside the engine steps destroys the handle instead. On success, the elapsed time with the destruction in it, and the disk headroom |
| `copy`, `destroy` | a closed store | none | `copy`: typed refusals; after a failed cleanup or rollback, a retained staging or `.grax-destroy-<id>` directory that the error names. `destroy`: typed refusals; a file the engine does not own stays, with the directory, and the error says so |
| `measure` | a closed store, or an open one | the filesystem walks only: 256 levels, 1,000,000 entries. `Database::lifecycle_measurements` also reads the logical space with unbounded traversals | typed refusals |
| `backup`, `backup_with`, `backup_with_cancel` | an open store, no other backup of it running, a free read slot | `BackupLimits` and a space check; the index scheduler is paused while it runs; `Busy` otherwise, and `Cancelled` on a database sealed for shutdown. `backup_with_cancel` also takes a token, read until publication begins | `BackupReport`, or `Cancelled` from `backup_with_cancel`; a failed cleanup can keep the staging directory, named in the error |
| `maintain`, `maintain_with`, `maintain_with_cancel` | an open store; the call pauses the index scheduler, reads stay admitted while it waits for the write lane, then existing reads are drained against the same deadline and new reads are refused until the run ends | `MaintenanceLimits` (the defaults for `maintain`, caller-supplied otherwise), checked between steps, at most eight passes; the observations after a stop are unbounded. On a database sealed for shutdown the call returns `Cancelled`. `maintain_with_cancel` also takes a token, which ends the call before the run begins and stops the run between steps after | `maintain` returns `MaintenanceOutcome` (`WorkPerformed` or `AlreadyAtFixedPoint`) or a `StorageError`; `maintain_with` returns a `MaintenanceReport` (a stopped run names its pass, family and stage), or `MaintenanceError::Busy` or `Storage`; `maintain_with_cancel` returns the same, with `Storage(Cancelled)` for a cancelled call |

A close that goes ahead syncs the log, flushes what is held in memory, waits for that and other background work to finish, and destroys the handle, so the first
open after it has no commit to replay. After a drop or a process that ended, `open_reported` shows the replay: its `log_bytes_before_open` is the
log in front of the native open, and its `elapsed` is the time of the native open attempt alone, its directory recheck and option construction included. Both are
observations and the budget is a comparison: `log_bytes_before_open` is a proxy for what replay may
have to read and not a measure of it, replay's own volume is not reported by the engine, and an open
that is over budget has still succeeded. A disk-headroom reading is informational for maintenance, close and
reported open and refuses nothing; only backup's space preflight enforces.

## 5. Transaction admission & bounded writes

### Open-snapshot admission
- **`max_open_read_txns`** bounds concurrent storage read snapshots across **in-process and server**
  callers; each open reserves a measured per-handle governor reservation. Exceeding it returns
  **`Busy`** *before* opening another snapshot. (The server's `max_read_concurrency` cannot exceed it.)

### Writer admission
- **`max_write_waiters`**, **FIFO / no-barging**, deadline/cancellation, **one reserved internal
  maintenance retry slot**. Releasing a bounded maintenance batch and reacquiring puts its
  continuation **behind** already-waiting foreground writers. Waiter state is governor-charged.

### Server auto-commit coalescing (ADR-087)
- The dedicated server writer may opportunistically drain up to `max_write_batch_size` already-
  queued plain writes into one physical `WriteTxn` and one `Immediate` commit. Default `32`; `1`
  disables coalescing. The drain never waits for a timer and never includes dispatch/DDL jobs.
- A group takes no further member once it has run for 50 ms, has used a quarter of
  `max_write_mutations` or `max_write_bytes`, or a member that has run, or the next one while it
  is still live, has less left before its deadline than twice the time the group has taken (50 ms
  at most). A member that has run and was cancelled ends it too. It commits, and the drained members it did not run go first in the next one, in the
  order they arrived.
- A queued write's parameters are charged to the memory ceiling before it is queued, and the charge
  is held until the job is dropped. A request whose parameters do not fit is refused with
  `ResourceLimit`.
- Each request keeps its own terminal result, cancellation/deadline token, registration, and
  bounded response. No success is published before the shared physical commit returns.
- A write never fails because of a neighbour's limits or errors (queued parameters count against
  the shared memory ceiling, as other requests' memory does). A poisoning or mutation-bearing
  statement failure (a crossed write limit or a memory refusal included), a panic, or a late
  cancellation, deadline or control failure rolls back the shared transaction. Since nothing was
  committed, the unanswered members then run again one at a time, in order, each with its own
  transaction and limits, and are answered with their own result. A panicking member is answered
  and not run again; a cancelled or expired member is not run again. A commit that failed or may
  have happened is never repeated. A panic caught between the statements and commit entry answers
  the members `BatchAborted`. A pre-execution cancellation/deadline or an ordinary zero-mutation,
  non-poisoning error does not end the group; the latter is answered once the group commits. A
  statement that ran twice appears twice in the query log.
- A shared commit advances the physical `commit_seq` once and emits one combined effects record.
  The exact throughput, p99, fairness, recovery, shutdown, and observability gates remain open;
  grouped throughput is not evidence that HF-4's one-small-commit floor passed.

### Bounded atomic writes (ADR-052/065)
- **`max_write_mutations`**, **`max_write_bytes`** (deterministic *logical* encoded key/value bytes —
  **not** a promise about the engine's physical write amplification), and **`max_detach_relationships`**
  accumulate across an explicit multi-statement `WriteTxn`. An index maintenance segment, a chunk of
  job-history pruning and a chunk of failed-generation reclaim are held to `max_write_mutations` and
  `max_write_bytes` too, and are sized to stay within them; a pruned job record costs one mutation
  and four bytes, and a reclaimed generation the writes that retire it (three, or four where its
  definition is withdrawn, with the error text its catalog row keeps among the bytes). A generation
  that exceeds a limit by itself is left `Failed`, with nothing written and no job id taken, and the
  others are still retired. Once the whole list has been gone through, the call returns
  `WriteTooLarge`, as it is if nothing committed and otherwise as the cause of a partial completion
  that lists every cleanup job the call created, for generations before and after that one; a
  failure that stops the call earlier (a refused or cancelled wait, a read or commit error) is
  returned instead. The generation is retired by a call made after the store is reopened with limits
  that admit it. While it can still be listed (`Failed`, its job record present), every scheduler
  tick whose reclamation gets as far as it, and that no other failure, pause or shutdown ends, is a
  refused tick: the failure count grows, the base wait doubles up to its ceiling (the jitter added
  to each wait can make it a quarter longer), and neither the idle count nor the completed wake is
  published. The rest of the tick's work still runs unless a failure that ends the tick, a pause or
  a shutdown stops it, and a new wake cuts the wait short.
  In an explicit `WriteTxn`, crossing a cap makes the txn **rollback-only** (commit cannot preserve
  an earlier prefix).
- **One job's own failure.** A segment of an index job that fails on that job's data (a row that
  cannot be decoded, a missing row, node or job record, a damaged key, a damaged count of an indexed
  value, an entry count at its maximum) commits nothing, and the scheduler goes on with the other jobs and with history pruning.
  The tick counts and backs off like a refused one. A resource refusal is noted and the rest of the
  work goes on; any other failure ends the tick, a corruption reported by the engine included.
  `IndexScheduler::failures` lists at most sixteen failing or
  refused subjects, with their error codes and counts, and says when the list left one out.
- **A store error while failed builds are retired.** Each scheduler tick retires failed index builds,
  whose data is cleaned later, before it runs any job. An engine error there that is not a resource
  refusal ends the tick. While the error stays (for example, because the store's own files are
  damaged), no further index is built or removed; the store has to be restored from a backup. After
  repeated failures `/health` lists `scheduler_failing`. The scheduler's failure does not by itself
  stop reads or writes.
- **Unreadable catalog rows.** A catalog row whose value cannot be decoded, or whose key is not
  eight bytes, is left as it is. The scheduler reports it, passes over it when it looks for due jobs
  and lists failed generations, and counts the tick like a refused one. The other readers treat the
  two cases differently. With an undecodable value, the public due-job and reclamation calls fail.
  History pruning checks every row for the records to keep once it has more finished job records
  than its bound, and deletes nothing while it cannot read one, since that row may name any record:
  the public call fails, and the scheduler holds its pruning without ending the tick, checking again
  in each chunk. With a key of the wrong width and a readable value, the public due-job listing ignores the width, public reclamation fails only if the
  row is `Failed`, and pruning runs as usual and keeps the record a `Failed` row names.
- **A failed generation whose records cannot be read.** When the job record a `Failed` row names, the
  row itself or the definition of its target cannot be decoded, the scheduler leaves that generation
  as it is, reports it and retires the others. The public reclamation call fails instead. A damaged
  job-id counter is shared by every generation and still ends the call and the tick.
- **Unreadable job records.** The scheduler's pruning leaves a job record that cannot be decoded, or
  a finished one whose key is not four bytes, as it is: it reports it, does not count it toward the
  history bound and prunes the rest. The public pruning call fails on an undecodable record, and on a
  damaged key once it has to list what to delete.
- **User statements stay atomic.** An oversized supernode `DETACH DELETE` is **preflighted** and
  returns **`WriteTooLarge`** *before* it mutates the transaction (its self-loop counts once,
  ADR-052); atomic segmentation of one statement is intentionally **not** implied.
- **Eager-write buffer (ADR-065):** a single write statement buffers its entire matched read frontier
  before mutating. That buffer is charged to the **governor query reservation** (like `Distinct`/sort
  breakers, ADR-014/027) — **not** to `max_write_mutations`/`max_write_bytes`, which bound only the
  *produced* mutations. A statement is therefore bounded by the eager buffer's reservation **and** the
  mutation caps; an unbounded single-statement bulk update (`MATCH (n) SET …` over a whole large
  graph) exceeds those bounds, so callers use batches. This is a documented v1 user-facing limit.
  Each batch is its own statement and nothing keeps a position between them, so do **not** move a
  `SKIP` window: when the statement changes what its `MATCH` finds (a delete, a removed label, a
  filter on the property being set), later windows pass over rows that were never processed, with no
  error. If the change removes a row from the match, repeat the same statement with `LIMIT` alone
  until it returns 0:
  `MATCH (n:P) WHERE n.done IS NULL WITH n LIMIT 1000 SET n.done = true RETURN count(n)`.
  Otherwise page by a key. Every row must have it, all values of one type and each one different, and
  the statement must not change it. Nothing enforces this: a row without the key, or one that ties
  with the last row of a batch, is skipped. The first batch is
  `MATCH (n:P) WITH n ORDER BY n.k LIMIT 1000 SET n.done = true RETURN n.k`, and each later one is
  `MATCH (n:P) WHERE n.k > $last WITH n ORDER BY n.k LIMIT 1000 SET n.done = true RETURN n.k`,
  with `$last` the largest key the batch before returned, until no row comes back.
- **Governed memory for the pending write.** A foreground `WriteTxn` reserves its logical byte
  charge on the per-`Database` governor (the write-overlay class) as the charge grows, and releases
  the reservation when the transaction ends (commit, rollback, drop, failure, panic or unwind),
  before the write lane is handed to the next writer, so a queued writer never observes a previous
  transaction's reservation. A growth the governor refuses poisons the transaction exactly like a
  crossed cap (rollback-only, typed resource error, counters unchanged); the caps are checked
  first, so at the pending-charge boundary `WriteTooLarge` wins over a governor refusal (reservations taken earlier, such as an accumulator's or a detach's staging, can refuse before a cap is reached). A refusal of this pending charge leaves
  reads on the transaction available, as a crossed cap does. That guarantee is limited to the
  pending charge: reads during an active bulk `ingest` remain refused, and a counter-related
  poison (a failed counter flush, or a refused counter reservation, even when the flush succeeds)
  keeps blocking reads and keeps its own error. Inside a bulk `ingest` a counter flush that fails
  after a refused pending charge keeps that error and blocks reads. A refused write changes no committed row or counter:
  the poisoned transaction's reservation is released when it ends, and a later write that is
  funded and admitted can commit normally (a governor that is still full continues to refuse it).
  Maintenance transactions (index backfill and cleanup segments, failed-generation reclaim and
  job-history pruning) are not charged for a pending batch. Each needs free governor bytes for the
  lists it stages, reserved before they are allocated. An index segment stages the cleanup keys or
  backfill node ids until it ends, and a scheduler-sized segment takes only what those bytes can
  hold. Reclaim and pruning reserve theirs before they ask for the write lane, and a list that does
  not fit is refused whole with the typed memory-limit error, changing nothing. A refusal may be
  temporary: where other work holds the memory, a later call can succeed at the same ceiling.
  Reclaim needs eight bytes for each failed generation it lists and four for that one's new job id;
  where that does not fit even with the store otherwise idle, only a larger memory ceiling helps,
  since no setting bounds how many failed generations there are, the history cap included. Reclaim
  keeps both lists whole until its last chunk, between chunks too, and releases the write lane
  between chunks; each chunk reads each of its generations again. Pruning
  needs four bytes for each candidate for deletion it lists, a reservation it keeps whole until its
  last chunk, between chunks too, plus, only while the list is built, four for every `Failed`
  catalog row with a job id, rows naming the same or a missing job included. To get past a pruning
  refused even with the store otherwise idle, raise the memory ceiling, or reopen with a history cap
  high enough that only part of the backlog is above it and lower the cap in steps across reopens. A
  step works only if both of its moments fit: first the references plus one id, four bytes each,
  while the list is built; then, with the references freed, the four bytes of one id plus the report
  of a public call (see partial completion below: the size of one `StorageError`, 48 bytes on a
  64-bit build today). Pruning deletes in chunks, each its own transaction under the write limits,
  with the write lane released between them; each chunk counts the history again and reads the
  catalog again, so it never goes below the cap. A refusal of the list, before the first chunk,
  deletes nothing; a refusal or failure after a chunk has committed leaves what the committed chunks
  deleted. Under limits that admit not even one deletion (`max_write_mutations = 0`, or
  `max_write_bytes` below 4), the first deletion a pruning attempts refuses it with `WriteTooLarge`;
  a pruning that finds nothing to delete still returns zero. A maintenance writer that must queue
  reserves its waiter charge, as before, and can still be refused. The exemption is not a bound on
  the memory those writes use: an index segment's pending bytes are bounded by the write limits and
  the scheduler batch size, and a pruning or reclaim chunk's by the write limits.
- **A half-done write.** A write to a `WriteTxn` or a bulk `ingest` batch (interning a name,
  creating or deleting a node or relationship, detach-delete, changing a label or a property) that
  fails or panics after it has staged its first row makes the transaction rollback-only: `commit`
  and reads on the transaction refuse, so no row of that write is stored. They give the original
  error; a panic is reported as `CounterOverflow`. A refused pending charge keeps its own
  behaviour above, reads included. A write refused before it stages anything can be retried: a
  missing node, relationship or endpoint, a value an `ONLINE` index cannot encode, a plain delete
  of a node that has relationships, a detach-delete over its limit, and edge-id overflow in an explicit `WriteTxn`
  (in a bulk `ingest` the overflow is rollback-only). The rule covers one write, not a series: a
  caller that commits after a later write was refused keeps the earlier ones. The error that first
  makes a transaction rollback-only is the one kept: a bulk `ingest` whose counter flush then
  fails returns it, not the flush error.
- **Partial completion of maintenance.** `reclaim_failed_generations` and `prune_index_job_history`
  return a failure that comes before anything of theirs committed as it is, with nothing changed,
  as any transaction does, unless the engine's commit failed without proving that nothing was
  written. A conflict proves it: the engine turns the commit away while validating it, so it counts
  as a failure before that commit. Either may have
  committed earlier chunks: then a failure before a later chunk's engine commit, a refused or
  cancelled wait for the lane included, is `StorageError::PartialCompletion` with the cleanup jobs
  those chunks created, or the number of records they deleted, and the outcome `Definite`. So is a
  reclaim that went through its whole list, committed something and left a generation too large for
  a limit. Any other failure of the engine's commit (I/O, a full device, stopped writes,
  corruption), on any chunk, is returned as `StorageError::PartialCompletion`, with the work
  confirmed durable, the outcome `Unknown` and the failure as its cause. Either way the error code
  is the cause's, but `Io`, `NoSpace`, `BackgroundFailure` and `WriteStopped` share one code, so a
  caller that needs the exact failure or the store's health must look at the typed cause inside
  `PartialCompletion`. The work confirmed is that of earlier commits only: the `Reclaimed` list and
  the `Pruned` count leave out the chunk that failed. On a store that is still usable, calling again
  is safe whether or not the writes landed. A `Corrupt` cause that the engine reported means the
  store cannot be relied on; one from a check Grax makes on its own rows may concern one record.
  So that the report itself needs no further allocation or reservation after the commit, a public
  call that has something to do also reserves the size of one `StorageError` before it asks for the
  write lane, beside its lists (for pruning, after the references are freed), and is refused like
  them if it does not fit. The text of the cause may still be allocated after the commit. The
  scheduler reserves no such bytes and classifies the failure by its cause.
- **Maintenance jobs** (index build/drop) have a **separate bounded-batch contract** (ADR-060), one
  bounded transaction per `WriteGate` acquisition.

### In-process write-handle liveness
- An explicit in-process `WriteTxn` holds the **sole writer** until commit/rollback/drop. Rust cannot
  safely revoke an abandoned caller-owned handle. Grax does not warn about a write transaction that is
  held for long. The program that holds it must end it. Network users never receive such a handle (per-request
  auto-commit).

## 6. Storage lifecycle — exclusive maintenance (ADR-063)

A **common exclusive-maintenance protocol** underlies backup/compaction/migration: reject new
user txns/DDL, pause the index scheduler + cache builds, cancel queued scheduler gate waits, acquire
the `WriteGate`, quiesce the scheduler/effect consumer, and **drain the transaction registry within
`maintenance_drain_timeout`**. On timeout, reverse the steps (incl. the gate-held cache reset),
restore admission, and return **`Busy { reason }`** (a refused compaction reports `MaintenanceBusy`, with `writer_age` and
`oldest_read_age`) — never
hang, never forcibly invalidate a retained Rust handle. This protocol is the design; it is only partly
implemented. **Manual compaction implements this much today.** `Database::maintain_with` claims the single
maintenance slot, waits in the gate's FIFO for the write lane until a bound counted from its entry
(default 30 s; a zero bound takes only a free lane with nobody queued), then refuses new reads,
waits against the same deadline, never a fresh one, for the reads already open to end, and runs
while the lane is held. Reads stay admitted during the lane wait, and one admitted then is drained
like any other. It is refused with `MaintenanceError::Busy` (`StorageError::Busy` through
`maintain`), naming the ages it saw, when another run holds the slot, the lane is not acquired
within the bound, the queue is full, or a read is still open when the bound ends (a zero bound
refuses an open read at once; a read that ended only after the bound counts as still open, and the
refusal then names no read age). A run is refused with a typed resource error instead, not `Busy`,
when the governor cannot take the waiter charge that a `Foreground` waiter carries. On every route out,
including a panic, reads are admitted again first (unless the database is sealed), then the lane is
released, and the maintenance claim ends last, so a writer woken by the release never meets a lingering
read refusal and a second run cannot claim before the lane is free. Writers that arrive meanwhile queue
in the same FIFO with their own deadlines (`DeadlineExceeded` or `Cancelled` when controlled;
uncontrolled writers wait; a full `Foreground` queue is still `Busy`, and a run that would queue behind
a full queue is refused rather than waiting). A run that ends returns a report: how it ended, how long it
waited before it began and its whole duration, an estimate of the bytes a compaction could still
reclaim (the table-file bytes of every family summed, minus the engine's estimate of live data
summed the same way, clamped at zero once at the end), the engine's estimate of bytes awaiting
compaction (the run does not wait for them) and the bytes free to an unprivileged writer on the
store's file system. Both times are counted from the instant the call began, which is also where the
deadline starts: `waited` ends when the run begins, `duration` when the figures are read, before the
lane is handed back. A run can be given a run limit (`MaintenanceLimits::run_limit`, counted from
the end of admission, none by default). The limit is checked before the first step, before every
later step and so before every further pass, never inside a step: a step that has begun finishes, so
a run can overrun by one family's flush or one family's compaction and its wait (a compaction
step first flushes atomically across every family holding unflushed rows, so it can write table
files for families whose own steps come later), and the table-file
comparison and the figures after a stop are not bounded by it (the report says `BeforeEachStep`). A
run that stops reports `Stopped` with the pass (numbered from 1; a stop between passes names the
next pass, with the first family and `Flush`), the family and the kind of step it did not start, and
whether the table files changed since it began (`FilesChangedUnknown` when the engine's file list
could not be read, either before the run's first step or after the stop, in which case the stop is still reported; the comparison and the
figures after a stop run to the end, so `duration` can pass the limit by more than one step); it
never claims a fixed point. The fixed point is a statement about the table-file list: a run reports
`AlreadyAtFixedPoint` when its first pass, over every family, left that list as it found it; a run
whose first pass changed the list reports `WorkPerformed` even if a later pass of the same run found
nothing more (at most eight passes); it is not a proof that nothing was left to compact. Reading a
measurement, reading the commit sequence, or opening and dropping a read can each leave one more
round of work, so after a run that did work at most one further run does, a fixed point is reported
within three runs of the first, and then on every run until the store changes. A figure the engine
or platform has no value for is `Unavailable` as a whole; one whose reading failed is an error
inside the report, which still carries the rest. A failed flush or compaction returns an error and
no report. Each figure is read before the lane is handed back. `maintain` returns the outcome alone.
A compaction first pauses the index scheduler: no tick starts, the running tick's waits for the write
lane are cancelled, and a segment or chunk already admitted finishes. The wait for it shares the drain
deadline; when it runs out the run is refused (`SchedulerOutlivedBound`), at once for a tick in progress
under a zero timeout. This call's pause ends on every route out; the scheduler resumes when no other
pause is held, unless the database is sealed, though after a step failure that makes the store refuse writes its ticks are refused theirs until reopen.
Resuming wakes it only if the pause cancelled a tick or turned the worker away: an idle scheduler is not
set running, and a back-off the pause did not touch runs on. The pause belongs to the database, so a
scheduler started meanwhile waits too.
A backup pauses it the same way, from its admission until it returns, after publication or cleanup, so
index builds and cleanup wait out the whole call, a copy included. It waits for the running tick within
its lane bound and is refused with `DeadlineExceeded` when that runs out, before the destination is
looked at; its token ends the wait. Pauses are counted: overlapping calls resume the scheduler when the
last one ends.
`Database::maintain_with_cancel` takes a `CancellationToken` that can end the call before the run
begins: it is read at entry, in the wait for the scheduler, in the lane wait, once the lane is held, in
the drain and after it, and each wait ends at once, whatever its bound. A cancelled call returns
`StorageError::Cancelled` and releases everything as a refusal does. Once the run has begun the token is
read before each step and before each further pass, never inside a step: the step in hand finishes, no
later one starts, and the run reports `Stopped` as it does for its run limit and releases as any run
does. A step that fails is an error whether or not the token is cancelled by then. A cancellation that
comes when no further step or pass would start changes nothing.
`Database::seal_for_shutdown` marks an open database as shutting down; there is no way back before a new
open. No scheduler tick starts after it, and a new compaction or backup returns
`StorageError::Cancelled`, also when one is already running. A compaction already past its claim ends
with `Cancelled` when it reaches the point of refusing reads, unless its own bound, a full queue or a
resource refusal ends it first with that error. The seal ends no wait; the caller's token does. A
compaction that has already refused reads keeps them closed after it ends, however it ends: they are
refused with `Busy` until a new open. It releases the write lane, so queued writers proceed. A backup
admitted before the seal that waits for the lane behind it then fails with `Busy` and leaves nothing,
unless its own limit or token ends it first. The seal stops no other operation in progress,
and changes nothing about `close` (§4).
Once a compaction holds the write lane it calls the effects sink's `quiesce`, before it closes reads,
and calls `resume` after reads are admitted again and before it releases the lane, on every way out, a
panic included, so no commit's effects are delivered in between; a run refused before it holds the lane
calls neither, and a backup calls neither. The sink must not call into the database from `consume`, `quiesce`
or `resume`, each of which runs with the write lane held: a write, a compaction or a backup it begins on the
calling thread is refused without waiting, and a refusal inside `consume` changes nothing about the commit
that called it; a compaction begun while a compaction runs is refused as already running, and a sealed
database answers a compaction or a backup as cancelled. What it hands to another thread is not detected and
waits for the lane, so the sink must not wait for it, and it must not join or drop an index scheduler, whose
worker may be the calling thread or waiting for the call to return. After a failed step the sink is resumed
too; if that failure makes the store refuse writes, no later commit reaches it.
`Database::reads_held_by_maintenance` is true exactly while new reads are refused for maintenance, a
sealed run's included, and never calls the engine.
Cache builds and reset remain the design; nothing can publish to the dictionary cache while a run holds
the write lane.

- **Copy — supported for a closed database.** `copy_database` takes the source's engine lock for the
  whole call (another process holding it is `DatabaseBusy`), copies only the engine's own files into a
  private staging directory beside the destination, flushes each file and the directory, publishes by
  a no-replace rename and flushes the parent. The copy of a complete Grax store opens with the source's
  identity; a copy shares no file with its source. Copying files by hand is not supported, with one
  exception: a finished backup that has not been opened since it was made may be copied as a whole
  directory with ordinary file tools, while nothing has it or the copy open.
  - *What is copied.* A directory that holds a complete set of column families is copied as it is,
    and Grax does not check its initialization metadata: a complete Grax store copies, opens and
    reports the same identity, while a directory left by an interrupted create copies as one and
    need not open. A source or destination in use, a symlinked spelling, a destination inside the source, an
    entry the engine does not own, or a platform that cannot anchor the copy (only Apple, Linux and
    Android can) is refused before anything is created.
  - *The lock guarantee.* It holds for a `LOCK` that is a single-link, empty, regular file, found by
    name without following links; anything else is refused as not a closed store. After the lock is
    taken, before publication and after the final flush, the call checks that the source path still
    names the directory it pinned and that the name `LOCK` still reaches the locked file as its only
    link. A replacement it detects keeps the copy from completing, but a process that opens a
    replacement lock file may be admitted before the check detects it. All of this assumes that the
    source and destination parents name the same directories for the whole call. Accepted
    residue: two stores in one process whose lock files reach one inode by symlink or hard link
    (including a nonempty file serving as the lock inode); bind-mount and other aliases that give one
    directory two paths; engine behaviour that sets no emptiness requirement on a lock inode;
    non-Grax code in the process that opens and closes lock inodes; an external `ln` to the source
    `LOCK` during the copy; and another process's failed open, which can rotate `LOG`, so a changed
    `LOG` is not evidence of a copy fault.
  - *Hard links.* Source files other than `LOCK` that are hard-linked elsewhere are copied by content
    and do not stop the copy.
    The copy shares nothing with them, but another clone that still writes a shared file is not
    detected.
  - *Failure.* A failure before publication removes only the attempt's own staging directory. After
    publication the destination is rolled back and ends absent and durable; absent with durability
    unproven (the parent flush failed); partly removed, with the rest left in a `.grax-destroy-<id>`
    directory and never put back; retained as the filled attempt directory, whose contents and
    durability are not asserted (the rollback rename failed); or in a state the error calls unknown.
    A cleanup failure is reported with the failure that caused it and names what is kept (`retained
    at`). A destination another actor created independently is not removed: an object found not to be
    the attempt's directory before it is moved aside stays in place and the error says it was
    replaced; one found after it was moved aside is put back by a no-replace rename, and when that
    fails it stays at the `.grax-destroy-<id>` location the error names. When the content is removed
    but its `.grax-destroy-<id>` directory cannot be, that directory remains, empty. A full device is
    `NoSpace` when cleanup succeeded and an I/O error naming both failures when it did not.
  - *Leftovers.* Delete a `.grax-copy-dir-*` or `.grax-destroy-*` directory beside the destination
    only after confirming that its attempt is abandoned. An unlocked or absent `LOCK` alone is not
    enough.
- **Backup — online, by checkpoint.** `Database::backup` writes a complete, independently
  openable store into a new directory while the database stays open. It holds exactly the commits
  up to the reported cut (`commit_seq`) and none after, keeps the database UUID, and carries a
  report: the cut, schema, engine, size, and a cost (files linked and copied, whether a new
  level-0 table appeared, elapsed time, and how long the write lane was held).
  - *How.* Under the write lane the engine's checkpoint is made into a private staging directory
    beside the destination. After the lane is released its files are moved up, and the directory
    is published by a no-replace rename followed by a parent flush. Table files are hard-linked when the destination is on the
    source's device; otherwise, or when the filesystem cannot link, every file is copied.
  - *Writers wait.* The lane is held from the cut through the checkpoint and the check of what it
    left, so writers wait for the whole of it, including a full copy. Readers, snapshots and
    cursors are not disturbed. The engine's checkpoint call cannot be interrupted; the time limit
    is checked between steps.
  - *Bounds.* The waits for the index scheduler's tick and then for the lane end together, at most
    30 s after the call began, and the whole call takes at most 1 h by default (`BackupLimits`). A
    bound that has already passed refuses the call with `DeadlineExceeded` even when the lane is
    free, so a zero `lane_wait` always refuses. One backup of a database runs at a time; a second is
    refused as `Busy`. The total limit is checked between steps, so the call can run past it: the
    engine's checkpoint cannot be interrupted, and publication and cleanup, once begun, are
    completed or rolled back and not abandoned. A limit that runs out after publication does not
    undo it. `Database::backup_with_cancel` takes a `CancellationToken` that ends both waits and is
    read wherever the total limit is checked, returning `Cancelled` with the same cleanup. It does
    not interrupt the checkpoint. The token is last read just before publication begins (validation
    of the staging directory and the rename); cancelling after that has no effect, and the published
    backup stays.
  - *Space.* Before anything is created the free space is compared with an estimate, plus a
    margin of the larger of 1/32 of that estimate and 1 MiB, applied to each comparison
    independently. On either device the estimate is the engine's memtable bytes summed over every
    column family, plus the write-ahead-log, manifest, options and `CURRENT` files. When the source
    and the destination's parent are on different devices, the source's physical size is added to
    the destination's estimate only, and the source's device is compared on the base estimate. A
    shortage found there is an `Io` error before anything is created. A native full device met
    during the checkpoint is `NoSpace`; it identifies neither the failing device nor anything about
    the source's health. The estimate is not a bound: a filesystem that cannot link copies every
    file without that being seen beforehand, and the engine's full-device error is then the
    backstop. A passing check says nothing about the health of the source.
  - *Deletion.* The engine's own checkpoint keeps table files from being deleted while it
    collects and transfers them. Grax adds no protection of its own through the check of what the
    checkpoint left, so background compaction can remove the source's copy of a linked file before
    that check; the file is then counted as copied, and the link and copy counts can differ from
    the state at the cut. Their sum and the size stay exact.
  - *Publication.* The lane is released before publication: the staging directory is moved up,
    flushed and renamed to the destination after writers have resumed.
  - *Failure.* A failure before publication leaves no destination, and an existing one is
    untouched. The copy operation's rollback exceptions carry over: a destination created by
    someone else is preserved, and when rolling back a published destination fails, the
    destination, or the quarantine directory the error names, is retained, or the destination is
    absent with its removal's durability unproven, as the copy contract specifies. The staging directory
    is removed unless something the call did not establish as its own was found in it, or it could
    not be removed; it is then kept and the error names it (`retained at <path>`) or says its
    state is unknown. A kept directory may hold a store that opens. Delete a `.grax-copy-dir-*` or
    `.grax-destroy-*` directory only after confirming its attempt is abandoned; an unlocked or
    absent `LOCK` alone is not enough. A full device is `NoSpace` when cleanup succeeded.
  - *Same-account exposure.* Directory operations act on paths by name between checks. A process
    running as the same account that replaces or alters the staging directory, its checkpoint, the
    destination's parent or the destination between a check and its use can defeat the checks;
    the call narrows these windows and does not close them. Between the engine's checkpoint and
    this call's lock on it, another process can open or lock that directory. Observed for a
    process killed at one of four points after the staging directory exists: with the checkpoint
    locked and still holding `CURRENT`, after `CURRENT` is set aside, once the payload is moved
    up, and after the rename but before the parent flush. The first three leave staging with its
    lock released, for the same hand deletion; the last leaves the destination as a complete
    store. Nothing is claimed for a kill at any other point.
  - *Platforms.* Backup is supported on Apple, Linux and Android platforms. Elsewhere the call is
    refused before anything is created. PITR and power-loss claims are not made.
- **Compaction** — RocksDB compacts in the background. Maintenance additionally flushes and compacts
  every column family on a live database (clones allowed); a read still open when its bound ends
  refuses it (`Busy`, `ReadsOpen`), and so does one that ended only after the bound, which leaves
  the refusal with no read age.
  - **Steps:** a pass is, for each family in order, one flush step and then one compaction step. The
    compaction step is the whole-range compaction together with the wait that reports it, because the
    engine's compaction call returns no status and a failure shows only at the wait. A step that fails
    ends the pass with its error. At either step a corruption status becomes `Corrupt`, an I/O status
    with the no-space text becomes `NoSpace` and any other I/O status becomes
    `BackgroundFailure("flush")` or `BackgroundFailure("compaction")` by step; every other status
    (`Busy`, `TryAgain`, `Incomplete` and the rest) is a generic I/O error. A failed step, injected or
    real, leaves the store consistent and reopenable, releases the lane and the maintenance claim, and
    returns no report. A `Corrupt`, `NoSpace` or `BackgroundFailure` from a step also makes the open
    store refuse later writes (§2).
  - **History:** a measurement on redb, which RocksDB replaced, found the file at ~4× logical after
    in-place compaction, against ~1.06× layout framing. It does not describe the current engine, whose
    on-disk footprint is still to be measured.
- **Reads after many deletes** — after many deletes, a read can be slower until the engine has
  rewritten its files in the background, because it steps over the removed entries. Results stay
  correct. A maintenance compaction (`Database::maintain` in the storage library,
  `POST /admin/compaction` on the server; the REPL has no command for it) clears them, once no older
  read still needs them. Where it only moves a table file to the bottom level, the removed entries in
  it are cleared in the background after a later read has finished. Deletes not yet committed in your own transaction are stepped over too, so a
  very large job is faster split into several transactions.
- **Migration** — ordinary `open` returns **`MigrationRequired`** for an old supported Grax schema
  (never an automatic surprise). A migration command is planned and does not exist.
  - **Current boundary:** schema version **5** adds the `stat_index_value_count` family, which holds
    one entry count for each indexed value of a generation; an index write reads that count and
    searches no range. A count that is lost leaves the index's total of different values wrong once
    another entry of its value is added, and a later ordinary removal of that value is refused as
    `Corrupt`; dropping and creating the index again rebuilds the counts. Until then the total of
    different values can also equal the number of entries by mistake, and a statement that groups
    by that property can show one value in several groups. Version 5 otherwise keeps what version 4
    holds.
    **A store created before schema version 5 cannot be opened and no migration exists: create a new
    store and load the data again.** Version 4 keeps the version 2 layout (no `in_pair` or
    `node_total_degree` table) and, as version 3 introduced, records which storage engine created
    the database in the `storage_engine` metadata key (`rocksdb`, as plain UTF-8 text, written in
    the same commit that initialises the database). Version 4 counts the edges ever created in the
    `stat_edges_created` metadata key, which the degree bound reads in place of the edge-id
    allocator, and drops the unused `stat_max_degree_upper_bound` key. A database of an older schema
    is never opened interchangeably: `open`
    returns **`MigrationRequired`**, whose diagnostic names the engine and schema this build expects
    and the target kind, schema and recorded engine it found. A build that expects an older schema
    likewise rejects a newer database. `open` also rejects, with the same diagnostic, a database whose
    recorded engine is absent, is another engine's, or is not recognised, even when its schema is the
    current one. Before it opens a target at all, `open` refuses a file with the redb header (a
    database from an earlier redb-based build) with `MigrationRequired` naming redb, which carries no
    schema in that case; a target it does not recognise keeps its existing refusal. `open` also
    rejects, with the same diagnostic, a store whose column families are not exactly the ones Grax
    defines (a missing or an extra one, or a family listing that cannot be read, for a directory
    holding `CURRENT`) and a store whose reserved `default` column family holds data. `create` never
    replaces, truncates, re-keys or adopts an existing target. A redb file is refused with the same
    migration-required diagnostic (no schema); any other existing target (complete, incomplete, empty
    or unrecognised) is refused with an invalid-argument refusal carrying the intended identity and
    the target's kind. Path admission comes after the target is resolved and before the existing target
    is examined, and its registry is process-local: while another handle in the same process holds the
    path, `create` returns `DatabaseBusy` instead. An existing store held by another process is
    refused with the invalid-argument refusal like any other existing target; `create` does not
    attempt the engine's lock. No automatic or in-place migration ships; the explicit offline migration
    command remains a later deliverable. Until then, keep an older database together with the build
    that wrote it, and build a fresh database through the supported ingest path.

## 7. Corruption / monitoring

Corruption detection is delegated to RocksDB (its default checksum options, and for the
write-ahead log the strict recovery mode of §2, under which a detected damaged record fails the open);
Grax additionally exposes
**file-growth and oldest-snapshot-age** telemetry (a long-lived reader keeps old versions from being
compacted away — the registry reports its age).

**A cut or incomplete `MANIFEST`.** Without the protection below, a store whose `MANIFEST` was cut
back can open with rows missing or old and no error, or open and then fail queries, and the engine
can then delete table files the lost records named. Every create and open therefore has the engine
record closed write-ahead logs in the `MANIFEST` and check them. Every open of an existing store
also writes a record of its own, after admitting the store and before returning it: it rewrites the
schema row unchanged in a synced commit and flushes that row's family. A failed record fails the
open. Grax's rows, schema and commit sequence are unchanged by it; the engine's own sequence
advances and its log and `MANIFEST` gain records. There is no Grax format change and no migration.

**What it costs**, none of it measured:

- one synced write, one flush and one small table file at each open of an existing store;
- possibly extra `MANIFEST` syncs when a log is rotated, more than one for one rotation;
- possibly a rewrite of a bottom-level `meta` table when a snapshot is next released.

No sync is added to every commit.

**What a cut `MANIFEST` then does.** In the cases tested, and outside the limits below, the store is
either refused or opens with every confirmed commit. A refusal is reported as
`StorageError::Corrupt` or, when whole families or the schema row were lost, as `MigrationRequired`; section 2 names
the damage that is reported as `StorageError::Io` instead. A refused store is not promised to be
unchanged: replaying a log can write files before a later problem is met, and the engine writes a
missing `IDENTITY` file (a backup has none). Keep a copy of the directory as it is, restore from a
backup, delete no file in it and run no repair tool.

**A missing log.** An existing store with no write-ahead log at all is refused as
`StorageError::Corrupt`, whether or not that log held anything not yet flushed, and whether the
store was closed or its process killed. This rests on the engine option `track_and_verify_wals`,
which every create and open here turns on, not on the record in the `MANIFEST`; an earlier build
does not set it.

**After a clean close.** A close flushes every commit to the table files before it releases the
store, so losing or emptying a write-ahead log after a clean close cannot lose a commit silently. A
store whose last log is removed is refused as corrupt: restore it from a backup. This does not cover
a crash or kill, or a handle dropped without `close`: there the logs still hold commits, and losing
the newest one can lose them with no error.

**What is not protected:**

- **A truncated or emptied live log** can lose confirmed commits with no error; an emptied log may
  instead be refused. It takes damage to the file system or an incomplete copy, not a process crash.
  The engine records closed logs only.
- **The loss of the newer of two live logs.** With two live logs, removing or emptying the newer one
  can open the store with no error and without the commits that log held, as it did in the case
  tested; removing the older one is refused as `StorageError::Corrupt`. A maintenance run that
  stopped on its run limit can leave two live logs; a clean close flushes what they hold, and a
  process that ends without one keeps both. More than two live logs has not been tested. Tested on
  macOS and Linux.
- **A kill during an open, then damage.** From the engine's rewrite of the `MANIFEST` until the
  open's own record is durable, the store is not yet covered: a process killed in that window,
  followed by a cut of the `MANIFEST`, can open with rows missing. Every open of an existing store
  has this window.
- **Damage from before the first protected open.** A store already damaged then can open with no
  error and is recorded as it is. A backup or a copy taken from it carries the loss.
- **An older store in place of a newer one.** A store replaced by an older, consistent copy of itself
  is not detected.

**Earlier builds.** A healthy store written without this protection, of an engine and schema version
this build accepts, opens as before and is covered from the end of that open. A healthy protected store can also be opened and written by a build
without it, and is covered again from the end of the next open by a build that has it. That later
open cannot detect or recover what was lost under the earlier build.

**Copies.** Copying the files of an open store by hand is not a valid backup: use `Database::backup`.
`copy_database` copies a closed store's files and **does not verify what they hold**. It refuses
some damaged sources, such as one that does not list the complete set of families (section 6); one
it admits is copied with its damage. The engine's information log is rotated as before and its
retention is the engine's own, unchanged.

None of this is a claim about power loss, a device that drops synced bytes, or damage to table files
or `CURRENT`.

**A label scan's count.** A scan that takes a label's nodes from their records may report a node
record that is missing or lacks the label; this check is made in passing, is not promised, and may
differ between one thread and several.

**Asking the store whether it works.** Two calls ask the engine about an open store. Neither takes the
write lane, both can wait with no limit, and passing promises nothing about the next call.

- `Database::can_accept_write` sends an empty write that waits for no stall and is not logged. It
  changes no data but can carry out pending engine work. It
  answers passed, stalled or refused, and records nothing. A store with a recorded failure answers
  from the record.
- `Database::can_read` reads the first entry of every column family without filling a cache. In
  one family it steps over at most 1,000 stored entries without a visible row (deletions, and the
  versions they cover), then takes the family as readable.
  **Passing does not prove that every row can be read.** The engine can answer from memory, its
  block cache or a file it already holds open, and a bad block or a single bad file elsewhere is not
  detected: those requests fail with their own error. No real engine read failure that is not
  corruption has been produced in a test.

## 8. Provisional constants

| Constant | Provisional default | Owner / notes |
|----------|--------------------|---------------|
| `max_write_mutations` | `1_000_000` | per explicit `WriteTxn`, index maintenance segment, job-history pruning chunk and reclaim chunk, cumulative; a reclaimed generation above it by itself is left `Failed` |
| `max_write_bytes` | `268_435_456` (256 MiB) | logical encoded bytes, cumulative, per explicit `WriteTxn`, index maintenance segment, job-history pruning chunk and reclaim chunk (a reclaimed generation above it by itself is left `Failed`); also the write lane, which counts against the memory ceiling at create and open |
| `max_detach_relationships` | `100_000` | preflighted; `WriteTooLarge` above |
| `max_open_read_txns` | `1_024` | in-process + server; `Busy` above |
| `max_write_waiters` | `1_024` | FIFO; + 1 reserved maintenance retry slot |
| `max_write_batch_size` | `32` | server plain-write coalescing; `1` disables (ADR-087) |
| `maintenance_drain_timeout` | `30s` | **Partly available**: `MaintenanceLimits::drain_timeout` bounds the wait for the index scheduler's running tick, then for the write lane, then for open reads to end, one deadline counted from entry (see §6); zero waits for none of them, and a bound too large to represent is unlimited. `Busy` on timeout |
| `close_time_limit` | `30s` | `CloseLimits::time_limit`: refuses a close whose limit has passed; checked before the close's steps, never inside one (see §4) |
| `reopen_budget_elapsed` | `60s` | `RecoveryBudget::max_elapsed`: reported against the native open time, never enforced (see §4) |
| `reopen_budget_log_bytes` | `536_870_912` (512 MiB) | `RecoveryBudget::max_log_bytes`: reported against the log bytes before the open, never enforced; the default is the log flush trigger |
| `max_index_key_bytes` | `2_048` | encoded `OrderKey`; oversize ⇒ unencodable. A fixed constant today, not configurable |
| `max_result_nesting_depth` | `64` | `ResultCell` recursion; `ResourceLimit` above. A fixed constant today, not configurable |
| `max_log_event_bytes` | `16_384` (16 KiB) | logging record ceiling (ADR-054) |

These are **provisional defaults**. The rows not marked otherwise are settings of the database, the write
limits, the logging configuration or the server; a change to a value that feeds a **hard floor**
(`perf-contract.md`) is a documented decision, not a silent edit.
