# grax

`grax` is the library that the Grax server and the REPL are built on: a from-scratch, single-node
Labeled Property Graph database. It is not offered as an embeddable database. It provides `Database`/`Session`/`ReadTxn`/`WriteTxn`/`ResultSet` over one
storage backend and exactly one shared index scheduler.

See [`grax-server`](../grax-server/README.md) for the HTTP/gRPC server built on top of this
facade, and [the wire format specification](../../spec/wire-format.md) for the normative
JSON/protobuf contract those network surfaces speak.

## Open a database

```rust
impl Database {
    pub fn create(path: impl AsRef<Path>) -> Result<Self>;      // fails if path already exists
    pub fn open(path: impl AsRef<Path>) -> Result<Self>;        // opens an existing database

    pub fn session(&self) -> Session<'_>;
    pub fn begin_read(&self) -> Result<ReadTxn>;
    pub fn begin_write(&self) -> Result<WriteTxn<'_>>;
}
```

`Database::create` is **exclusive** — it fails with `Error::AlreadyExists` if anything already
exists at `path`; it never replaces or adopts an existing database. `Database::open`
opens an existing database and starts its index scheduler. `Database` is cheaply cloneable — every
clone shares the same storage backend, governor, and scheduler.

From a `Database`, three handles are available: `session()` (stateless, auto-commit — borrows
`&self`), `begin_read()` (an owned, `Send + 'static` `ReadTxn` — one held snapshot), and
`begin_write()` (a `WriteTxn<'_>` borrowing the `Database` — explicit, multi-statement).

`create_with_limits` and `open_with_limits` set the caps on one write (`WriteLimits`);
`create_with_scheduler_config` and `open_with_scheduler_config` set the index scheduler's options.

## Sessions and auto-commit

`Session` is a cheap, stateless handle — create as many as needed. `Session::run` executes one
statement: a read opens a **fresh** snapshot per call, and a write auto-commits — there is no
session-pinned transaction (v1; a deferred enhancement).

`Session::run_controlled` and `WriteTxn::run_controlled` also take a cancellation token and a
deadline. `run` and `run_controlled` return rows only. `run_statement_controlled`, on both, takes the
same arguments and is how to run `EXPLAIN` and `PROFILE` in process.

`Session::run_statement_controlled` also runs `CREATE INDEX` and `DROP INDEX`. They wait for the
write lane, as writes do, also while the database is being compacted. The token or the deadline can
refuse them until their commit begins, and nothing is then stored.

## Explicit read transactions

`Database::begin_read()` opens one point-in-time snapshot. Every `ReadTxn::run` against it reuses
that **same** snapshot — repeated reads are internally consistent and never observe a concurrent
commit. The snapshot lease releases deterministically when the `ReadTxn` drops. A write statement
or index DDL returns a typed error (`Error::WriteInReadTxn`/`Error::DdlInReadTxn`) up front
without disturbing the held snapshot, since a read transaction holds no writer and DDL is
auto-commit-only.

## Explicit write transactions

```rust
let mut txn = db.begin_write()?;
txn.run("CREATE (:Person {name: 'Ada'})", params!())?;
txn.commit()?; // or txn.rollback() to discard
```

`WriteTxn::run` observes the transaction's **own** uncommitted writes (read-your-own-writes).
Nothing is durable until `WriteTxn::commit`; dropping the transaction without committing, or
calling `WriteTxn::rollback` explicitly, aborts it. Only one writer exists at a time (the storage
`WriteGate`), so `begin_write` blocks until the lane is free.

Once any `run` **executes** and errors, the transaction becomes rollback-only: a further `run` or
`commit` refuses with `Error::RollbackOnly`, so a partial mutation can never be committed — a
parse error or an `EXPLAIN`/`PROFILE` rejection does **not** poison it, since nothing was executed.

**MVCC visibility.** An uncommitted write is visible only within its own `WriteTxn` (read-your-own-
writes) — no other transaction, snapshot, or session sees it until `commit` succeeds. A `ReadTxn`'s
held snapshot keeps its own point-in-time view for its whole life, regardless of any later commit.
A subsequent **read** through `Session::run` or a new `Database::begin_read` call made **after**
a commit opens a fresh snapshot and does observe it.

## In-process versus remote

Callers of the library get real, explicit, multi-statement transactions (`ReadTxn`/`WriteTxn` above).
HTTP and gRPC requests are each **independently auto-committed** — a network request has no
continuation of a prior request's transaction, and the server exposes no remote transaction
handle. This is consistent with the server's own commit-truth guarantee: the terminal
`Committed`/`Failed`/`Unknown` status is **recorded server-side independently of, and before, any
attempt to deliver the response** — a disconnected client may never receive that response, but the
recorded outcome is unaffected — and once fsync begins a durable commit is never interrupted.
`Unknown` is answered as `OUTCOME_UNKNOWN`: the engine's commit failed without proving that nothing
was written, or the server's execution of the write stopped unexpectedly after that commit had
begun. In process, a commit that failed this way is the error code `OutcomeUnknown`; read the data back before
you repeat the write.

## Streaming `ResultSet`

`Session::run`/`ReadTxn::run` above return a **collected** result (`CollectedResultSet`) — the
whole result set, eagerly materialized. `Session::stream`/`ReadTxn::stream` return the
**streaming** `ResultSet` instead: a channel-backed consumer handle over a bounded producer
thread, drained batch-by-batch.

```rust
let mut rs = session.stream("MATCH (n) RETURN n", params!())?;
let columns = rs.columns();
while let Some(rows) = rs.next_batch()? {
    // ...
}
rs.close(); // or let it drop
```

- `columns()` — the result columns, delivered once up front.
- `next_batch()` — a blocking receive returning the next bounded batch of owned, snapshot-free
  rows, or `Ok(None)` once the stream is exhausted. A mid-stream producer panic surfaces as
  `Error::StreamProducerPanicked` — this never silently truncates a stream.
- `snapshot_retained()` — a handle-lifecycle signal: `true` while the producer's `JoinHandle` is
  still stored (not yet `close()`/dropped), `false` after. On the successful/idle path this
  matches the snapshot lease being held; after a terminal error or panic the producer may already
  have exited and released its lease while this still reports `true` until the handle is
  closed/joined — `Database::storage().open_read_txn_count()` is the authoritative lease count.
- `close()`/`Drop` — idempotent teardown, in the deadlock-free order cancel → drop receiver →
  join, releasing the snapshot lease and channel-slot reservation.

`ReadTxn::stream` **consumes** the `ReadTxn` and reuses its already-held snapshot — it never opens
a second one. The returned handle is fully owned and `Send + 'static`, so it can move across
threads and outlive the scope that created it.

**No server shutdown or external caller forcibly invalidates a snapshot owned by the calling
program** — an idle `ResultSet` remains valid, holding its point-in-time view, until the program itself
calls `close()` or drops it.
