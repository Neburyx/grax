# grax-server

`grax-server` runs the HTTP and gRPC surfaces over the in-process [`grax`](../grax/README.md)
facade. One `Arc<ExecutionService>` is shared by both transports; every read runs on a
semaphore-bounded `spawn_blocking` executor, and every write runs on one dedicated writer thread
(a single writer lane over a bounded FIFO submission queue). The service and its listeners own no
runtime: `serve_http`/`serve_grpc` drive their listeners on the **caller's** current-thread `tokio`
runtime, and the read executor uses `spawn_blocking` on that same runtime. Only the host entry,
`run_host`, builds one.

See [the wire format specification](../../spec/wire-format.md) for the normative JSON/protobuf
contract both transports speak, including the transport-neutral consumer seam and the logical
JSON/protobuf parity guarantee.

## The `grax-server` binary

The binary reads its configuration, validates it, opens or creates the database, reports on
standard error, starts the service and serves it over HTTP on `server.listen` and over gRPC on
`server.grpc_listen` until SIGINT or SIGTERM, then shuts it down and exits. It is not ready for
production use.

```sh
grax-server [--config <file>] [--set <key>=<value>]...
```

No configuration file is looked for unless `--config` names one; a relative file name is taken from
the directory the command was started in. Keys are the schema-v1 names, such as `server.listen`.
The environment variables are `GRAX_SERVER_LISTEN`, `GRAX_SERVER_GRPC_LISTEN`, `GRAX_DATABASE_PATH`,
`GRAX_LOGGING_FILTER`, `GRAX_LOGGING_FORMAT`, `GRAX_LOGGING_DESTINATION`, `GRAX_LOGGING_FILE`,
`GRAX_QUERY_DEFAULT_DEADLINE_MS`, `GRAX_QUERY_MAX_DEADLINE_MS`, `GRAX_SHUTDOWN_READER_DRAIN_MS`,
`GRAX_SHUTDOWN_TRANSPORT_JOIN_MS`, `GRAX_SHUTDOWN_RUNTIME_TEARDOWN_MS`, `GRAX_SHUTDOWN_LOG_JOIN_MS`
and `GRAX_SERVER_SLOW_CLIENT_TIMEOUT_MS`; any other name starting with `GRAX_SERVER_`,
`GRAX_DATABASE_`, `GRAX_LOGGING_`, `GRAX_QUERY_`, `GRAX_SHUTDOWN_` or `GRAX_STORAGE_` is refused.
The command line overrides the environment, which overrides the file.

| Key | Default |
|---|---|
| `server.listen` (HTTP) | `127.0.0.1:7474` |
| `server.grpc_listen` | `127.0.0.1:7475` |
| `database.path` | `./grax.db` |
| `logging.filter` | `info` |
| `logging.format` | `compact` (or `json`) |
| `logging.destination` | `stderr` (or `stdout`, `file`) |
| `logging.file` | none; needed with `file` |
| `logging.file_max_mib` | 64, from 1 to 4096 |
| `logging.files` | 8, from 2 to 1000 |
| `query.default_deadline_ms` | 30000 |
| `query.max_deadline_ms` | 300000 |
| `server.slow_client_timeout_ms` | 30000 |

With `logging.destination` set to `file`, the log goes to `logging.file`: 64 MiB a file, 8 files in
all, so at most about 512 MiB. The file begins once the database is open, so look at standard error
for a start that failed. The size and the number are set in the configuration file only, and all three
keys are left unused, with a line saying so, where the log goes to a stream. A relative `logging.file`
is taken from the configuration file's directory where that file names it, and from the directory the
command was started in where the environment or the command line does. Its directory must exist and be
outside the database directory. One server writes a log at a time. A file that cannot be used refuses
the start before the database is created or opened.

`<file>.1` is the newest rotated file and `<file>.<files - 1>` the oldest; plain files of these names
and `<file>.lock` belong to the log. A line longer than the size goes whole into a file of its own,
and a lowered `logging.files` leaves the higher numbers where they are. Rotation renames, so follow
the file by name (`tail -F`). A line that cannot be written is dropped and counted, as is one that
comes when the queue is full: no statement waits for the file. A line the server itself writes of its
start or of a failure is written to standard error first. It then waits half a second at most for the
file's lock, and can be missing from the file then. The half second is for the lock only: nothing
limits the write itself, so a disk that hangs can hold the server there. If the folder or the lock
file at the path is replaced, lines can still go to the old one for up to a second. Nothing is synced
to disk.

The database directory, at `database.path`, belongs to Grax: keep nothing else in it. A file there
whose name starts with `LOG` is taken for one of the storage engine's own logs and can be deleted.

A maximum set below 30000 lowers the default deadline with it, unless the default is set as well; a
default set above the maximum is refused, and the refusal names both keys.

`server.listen` and `server.grpc_listen` must be loopback addresses; the binary refuses any other.

`server.slow_client_timeout_ms` is how long a client that takes nothing of a response is waited for,
from 1000 to 3600000. A longer limit lets a slower client finish, and also lets one that has stopped
hold its read slot and memory longer; a shorter one cuts clients that are only slow. A lower value
raises the rate a client must keep to get a whole response. Once the server
is stopping, the limit on a blocked write and on a quiet connection is this or a quarter of
`shutdown.transport_join_ms`, whichever is less. Over HTTP/2, a streamed read that has finished but
has not been taken, beside a call that is still served, is let go only by this limit, so a value
above `shutdown.reader_drain_ms` can make a shutdown run out of its reader drain. "Concurrency and
bounded resources" says which clients are cut.

The limits of a shutdown, in milliseconds, each from 1 to 3600000:

| Key | Default | Bounds the wait for |
|---|---|---|
| `shutdown.reader_drain_ms` | 30000 | reads in flight, and a readiness poll or metrics sample still in the engine |
| `shutdown.transport_join_ms` | 30000 | requests still being served |
| `shutdown.log_join_ms` | 5000 | the log to close |
| `shutdown.runtime_teardown_ms` | 5000 | work still running on the runtime's threads |

Accepted writes, the index scheduler and the writer thread are waited for without limit.

`storage.close_time_limit_ms`, how long a database close may take before it is refused, is set in
the configuration file only: 30000 by default, from 1000 to 3600000. A close first writes the data
still held in memory to the database's table files, so it takes longer the more unsaved data there
is. If the time runs out, the close is reported as not completed and no commit is lost.

A server that ends with the database not released, for that reason or another, writes its lines and
then ends at once with its exit number. It does not run the process's exit handlers, which would wait
for the storage engine's threads, one of which may be stuck. This does not bound a close that never
returns: the server then keeps running, no commit is at risk and the process may be killed. A process
blocked in an uninterruptible disk call ends only when that call returns, even with `kill -9`.

`storage.backup_root`, the directory that backups go under, is also set in the configuration file only,
with no default. It must be an existing directory that is not a symlink, outside the database
directory; a relative path is resolved like `database.path`. Otherwise the server refuses to start,
naming the key and not the path. The binary takes
backups under it for `POST /admin/backup` (below), which without it answers `not_configured`. Code
that starts its own service reads the setting from `ValidatedBootstrapPlan::backup_root` and gives it
to a hosted service with `ExecutionService::adopt_backup_root`. Backups are taken under it as
described in "Operator operations".

`storage.memory_limit_mib` and `storage.cache_mib`, the memory the database works within, are set
in the configuration file only. `storage.memory_limit_mib` is 1024 by default, and
`storage.cache_mib`, the block cache of the storage engine, a quarter of the limit, rounded down to
whole MiB. The start log
gives both, in the line `event=memory`. A change needs a restart.

The limit covers what the server accounts for: the cache, the memory of statements and writes, the
responses waiting for their clients and the log's queue. It does not cover the storage engine's
memory outside the cache, what HTTP/2 holds of requests before they are read (up to 1 MiB for each
connection), or the stacks of threads, so the process can take more than the limit, and nothing
promises that it stays below it. A limit above the memory of
the machine, or of its control group, is taken, and warned of (`event=memory_warning`) where that
memory can be read.

A value that cannot work is refused at the start, before the database is touched, with exit `2`
and a line that names the key and the least or the most that works, or, where both keys must change,
a pair that works. A write may take 256 MiB and eight reads 16 MiB
each, so the limit must be at least 599 MiB with the default cache, and at least 466 MiB with the
least cache, 16 MiB.

As advice, not measured: on a machine that runs only Grax, give the limit half of the machine's
memory and the cache a quarter of the limit, and more cache if the same data is read again and
again, which leaves less for statements.

`query.threads`, the most threads that may fold one statement, and `query.extra_threads`, the most
that all statements may use between them beside their own, are set in the configuration file only.
`query.threads` is from 1 to 16. Where the file does not set it, it is 4 if the process may use 8
cores or more (a control group's CPU limit counts), else 1; it is also 1 where the cores cannot be
read, or where `query.extra_threads` is set below 3. `threads = 1` turns splitting off. A split
statement uses more memory than the same statement on one thread. The default is the server's only:
it does not apply to the library, the REPL or the import. A split statement's own thread meanwhile only takes
in what the folding threads give, which is little work for few groups and real work for very many,
and it is not counted. `query.extra_threads` is from 0 to 1024, by default one fewer than the
machine's cores and no more than 1024. Nothing is split below 4 threads: with `query.threads` at 2
or 3, or with fewer than 3 extra threads, every statement runs on one thread, and the server says so
as it starts, in the line `event=query_threads` that gives both numbers, with `source=default`
where `query.threads` is not set; with 1 thread there is no line.

What may be split is an aggregation in a plain read, over the scan of one label of 100,000 nodes or
more and the expansions from it. Writes, `EXPLAIN`, `PROFILE` and reads in a write transaction are
not split. A statement takes what is free and never waits for more: with fewer than 3 free, it runs
on its own thread. The threads work within the same memory budget, and a statement that is refused
memory, or whose threads cannot be started, is run again on one thread.

What is worked out in floating point, which is `avg`, also over integers alone, and `sum` with a
`Float` among its inputs, can differ between one thread and several by rounding: usually in the last
digits, more where large values of opposite sign cancel. A condition or an order on such a value can
then decide differently. `threads = 1` gives one fixed order. A `sum` of integers alone is exact, or
an error where the total does not fit, and `count`, `min`, `max` and `collect` do not differ.

`EXPLAIN` of a read that may be split shows `split: id ranges` on that aggregation; whether it gets
threads depends on what is free when it runs, and where few rows reach the aggregation it stays on
one. `PROFILE` runs on one thread and shows `split: not under PROFILE` there, so its floating-point
results can differ from the plain read's in the same way. The query log's `threads` field gives the threads a statement
folded on, 1 when it was not split or fell back to its own thread; a statement ended by a panic logs
no number. `GET /metrics` gives `store_query_extra_threads_in_use` and
`store_query_splits_without_threads_total`.

Code that starts its own service gives it
`ExecutionService::adopt_query_threads`.

```toml
config_version = 1

[storage]
close_time_limit_ms = 30000
backup_root = "backups"

[query]
threads = 4
```

The exit numbers, with the name the `event=failed` and `event=exit` lines give them in `exit=`:

| Number | Name | Meaning |
|---|---|---|
| `0` | `clean` | nothing failed |
| `2` | `configuration_invalid` | the arguments, environment, file or settings were refused |
| `3` | `storage_refused` | the database could not be opened or created, or its store had failed |
| `4` | `service_refused` | the service could not be started, or a resource limit refused; see below |
| `5` | `listener_bind_failure` | an address could not be bound |
| `6` | `task_panicked` | a task or thread panicked |
| `7` | `shutdown_step_failed` | the shutdown ran with a failed step; see below |

The details follow. It exits with `0` when the configuration is valid and the database was opened or created and
released, or when a stop came before it was opened, and with `2` when the configuration is refused.
A database path that holds a redb file exits with `3`, naming it and leaving it untouched: rebuild
the database from its source data, as there is no migration tool.

On macOS the engine's sync does not flush the drive's own cache, so a commit that returned can be
lost if power fails before the drive has written it.

A valid configuration opens the database at `database.path`, or creates it where there is none,
says which with `database=opened` or `database=created`, and starts the service over it. Before it
listens it waits, at most 5 seconds, for the first check of the store, and writes one line to the
log and to standard error: `event=readiness`, with `readiness` (`ready`, `degraded` or
`not_ready`), `health` and `reasons` (`none`, or names separated by commas). A store whose health
is `failed` is not served: no address is bound, the service is shut down and the exit is `3`. In
every other case the server serves, also when it is not ready or the check has not ended. A signal
during the wait ends it, and nothing is bound; the line is still written, and may then say
`health=unknown` because the check had not ended. It listens HTTP first. For each listener it
writes `event=listening`, with the protocol, the address and the real port, to the log and to
standard error. An address that cannot be bound exits with `5`. Once both listen it writes
`event=startup_report` to the same two places: `database`, `config_schema`, `config_digest`,
`http`, `grpc`, `health` (the store's health at the first check, as in the readiness line) and
`open_report`. After an open, `open_report=available` comes with `open_elapsed_ms`,
`open_elapsed_check`, `log_bytes_before_open`, `log_bytes_check`, `replay_volume` and
`disk_headroom_bytes`, each a number, a check against the recovery budget or `unavailable`; after a
create it is `unavailable`. `log_bytes_before_open` is the size of the write-ahead log found in the
database before the open, which only approximates what recovery read; `open_elapsed_ms` covers the
engine open alone. The `exit=` and `detail=` of an `event=failed` line say what failed, at the
start or later. Every such line ends with `health`: the store's health as last observed once the
first check has been made (in a failed shutdown, as it was when the shutdown began), and `unknown`
before it. A report line that a stream refuses is a failed start: `service_refused`,
`detail=logging`. The settings themselves are the `event=setting` lines, which name each key and
where its value came from, not the value. A signal stops it; a second one changes nothing, and the
shutdown of the service says so once. A signal before both addresses are bound is not a failure:
the start goes no further, `event=stopping phase=startup` says so, what was acquired is released
and the exit is `0` if that went well. The open itself is not interrupted. The shutdown waits for
requests still being served at most `shutdown.transport_join_ms`, and one that outlasts it makes
the exit `7`. After the shutdown of a service that was started, standard error gets, in this order:
each step of the shutdown; how each listener ended; if the shutdown found a compaction or a backup
running, how that stood when the shutdown's report was made, such as `event=operation kind=Backup
outcome=Stopped waited_ms=12`; `event=late_close` where the database was closed late; how the log
closed, as `event=log_close log=host` (`outcome=unknown` where that is not known); an `event=write` line for each write the
shutdown waited for, with its status, code, whether its caller was answered and its `request_id`;
how many there were (`event=writes`; the list is not claimed to be complete); what became of the
database; `event=failed` where the shutdown or a panic is what failed the run, or the signal thread
panicked, a failure of the start or of serving having been said before it; and last `event=exit`,
with the exit class, `result` for the shutdown itself and `release` for the database. A run that
started no service gets no `event=exit`. These lines can be lost when a log did not close in time
or how it closed is not known. A standard error that is blocked otherwise holds the exit until the limit described below
ends the process. If the thread that reads the signals panics, the server shuts down as for a stop
and exits with `6`, writing `event=failed ... detail=signals`; after an earlier failure that keeps
its class, such as a listener that panicked, no `detail=signals` line is added, while one that would
have exited with `7` now exits with `6` and the line is written. That stop waits for the panic's own
line, so a blocked standard error delays it
too. A database that cannot be opened or created exits with `3`, or with `4` when the refusal is a
resource limit. The line of a refusal names what was detected where that is
known: the engine, the layout finding, and in `detected_schema` the schema number the store holds. A
database that another process or handle holds also exits with `3`, with `detail=lock_conflict`; its
holder is not disturbed. While another process is still creating a database, the refusal can name
another detail, such as `invalid_layout` or `io`; the start can be tried again. It exits with `7` when the shutdown has a failed step,
when it does not release the database, and when accepted writes, the scheduler or the writer were
unfinished at its end: it then waits for them without limit, writing `event=waiting
detail=unfinished_work`, and closes nothing before they are done. If the service cannot be started,
or a line of the report cannot be written, it exits with `4`, and after a panic with `6`; a failure
while a refusal is being reported keeps the refusal's number. A service that was started is shut
down after any failure, and the server does not exit before it has that shutdown's report. If the
shutdown's coordinator panics twice, the server can exit with `7` without closing the log or the
database, saying so on standard error; committed data is kept, and log lines still queued can be
lost. Once the database is open the server installs its log, where `logging.destination` says, and
the service's shutdown closes it before the database, waiting at most `shutdown.log_join_ms`. The
first line of the log is `event=identity`, with the engine's identity and a `run_id` of this run;
it, the readiness line, the address lines, the startup report and a failure of the start after the
first are written whatever `logging.filter` says, in `logging.format`, and also to standard error
when the log goes to standard output or to a file. A log that cannot be installed exits with `4`; a
process takes one. The log reserves about 64 MiB from the database's memory budget, which the check
of the memory settings counts. A run that would otherwise succeed exits with `7` if its log did not
close cleanly and in time. A run that would otherwise exit with `0` or `7` exits with `6` if one of
the server's own threads or tasks panicked between the start of the run and the decision to stop, or
if the signal thread or the log's writer panicked at any time. A panic inside the execution of a
read, a write, a compaction or a backup, which the server catches there and answers with an error,
does not count. A panic anywhere else on one of its threads counts, even if the request was
answered, and a panic in a step of the shutdown gives `7`. Diagnostics name keys, error kinds, what
was detected of a refused database and, for a panic, the code location, never your configuration
values or paths, stored data or panic messages. The two values from outside that they do show are
the addresses the server listens on and the request id of a write awaited at shutdown. The server
assigns it to each request it serves and returns it as `x-request-id`; a value the client sends is
replaced. A library caller that passes its own id should put nothing secret in it. The id is the
last field of its line, quoted as a JSON string of printable ASCII, and cut at 128 characters, which
`request_id_cut=true` says. The id only joins a write line to the log entries of the same request.
It is a counter that starts again in each process, so it identifies a request only within one run;
write lines carry no run id, so runs are told apart by their place in the output. A listener that
stops serving by itself is not restarted: the server says `event=failed ... detail=listener`, shuts
down and exits with `6` if the listener panicked and `7` otherwise. The same entry point is
available as `grax_server::run_host`, which serves until the `HostStop` given with `with_stop` is
raised, or until a listener that ends by itself or a panic of the signal thread shuts it down as
above. It builds a runtime of its own, so do not call it from inside one, and ends that runtime once
the service is shut down, waiting at most `shutdown.runtime_teardown_ms` for work still running on
its threads. Its first call installs the process panic hook the server uses, which keeps the message
of a panic it contains off standard error. Once the hook is installed, by this entry or by starting
a service, a panic on a thread whose name starts with `grax-` (reserved for Grax), or on the calling
thread during `run_host`, writes only the thread and the code location to standard error and does
not reach a panic hook your program installed earlier. Other threads are unaffected, and a runtime
you build is yours. A process that replaces the hook afterwards loses the protection. A close that
gave up on a stuck disk operation returns with the database still held: dropping what `run_host`
returned, or an ordinary process exit, can then wait without limit, which the binary avoids as
described above. While a call into the storage engine is still running, such an exit can also crash
with a segmentation fault (seen on Linux). While a call into the storage engine has not returned at
all, neither the exit number nor a limit on how long the exit takes is guaranteed. Such a call cannot be
cancelled.

The server does not wait for ever to end. Once the database close has returned or will not
run, or where no database was opened, and no accepted write or late close is left, it has
`shutdown.runtime_teardown_ms` and 5 seconds more to finish. If something still blocks, such as a
standard error that nothing reads, the process is ended at once: nothing more is written, and the
exit number is that of the failure already decided, or `7`. Such an end cannot be told from an
ordinary `7`. Before that point nothing is ended by force. An output that blocks while a line of the
start, a failure said ahead of the shutdown or a notice of a wait is written still holds the server,
and so does a close that never returns. A second signal does nothing then, and only `kill -9` ends
it, which loses no acknowledged commit.

## Constructing a service

```rust
let db = grax::Database::create(path)?;
let config = grax_server::ServerConfig::default();
let service: std::sync::Arc<grax_server::ExecutionService> =
    grax_server::ExecutionService::start(db, config)?;
```

`ExecutionService::start(db, config)`'s preflight runs, in this exact order:

1. Derive the config's diagnostic fingerprint (never fails).
2. **Claim** the database's one serving slot — before any validation — so a second `start` on the
   same database is refused with `Error::Core(CoreError::AlreadyServing)` before any other check
   runs.
3. Verify a prior owning service didn't leave the shared index scheduler permanently stopped
   (refusal: `SchedulerStopped` — open a fresh `Database` handle instead of reusing this one).
4. **Validate** `config` against the database's live memory capacity (refusal:
   `InvalidServerConfig`).

On any refusal in steps 3-4, the just-won claim from step 2 drops (RAII release), leaving the
database idle for a later valid `start`. Past preflight, construction can still fail: spawning the
dedicated writer thread is fallible under OS thread/resource exhaustion, surfaced as
`Error::Storage(StorageError::Io)`. Such a failure likewise releases the claim (RAII) before
returning `Arc<ExecutionService>`.
`start` **consumes `db` by value** — the service owns it. A caller that needs to keep observing
the database after starting passes `db.clone()` first.

## Server configuration

`ServerConfig` is transport-neutral (HTTP/gRPC-specific binding policy lives in `HttpConfig`/
`GrpcConfig`, §HTTP/§gRPC, so changing where you bind never changes this config's pinned
fingerprint):

| Field | Type | Default | Meaning |
|---|---|---|---|
| `max_read_concurrency` | `usize` | `8` | The semaphore bound on concurrent `spawn_blocking` read executions. Must not exceed the database's `max_open_read_txns`. This many query budgets must fit the memory ceiling together with the store cache, the fixed floors and one write (`max_write_bytes`), or the start is refused. |
| `max_inflight_reads` | `usize` | `256` | The bound on TOTAL in-flight reads — queued, actively executing, or holding a buffered answer not yet sent — enforced by the bounded FIFO admission gate. A read past it is refused as busy; one within it waits for an execution slot. A waiting read reserves its batch-channel slots and the estimated size of its parameters, no query budget. |
| `min_per_query_budget` | `usize` | `16 MiB` | Memory reserved for each read while it holds an execution slot; if it does not fit then, the read is refused (resource limit). It is a reservation only: the memory a query's operators ask for is taken from the ceiling besides it, so the start check does not guarantee a write its room while reads run. |
| `max_write_queue_depth` | `usize` | `256` | The bound on queued writes on the single writer lane. |
| `batch_channel_capacity` | `usize` | `8` | The per-query bounded row-batch channel depth. |
| `max_batch_bytes` | `usize` | `1 MiB` | The maximum serialized batch size, in bytes. Must not be zero. |
| `slow_client_timeout` | `Duration` | `30s` | How long a response may wait for its client to take more of it before the read is released and, where nothing more is taken, the connection closed. For a read handle consumed directly, how long it may leave its row channel full. Must not be zero. |
| `max_write_batch_size` | `usize` | `32` | The most queued plain writes committed as one; `1` turns this off. |
| `max_retained_queries` | `usize` | `100,000` | The most finished queries remembered, so that a retry with the same handle is not run again. |
| `default_query_deadline` | `Duration` | `30s` | The deadline of a query that asks for none. |
| `max_query_deadline` | `Duration` | `300s` | The longest deadline a query gets. |

## HTTP

`HttpAdapter` wraps a started `Arc<ExecutionService>`; `HttpAdapter::into_router()` (and the
convenience `router` wrapper) build the complete route surface:

| Method | Path | Handler |
|---|---|---|
| `POST` | `/query` | Execute a query (read, write, or DDL, per the request's mode) |
| `POST` | `/query/cancel` | Cancel a query |
| `GET` | `/health` | Service state and load (below) |
| `GET` | `/ready` | Whether to send the server work: 200 when ready or degraded, 503 when not, with the reasons either way (`spec/wire-format.md`, "Readiness route") |
| `GET` | `/metrics` | Store metrics as plain text, sampled in the background: a series with no value, for example one whose read has not returned (`timed_out`), is listed with its reason. The index figures are read only from the first request on, so that one shows none; each read of them takes one of `max_open_read_txns` while it runs, so with `max_read_concurrency` as high as that limit a client read can be refused as busy meanwhile. One stuck read stops all sampling: the other groups keep their last values, and only `store_sample_age_seconds` shows it. The index scheduler's state, failure count and ceiling flag come from the readiness answer, and its other figures are read at the request; each is absent when there is no reading; failing background work is counted by kind and error code, and a warning in the log names the job or row; not subject to `max_response_bytes` |
| `GET` | `/indexes` | Enumerate indexes |
| `POST` | `/indexes` | Create an index (committing) |
| `DELETE` | `/indexes` | Drop an index (committing) |
| `GET` | `/index-jobs/{id}` | Read one index-DDL job's status |
| `GET` | `/schema` | Enumerate the database schema |
| `POST` | `/admin/compaction` | Compact the database and answer with the report when the run has ended (below) |
| `POST` | `/admin/backup` | Back the database up and answer with the report when the backup has ended (below) |

The two `/admin` routes answer only on the server's own HTTP listener, and only if that listener was
opened without `allow_insecure_remote`; otherwise, and on a router built with `router` or
`HttpAdapter`, the answer is `403` with code `NOT_PERMITTED`. **There is no authentication:**
whoever reaches the listener can compact and back up, so forwarding its port, by a proxy or a
tunnel, exposes both to everyone who can reach the forwarder. The requests are
`{"format_version":3}` and `{"format_version":3,"label":"nightly-1"}`, within the request-size
limit: a label and never a path. The documents and statuses are in `spec/wire-format.md`, "Operator
documents". The server sets no time limit on either request, and a caller that goes away does not
stop the run. They do what `ExecutionService::compact` and `backup` do ("Operator operations"), and
a service that was not started hosted refuses them.

A request must be addressed to an IP address or to `localhost` (any port): exactly one `Host` or
`:authority`. A server on another machine is reached by its IP address. A request with an `Origin`
header is refused. Either refusal is `403` with code `NOT_PERMITTED`. A server reached by a name (a
container's or machine's host name, `host.docker.internal`) must be called by its IP address or
through `localhost`. The server's log names the rule that refused a request, on both transports.

A request with a method other than `GET` or `HEAD` needs exactly one `Content-Type`, of media type
`application/json` (parameters such as `charset` are allowed), else the answer is `415` with code
`INVALID_ARGUMENT` and the body is not read. Every answer to a request that could be parsed
carries `Cache-Control: no-store` (unless it has a `Cache-Control` of its own),
`X-Content-Type-Options: nosniff` and
`Cross-Origin-Resource-Policy: same-origin`, and no CORS header. With these rules a web page cannot
change anything or read an answer.

Besides the build identity, the capabilities and the storage and readiness members that
`spec/wire-format.md` describes, `GET /health` answers with:

| Member | Value |
|---|---|
| `state` | `running`, `draining`, `stopping`, `stopped` or `failed` |
| `active_reads`, `active_writes` | reads and writes executing now; writes are never more than 1 |
| `read_queue_depth` | reads waiting for a slot |
| `reserved_bytes` | memory reserved from the database's shared budget now |
| `scheduler_id` | identifies the database's index scheduler |
| `config_fingerprint` | a number that stands for the server configuration's values |

Two scripts help with trying the server. `scripts/grax-query.sh` sends one statement: `-m` sets the
mode, `-f` the framing, `-p` the parameters as JSON and `-u` the server's address. Without `-u` it
uses `GRAX_URL`, and without that `http://127.0.0.1:8080`, the example server's address; for the
binary pass `http://127.0.0.1:7474`. `scripts/grax-load.py` loads a generated graph into a server
(`--url`, or one it starts itself) and times it; `--help` lists its options.

`serve_http`/`bind_listener` run on the **caller's** current-thread `tokio` runtime — these
functions start no runtime. `HttpConfig` controls binding:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `bind_addr` | `SocketAddr` | `127.0.0.1:0` (loopback, OS-assigned port) | The address to bind. |
| `allow_insecure_remote` | `bool` | `false` | Explicit acknowledgement required to bind a non-loopback address (including `0.0.0.0`/`::`). |
| `max_response_bytes` | `usize` | `10 MiB` | Per-response byte cap. |
| `max_request_bytes` | `usize` | `4 MiB` | Per-request body byte cap, enforced before version/JSON decode. The body is charged to the memory ceiling as it arrives, and an upper bound on what decoding it takes before it is decoded; a request with no room is refused with `ResourceLimit`. A cancel body of up to 4 KiB is taken without a charge, so that cancelling works when memory is full. |

Within that cap, a parameter that is a list or map may take up to 16 MiB encoded, over HTTP and gRPC
alike; any other parameter, and each text, byte value and map key inside a list or map, up to 1 MiB.
A stored list or map can therefore be larger than one answer value may be (1 MiB): returning it fails
with `RESPONSE_BUFFER_OVERFLOW`, and a list is read element by element with
`MATCH (n) WITH n.key AS list UNWIND list AS x RETURN x`. Decoded, a request can take many times its
size in memory, so leave room for it before raising the cap.

`bind_listener` **validates before it binds**: a non-loopback address without
`allow_insecure_remote = true` is rejected before any socket syscall runs — no listening socket is
ever opened for a bind this configuration would refuse. **There is no authentication or TLS yet**,
so an operator who sets `allow_insecure_remote = true` is explicitly acknowledging that the
listener is unauthenticated. A successful non-loopback bind emits exactly one `WARN` at bind time;
a loopback bind never warns.

An HTTP request whose client goes away before its answer has begun writes no access line.

## gRPC

`GrpcAdapter::new(service, config)` implements the generated `Grax` trait
(`GraxServer<GrpcAdapter>`) over the same shared `Arc<ExecutionService>`; calling
`.into_service()` on it consumes the adapter and returns `GrpcService`, the outer Tower wrapper.
The listener (`serve_grpc`) serves it behind the request header checks described below, and a call
they refuse gets its request id and access line there:

| RPC | Shape | Purpose |
|---|---|---|
| `Run` | server-streaming | Execute a query (read, write, or DDL); a read streams `Header → Rows* → Terminal`, a completed write/DDL yields one terminal batch. A read cut off by its deadline or by cancel once it is streaming still ends with status OK (unless the client had stopped taking it): read the terminal before treating the rows as complete. Cut off before its first columns, it ends with `DEADLINE_EXCEEDED` or `CANCELLED` |
| `Schema` | unary | Enumerate the database schema |
| `Health` | unary | Service health/introspection |
| `Cancel` | unary | Cancel a query |

The listener accepts a call only if `:authority` (or `Host`) is an IP address or `localhost`, with
or without a port, and it has no `Origin` header. A gRPC client given `localhost:7474` or
`127.0.0.1:7474` as its target sends such a name; one given any other host name is refused, so a
server on another machine is reached by its IP address. A refusal is `PermissionDenied` with code
`NOT_PERMITTED`, and nothing of the call runs. `into_service()` alone does not check this: the
listener does. The [wire format specification](../../spec/wire-format.md#request-headers) lists
what each transport requires.

`serve_grpc`/`bind_grpc_listener` run on the **caller's** current-thread `tokio` runtime, exactly
like HTTP — these functions start no runtime for either transport. `GrpcConfig` mirrors
`HttpConfig`'s safety posture:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `bind_addr` | `SocketAddr` | `127.0.0.1:0` (loopback, OS-assigned port) | The address to bind. |
| `allow_insecure_remote` | `bool` | `false` | Explicit acknowledgement required to bind a non-loopback address. |
| `max_request_bytes` | `usize` | `4 MiB` | Whole-request byte cap. The message is charged to the memory ceiling as it arrives, and tonic's buffer and an upper bound on what decoding it takes before tonic reads it; a request with no room is refused with `ResourceLimit`. Messages after the first are dropped, whatever they hold. A cancel message of up to 4 KiB is taken without a charge. |
| `max_response_message_bytes` | `usize` | `10 MiB` | Per-response-message byte cap. For a **read**'s streamed row batches, the effective cap is the smaller of this and `ExecutionService::max_batch_bytes()`; a completed write/DDL's one terminal message uses `max_response_message_bytes` alone. |

Exactly like HTTP, `bind_grpc_listener` **validates before it binds**: a non-loopback address
without `allow_insecure_remote = true` is rejected before any socket syscall runs. There is no
authentication or TLS yet, and a successful non-loopback bind emits exactly one `WARN`.

## Cancellation, deadlines, and commit truth

For a `PlainWrite` job, the per-request cancel token and deadline are re-checked **exactly once**,
immediately before taking the underlying transaction into durable commit — that recheck is the
commit point. Past it, cancellation/deadline are no longer consulted at all; once the subsequent
fsync begins, it is never interrupted:

| Before the commit point (the recheck) | Past the commit point |
|---|---|
| Cancellation observed → terminal `Cancelled` | Cancellation/deadline are no longer consulted |
| Deadline exceeded → terminal `DeadlineExceeded` | Once fsync begins, it is **never interrupted** |
| Any other terminal error → `Failed(error.code())`, or `Unknown` | A durable success is never turned into a timeout or cancellation — a successful commit → `Committed` |

The mapping from any terminal candidate to a recorded status is total: `Ok(_) → Committed`, an error
with the code `OUTCOME_UNKNOWN` → `Unknown`, and any other error → `Failed(error.code())`.
**`OUTCOME_UNKNOWN`** (HTTP 500, gRPC `Unknown`) is answered when the storage engine's own commit
returned an error that does not prove nothing was written, or when the write's execution stopped
unexpectedly after that commit had begun: the change may or may not have been
stored, so read the data back before you repeat the request
([wire format, "Unknown outcomes"](../../spec/wire-format.md#unknown-outcomes)). A client that loses
the connection before an answer arrives is in the same position (ADR-037).

The terminal status (`Committed`, `Failed` or `Unknown`) is recorded independently of, and before,
any attempt to deliver a response — a client that disconnects before receiving its response still
gets a correctly recorded terminal outcome server-side; only delivery, not execution truth, is
affected.

Over gRPC, a `grpc-timeout` deadline is parsed into a monotonic `Deadline` and passed into the
same per-request cancel/deadline plumbing — the writer lane remains the **sole** pre-commit
deadline enforcer. The gRPC transport-level response future never races or interrupts a commit
already past its commit point, so a committed write can never be falsely reported as
`DeadlineExceeded`.

## Known limits of cancel and deadlines

- A `PROFILE` statement that has started is not stopped by cancel or by its deadline. It keeps its
  read slot, or the single writer, until it ends: a long `PROFILE` of a write holds up every other
  write, and a shutdown waits for it.
- An index statement (`CREATE INDEX`, `DROP INDEX`) that the writer has taken up is not stopped by a
  query cancel. Its deadline or a shutdown still refuses it until its commit begins, and nothing is
  then stored.
- A write waiting in the queue is not answered when its deadline passes. The answer comes when the
  writer reaches it, and the expired write is then not applied.
- A statement is parsed on the one thread that also serves every request. While a very large one is
  parsed, no other request, health check or cancel is served. Keep statements small and pass data as
  parameters.
- Planning a statement is not stopped by cancel or by its deadline, and takes much longer for a
  large pattern with many conditions. A write, and a `PROFILE` of one, is planned while it holds the
  single writer, so every other write waits for it.

## Concurrency and bounded resources

The single writer lane is one dedicated `grax-writer` thread draining a bounded FIFO submission
queue (`max_write_queue_depth`) — never `spawn_blocking`, since a durable commit's fsync must
never run on an async runtime worker. The estimated size of a queued write's parameters and
statement text, and of a read's while it waits and runs, is charged to the memory ceiling; a request
that does not fit is refused with `ResourceLimit`. Parameters are charged at the memory they take, which for
lists of small maps is many times their size on the wire, so several such requests at once can get
`ResourceLimit`. Every read runs against its own MVCC snapshot.

Read admission has two independent bounds: `max_inflight_reads` caps **total** in-flight reads —
queued, actively executing, and those whose buffered answer has not been sent yet, together — while `max_read_concurrency` caps only **actively
executing** reads (the execution semaphore). `AdmissionGate::admit` runs, in order: acquire an
inflight-permit (`NoPermits` → `AdmissionFull`) → reserve the batch-channel-slot bytes under
`MemoryOwner::OutputChannel`. Queue-full is checked before any memory is charged; any later failure
rolls back every already-acquired piece via RAII. `min_per_query_budget` is reserved under
`MemoryOwner::Query` only when the read gets its execution permit, and is given back with it: a
waiting read and a finished result that has not been read yet hold none. The one exception is an
admin read (such as a schema listing), whose reservation stays with its result until the response is
encoded. Streamed row batches flow over a per-query bounded channel
(`batch_channel_capacity`).

All memory bounds share one `MemoryGovernor` (defined in `grax-core`, one pointer-identical
instance per database, with a fixed byte ceiling) — reads, writes, and the log writer all reserve
against the same governor, so no bound can be satisfied by double-counted or
independently-tracked budgets.

`ExecutionService` exposes live counters over that same shared state:

| Accessor | Meaning |
|---|---|
| `reserved_bytes()` | Currently-reserved bytes across the shared governor. |
| `active_reads()` | Reads currently holding an execution permit. |
| `active_writes()` | Writes currently in flight (0 or 1 — the lane is serial by construction). |
| `read_queue_depth()` | Reads admitted (holding an inflight slot) but not yet holding an execution permit, including the FIFO front waiter. |

A buffered answer that is waiting to be sent is in neither count: of these, only `reserved_bytes()`
shows it.

A client that stops reading or disconnects does not hold a read indefinitely, though reclamation
timing differs by where in the lifecycle the read is. A streamed result whose next piece the client
has not taken for `slow_client_timeout` (over HTTP/1, a quarter as long again after the socket last
took bytes) gives up its execution slot, inflight slot, memory and snapshot; one past its deadline,
cancelled or failed does so within about a second. A released gRPC stream drops what it had still to
send. Once the client makes room, it ends with its terminal message where all the server had handed
over for sending had been sent, and otherwise with no terminal message and a gRPC status saying what
ended the read: a failed read's own code and message, `DEADLINE_EXCEEDED` for a deadline,
`CANCELLED` for a cancel or for a client that only stopped taking it. It is never a complete result.
A read handle consumed directly is cancelled when its consumer leaves the row channel full for
`slow_client_timeout`; the HTTP and gRPC transports do not apply that limit to the reads they
stream. A read's buffered JSON answer keeps its inflight slot, and the charge for its own bytes,
until it is sent; an answer that does not fit the memory ceiling is refused with `ResourceLimit`.

A read cancelled **while still queued** (not yet holding an execution permit) releases its inflight
permit and channel-slot reservation immediately, and the next FIFO waiter proceeds right away; a
dropped handle on an **active** read cancels its token immediately, but the `spawn_blocking` producer
is not force-abortable — it keeps its execution permit and snapshot until it observes the cancellation
at its next checkpoint and unwinds, so that release is **eventual**, not instantaneous. Either way, no
lock and no manual ticket table are involved.

Over HTTP/2, on both ports, a connection on which every call waits for its client and the client
takes nothing of any of them for `slow_client_timeout` is closed, so that what it holds is given
back. A connection with no call stays open, and one with a call the server is still working on, or
whose request body is still arriving, is not closed for this. The client must return flow-control
credit within the limit: with a 2 MiB window, returned in halves, that is about 35 KiB/s at the
default.

Until its connection closes, a released stream still holds a task, its stream state and at most two
16 KiB pieces of its response, with the encoder's buffer of up to one message where its last message
had been sent whole. Only a streamed read is released: the single answer of a gRPC write or unary
call that is not taken, beside a call that is still served, stays held, up to the response size cap,
until the connection closes. Each connection, on either port, has at most 200 streams open, which
bounds that. A further call waits in the client until one ends, a `Cancel` among them: a program
with that many results open cancels from a second connection, or drops the streams. The answer of a
write, a plan included, is counted against the memory ceiling for as long as it is held, over either
transport, so one that is not taken can make other requests be refused with `RESOURCE_LIMIT`. Where
there is no room for it, a committed write is answered `committed`, and an `EXPLAIN` or a `PROFILE`
of a read is refused with `RESOURCE_LIMIT`.

The listeners close a connection whose socket accepts nothing for `slow_client_timeout` while there
is something to send, with every call on it. The limit is on what the socket accepts, not on what the
client reads: the socket accepts more only once the client has made room for it, which its TCP reports
in steps, and the server cannot see it reading in between. So a client must still keep up a minimum
rate of one step per `slow_client_timeout`. The only measurements are on loopback: at the default 30 s
the floor is about 3 KiB/s with a Linux client and about 55 KiB/s with a macOS client, whose steps
are larger; other networks and systems have other steps, and have not been measured. A client below
the floor is taken for one that has stopped: its connection is closed part-way through the response,
so it gets a body cut short (over HTTP) or a failed connection (over gRPC) instead of a complete
result, and retrying at the same rate ends the same way. A longer `slow_client_timeout` lowers the
floor. The server binary takes it from `server.slow_client_timeout_ms`; a program that builds its
own `ServerConfig` sets the field.

Once a listener is stopping, the limit on a blocked write becomes `slow_client_timeout` or a quarter
of the transport join deadline, whichever is less, and each listener gains a second bound, on the
quiet time of a connection, so `server.slow_client_timeout_ms` bounds that too: a
connection with no call the server is still working on, on which nothing moves for that long, is
failed (over HTTP/2, while it has calls, only what is taken of their answers counts: pings and
window updates do not). A request is a call from its head on, so one whose body is still arriving
counts; a call whose client makes no room for its response does not. The limits on releasing a read
do not change.

So the slowest client that is not cut is faster while stopping. At the defaults the bound is 7.5 s
instead of 30 s, which raises the floor above fourfold: about 12 KiB/s with a Linux client and 220
KiB/s with a macOS client, from the same loopback measurements. Over gRPC, and over HTTP/2 on the
HTTP port, the client must also return flow-control credit within the bound: with hyper's 2 MiB
window, returned in 1 MiB steps, a client below about 140 KiB/s is cut part-way.

## Lifecycle

`ExecutionService` exposes five observable states (`ServiceState`):

| State | Meaning |
|---|---|
| `Running` | Holds an active serving claim; ready to admit work. |
| `Draining` | Shutdown has begun: admission is closed while already-accepted work drains. |
| `Stopping` | Draining is complete; the ordered shutdown barriers are running. |
| `Stopped` | The clean terminal state after all shutdown barriers complete. |
| `Failed` | The failed terminal state after all shutdown barrier attempts complete. |

## Readiness

`ExecutionService::readiness()` says whether the service should be given work: `ready`, `degraded`
(ready, but the index scheduler keeps failing) or `not ready`, with every reason that holds.
`Health` carries the answer, the reasons and, for a condition that is held, the time left over HTTP
and gRPC (`spec/wire-format.md`). The service looks about once a second and logs a change it finds
as `readiness changed`, with the generation of the answer it saw and the storage engine's name
(`engine_identity`). A change that comes and goes between two looks, as a short compaction can, is
therefore not logged. In a shutdown the last such line is the one that says the service is draining.

The service polls its store about once a second. One thread of its own makes the engine calls and
a second publishes the answer, which itself calls no engine:

- **Freshness, 5 s.** A poll older than this no longer counts: a store that hangs makes the service
  not ready. A recorded store failure stays.
- **Hold, 10 s.** After an engine write stall or memory pressure clears, the service stays not ready
  until it has been seen clear for this long. That time runs only while polls take less than about
  half the freshness bound: slower ones can show a condition but not that it has gone.
- **`memory_pressure` means the engine's memory is under pressure, or that it could not be read.**
  A reading that failed starts no hold.

A passing poll does not prove that every row can be read or that the next write will succeed: one
bad block or a single bad file may go undetected. The poll sends an empty write only when there is a reason for doubt. The check does not change how the
database is closed.

Dropping a service that was not shut down can block for up to one second while a poll ends, and as
long again while a metrics sample ends, so
async callers should shut down first. After a drop during a stuck poll the database stays in use
until the poll returns.

In a service not started hosted, `maintenance` can stay among the reasons after the database is
released, where a maintenance run ended between the last answer and the release.

A program that runs the service under a log subscriber of its own: the event for a panic the server
contains is written on the thread that runs the work, so a subscriber that blocks on it holds up
that request and a shutdown that waits for it. The `grax-server` binary's log does not block: it
drops events when it is full.

## Metrics

`GET /metrics` on the HTTP listener answers with the store's figures as plain text, in the
Prometheus text format (version `0.0.4`). Like every route it has no authentication. It covers the
store and the server's process: there are no figures about queries or their latency.

A scrape returns what was last read and never calls the engine. It also takes the answer to whether
the service is ready, as `GET /health` does, for the health and readiness figures and for the index
scheduler's state, failure count and ceiling flag. The scheduler's segment and wait counters and its
failing-work figures are read at the request, as are the `store_operator_` figures. A scheduler
figure with no reading is absent. The
figures come in groups, refreshed as follows, so a value can be that old, or older while a read is
slow:

| Group | Holds | Refreshed |
|---|---|---|
| `engine` | what the engine reports, and memory | every 10 s |
| `files` | a walk of the database directory | every 60 s |
| `index` | the index catalog and job records | every 30 s, once a first scrape has asked |
| `process` | the process's memory and the open reads | every 10 s |
| `recovery` | what the open of the database reported | once, when the server starts; there is none for a database that start created, or for a service handed an open one |
| `health` | the store's health and its background-error count, from a poll about once a second | at each scrape, from the latest poll and any failure recorded since |
| `readiness` | the readiness answer, the service's state, memory pressure and the holds | at each scrape; nothing is stored |
| `log` | the server log's count of dropped records | read at each scrape; none for a service that installed no log |

One thread reads the `engine`, `files`, `index` and `process` groups. No new read starts once a
shutdown has closed admission.

- Store figures have names starting `store_`. The `# HELP` line of each says what it leaves out;
  several are estimates.
- `store_sample_age_seconds` gives the age of each group but `readiness`, whose figures are the
  answer at the scrape. The age of `recovery` is the time since the open was reported, so it only
  grows.
- The age of `health` is that of the latest poll. When that poll is more than 5 s old, `store_health_state`
  turns `unknown`, unless a failure is on record; `store_background_errors` keeps its last value.
- A series with no value is left out and listed in `store_metric_unavailable`, with the reason
  `not_sampled`, `read_failed`, `busy` (the store takes no new read now: no read slot is free, or a
  compaction is running), `timed_out` (a read of
  the group has not returned after 10 s), `unsupported_platform`, `unreadable_rows` or `row_budget`
  (one read of the index figures walks at most 100,000 rows). The two hold figures are the
  exception: for a condition that is not held they have no series and are not listed.
- `store_metric_partial` lists a series whose value leaves something uncounted.
- `store_signal_unimplemented` names the signals that are not published at all.
- Counters start again from zero when the database is opened again, except the `store_operator_`
  ones, which count since the process started, and the two `store_log_` counters, which count since
  the log was installed.
- From the start of a shutdown on, the scheduler figures are the last ones seen. Read
  `store_service_state` first.

| Metric | Meaning |
|---|---|
| `store_engine_info` | which storage engine |
| `store_compaction_pending_bytes`, `store_reclaimable_bytes_estimate` | estimates of compaction work left and of what a full compaction could free |
| `store_entries_estimate` | estimate of engine entries, not a count of nodes or edges |
| `store_live_data_bytes_estimate`, `store_live_table_bytes`, `store_held_table_bytes`, `store_stored_bytes` | sizes of the data and of the table files |
| `store_compactions_running`, `store_flushes_running` | background work running now |
| `store_keyspace_flushes_total` | flush attempts since open |
| `store_write_stopped`, `store_write_delay_rate_bytes_per_second`, `store_write_stalls_total` | writes stopped or slowed by backpressure |
| `store_level_files`, `store_level0_files_largest_keyspace`, `store_sst_count` | table file counts |
| `store_snapshots`, `store_oldest_snapshot_timestamp_seconds` | engine snapshots held |
| `store_wal_bytes`, `store_physical_bytes`, `store_disk_free_bytes` | log size, directory size, free disk space |
| `store_index_generations`, `store_index_jobs` | index generations by state, index job records by kind and status |
| `store_index_cleanup_backlog_generations`, `store_index_cleanup_backlog_entries` | failed and dropped index generations still to be removed, and their entries |
| `store_index_unreadable_rows` | index catalog rows, job records and entry counts that could not be read |
| `store_memory_class_info`, `store_memory_bound_bytes`, `store_memory_bound_reads` | each class of memory, the kind of its bound, and the bound where it has one |
| `store_memory_used_bytes`, `store_memory_sampled_high_water_bytes`, `store_memory_peak_bytes` | the use of each class that has a figure, the largest use sampled, and the exact peak of write batches since open; classes overlap, so do not add them |
| `store_memory_ceiling_bytes`, `store_memory_governed_bytes`, `store_memory_governed_peak_bytes`, `store_query_reserved_bytes`, `store_query_reserved_peak_bytes` | the memory governor's ceiling, what is reserved in it, and what it holds for queries |
| `store_memtable_active_bytes`, `store_memtable_unflushed_bytes`, `store_memtable_retained_bytes` | memtable sizes, as the engine estimates them |
| `store_process_resident_bytes`, `store_process_resident_peak_bytes` | resident memory of the whole process, on Linux only |
| `store_open_reads`, `store_open_reads_max`, `store_oldest_read_age_seconds`, `store_oldest_snapshot_age_seconds` | reads open and their limit, and the age of the oldest read and engine snapshot |
| `store_recovery_open_seconds`, `store_recovery_log_bytes_before_open` | how long the open took, and the log bytes there before it (not what was replayed) |
| `store_memory_pressure_raised` | 1 for each bound of memory pressure whose usage is at (governed) or above (the others) the database's configured share of it: governed, write buffers, cache, pinned |
| `store_log_records_dropped_total` | log records dropped because the log's queue was full or closed |
| `store_log_write_failures_total` | lines the log file did not take; 0 where the log goes to a stream |
| `store_query_extra_threads_in_use`, `store_query_splits_without_threads_total` | the extra threads statements hold now, and the statements since the start that could have been split and found too few free; only with `query.threads` above 1 |
| `store_health_state`, `store_background_errors` | 1 for the current health state, and the engine's count of background errors since open |
| `store_readiness`, `store_readiness_reason`, `store_readiness_generation` | the answer `GET /health` gives, its reasons and its generation, taken at the scrape |
| `store_service_state`, `store_memory_pressure`, `store_observed_storage_health` | the service's state, the memory pressure that can be claimed, and the health the last poll found |
| `store_readiness_hold_condition_observed`, `store_readiness_hold_remaining_seconds` | for a condition that is still held: how it was last seen and how much longer it counts; no series otherwise |
| `store_resident_over_memory_ceiling` | 1 while resident memory is above the memory ceiling; readiness does not change with it |
| `store_scheduler_state`, `store_scheduler_consecutive_failures`, `store_scheduler_backoff_at_ceiling` | the index scheduler's state, its failed ticks in a row and whether it retries at its longest interval |
| `store_scheduler_segments_started_total`, `store_scheduler_idle_waits_total` | work segments started and waits with no work |
| `store_scheduler_failing_subjects`, `store_scheduler_failures_truncated`, `store_scheduler_tick_ended_by` | failing background work by kind and error code, whether the list was cut, and what ended the last tick |
| `store_operator_started_total` | compactions and backups that took the one operation slot and got a thread, by `operation` |
| `store_operator_requests_total` | requests for a compaction or a backup by `operation` and `outcome`, each counted once, when it is answered or its run ends |
| `store_operator_last_duration_seconds` | how long the last run of each held the slot, its wait for the write lane included; no sample before one ends |
| `store_operator_in_progress` | 1 while a compaction or a backup runs |

An `outcome` is `succeeded`; `busy`, when storage was busy or a compaction gave up waiting;
`cancelled`, by a shutdown; `failed`, by any other error, a panic or a backup's time limit; or
`refused`, for a request which the service turned away (not hosted, stopping, another operation
running, no backup root, an invalid label, a label already in use). A label already in use is found
only after the backup has started, so that request also counts in `store_operator_started_total` and
sets the last duration. The `store_operator_` counters count since the process started, not since the database was opened.

## Ordered shutdown

```rust
let report: grax_server::ShutdownReport = grax_server::shutdown(service).await?;
```

Call the public `shutdown(Arc<ExecutionService>)` entry point. It takes
**no listener join and awaits no listener task** — it offloads the complete synchronous shutdown
coordinator onto `tokio::task::spawn_blocking` (**never** on the calling async task's own thread),
then returns the coordinator's terminal `ShutdownReport`; it is idempotent and single-flight (a
second concurrent call observes the same result rather than re-running the coordinator). A caller
that also owns real HTTP/gRPC listener tasks runs them on its own `tokio::spawn` tasks and awaits
them independently — this function's signature does not change to accommodate that. A host can
instead serve through `Listener` and use `shutdown_hosted` (below).

The coordinator runs, in this exact order, the nine fixed steps (`ShutdownStep::ALL`):

1. `StopListeners`
2. `CloseAdmission`
3. `CancelWork`
4. `FinishCommits`
5. `StopScheduler`
6. `DrainReaders`
7. `JoinWriter`
8. `JoinLog`
9. `ReleaseBackend`

Cancellation during shutdown is cooperative — an in-progress durable commit is allowed to finish
(consistent with the commit-truth guarantee above): `FinishCommits` blocks, with no timeout, until
every registered writer-class entry has drained. For a service from `ExecutionService::start`,
`DrainReaders` similarly drains reader registrations, with no timeout, and only after both drains
does `ReleaseBackend` release the two remaining long-lived backend shares — never forcibly
invalidating retained work, because by that point none remains to invalidate. The one exception is a readiness
poll or a metrics sample that has not returned within 30 s: the shutdown then fails at
`ReleaseBackend`, and the database stays in use until it returns. A readiness thread that panicked also fails that step,
with the database released. A hosted service differs in both steps (below).

`ShutdownReport` exposes what a caller needs: `status()` (`Stopped` or `Failed` — `ShutdownStatus`
has no other variant), `failed_step()` (the first failed step, or `None` for a clean run),
`step_outcomes()` (one outcome per step), and `barrier_steps()` (the order in which the steps'
barriers were recorded: all nine, unless the coordinator panicked again while recovering from its
own panic).

The coordinator needs a free thread of Tokio's blocking pool, which reads also use, so size the pool
above `max_read_concurrency`.

## Operator operations

A hosted service compacts its database and backs it up while it goes on serving it. Each runs on a
thread of its own, one at a time: a request while either runs is refused, not queued. An operation
goes on if its caller stops waiting. A service started with `ExecutionService::start` refuses both.
The time limits below are fixed: there is no setting for them.

### Compaction

`service.compact().await` compacts the database, and so does `POST /admin/compaction` ("HTTP"). A
run first waits for the index scheduler's running tick, the write lane and the open reads, 30
seconds together at most, and is refused as busy when that runs out. The run itself has no time
limit. While it holds the write lane new reads are refused and writes wait, `CREATE INDEX` and `DROP
INDEX` among them; a write that waits long can reach its deadline or find the queue full. A run
stops the index scheduler from starting a tick and cancels the running one, which can still finish
the step it is on while the run waits for it. From the end of that tick until the run returns, index
building and the cleanup of dropped or failed indexes stay paused.

While new reads are refused for a compaction, readiness answers `not ready` with `maintenance`. The
wait for the write lane does not count, and a backup adds no reason. A hosted service's shutdown
that finds reads refused keeps the reason.

### Backup

`service.backup("label").await`, or `POST /admin/backup` ("HTTP"), backs the database up into a new
directory of that name under the backup root. The label is 1 to 64 of the ASCII letters and digits,
`.`, `_` and `-`, with no leading dot and no `..`. Anything already there, a link included, is
refused and left as it was, and so is a request with no backup root.

The backup waits at most 30 seconds from its start for the index scheduler's running tick and the
write lane, and has one hour in all. The hour is checked between its steps, so a step under way can
take it past that, and one that runs out after the backup is published does not undo it. A backup
that reaches either limit fails as `BackupError::LimitReached`, unless its cleanup fails too.

The backup refuses no write; writes wait while it holds the write lane, and one that waits long can
reach its deadline or find the queue full. On the database's own device that is for the engine's
checkpoint; on another, or where the filesystem cannot link, for as long as every file takes to
copy. So put `storage.backup_root` on the database's device and copy the finished backup elsewhere
from there. A backup stops new ticks and cancels the running one as a compaction does, and building
and that cleanup stay paused from the end of that tick until the backup returns. Free space is
checked before anything is created, and a shortage fails the backup; the estimate is not a bound, so
a backup can still run out of space.

A cancelled backup leaves no destination. A failed one can keep a directory beside it or at the
destination; the error's source says what is known, and what is kept is removed by hand. The log
does not name it: look in the backup root for `.grax-copy-dir-*` and `.grax-destroy-*` directories
and entries you did not expect. A panic inside storage can leave a `.grax-copy-dir-*` directory
beside the destination or, after the rename, a complete destination, and neither the caller nor the
log is told of it. Remove a `.grax-copy-dir-*` or `.grax-destroy-*` directory only when no backup is
running into that root: a running backup owns such a directory.

The backup's directory is created with mode `0700`, so only the account the server runs as, and
`root`, can read the files through it. Grax sets no mode on the backup root, which you create, or on
the data files inside a backup, and a linked file is one file with the database's.

### Copying a finished backup

Copy a database only with the backup command. Copying the files of an open store by hand, or of one
that was not closed cleanly, can lose the latest commits with no error.

On the database's own device a backup shares files with the database, and a backup that has not left
its disk does not protect against losing that disk. A finished backup that has not been opened since
it was made may be copied to another disk or machine with ordinary file tools: copy the whole
directory, while nothing has the backup or the copy open. This holds for such a backup only, not for
a database in use or any other database directory. A backup that has been opened is a database like
any other.

A copy with a file missing or cut short is refused when it is opened, or holds what the backup
holds, as some files are not needed, or hold nothing the backup needs. Opening a copy does not read
all of it: damage inside a file can go unnoticed until that part is read, and the read then fails.
Check a copy before relying on it by opening a further copy made from it: opening writes to the
directory, and the copy that was opened is no longer one that may be copied this way.

### When there is no report

A request which passes the route's checks and gets no report names the reason in `refusal`
(`spec/wire-format.md`, "Operator documents"), and in Rust the call returns a `CompactionError` or a
`BackupError`. A request turned away by those checks (`403`, `413`, `415` or `400`) gets the
ordinary error response.

| `refusal` | What it says, and what to do |
|---|---|
| `already_running` | A compaction or a backup is running. Ask again when it has ended. `store_operator_in_progress` shows the ones the service started, not one started directly on the database. |
| `busy_scheduler`, `busy_writer`, `busy_reads` | Compaction only: the index scheduler's tick, a write or an open read outlasted the 30 seconds. `writer_age` and `oldest_read_age` say how old they were. Ask again when the long work has ended. |
| `write_queue_full` | Compaction only: too many writes were waiting. Ask again when fewer are. A backup which finds the queue full answers `failed` with code `BUSY`. |
| `limit_reached` | The backup reached a limit: 30 seconds for the scheduler's tick and the write lane together, or one hour in all. A backup which cannot get the lane answers this, not a `busy_*` word. Ask again when writes are lighter; if copying takes the hour, put the backup root on the database's device. |
| `cancelled` | A shutdown stopped the operation. No backup was made; a compaction had not begun its run. One stopped during its run answers with a report instead, `200` and `"end":"stopped"` over HTTP. |
| `shutting_down` | The server is stopping and started nothing. |
| `not_configured` | There is no backup root: set `storage.backup_root`. |
| `invalid_label` | The label breaks the rule above. |
| `destination_exists` | Something of that name is under the backup root already. Take another label, or remove it by hand once you know what it is. |
| `failed` | Carries a `code` and no path. After a backup, look in the backup root as under "Backup": the server logs a warning, which names no path either. |

### What is logged and counted

Each operation that ran ends with one event under the target `grax_server::operation`: `operation`
(`compaction` or `backup`), `outcome`, with the words of the metrics, and a `code` where the end has
one. The event of a backup which storage failed, stopped at a time limit or found itself busy for
is a warning; every other is information. A panic has a warning of its own before the event. The
event holds no path and no text of an error. A request refused before anything started logs none. The
counts are the `store_operator_` series under "Metrics".

## Hosted shutdown

A process that serves the database itself can ask for a bounded shutdown that ends by closing it:

```rust
use grax_server::{shutdown_hosted, ExecutionService, HostedOptions, Listener};

let service = ExecutionService::start_hosted(db, config, HostedOptions::default())?;
let http = Listener::bind_http(service.clone(), http_config).await?;
let grpc = Listener::bind_grpc(service.clone(), grpc_config).await?;
// ... serve until asked to stop ...
let outcome = shutdown_hosted(&service, Some(http), Some(grpc)).await?;
let clean = outcome.clean();
```

The service runs the same nine steps, and a later step first finishes any work an earlier one left
undone. `HostedOptions` limits the reader drain (30 s by default), the host log's close (5 s), the wait
for the listeners (30 s, one deadline for both) and the database close (`close_limits`; a close can
overrun its limit and still succeed). Commits, the scheduler and the writer thread are waited for
without limit. `adopt_host_log` hands the service the host's own log, which the log step closes; the
service has no log of its own.

A hosted shutdown also seals the database for good, on every clone, a retained one included: a new
compaction or backup is refused as cancelled and no index-building tick starts until a new open. It
cancels a compaction or a backup that is running and waits for it, without limit, before anything is
closed: a step of a compaction already in the engine finishes first, the engine's checkpoint of a
backup is not interrupted, and a backup that is already being published completes. The operations
themselves are described under "Operator operations".

If a shutdown found a compaction or a backup running, `ShutdownReport::operation_at_shutdown` gives
how long it waited from the cancellation and how the operation ended, or that it had not ended. The
wait includes a compaction's reading of figures; the time of the step that could not be interrupted
is not measured. The binary's exit watchdog never ends the process over a compaction or a backup:
its limit starts only once the shutdown has waited for the operation's thread, whether or not the
database is then closed.

`clean()` is true only if the report is `Stopped` and every listener given to the call stopped.
What a run that could not finish leaves:

- **Reads still holding the database at the drain deadline:** `DrainReaders` is `TimedOut`. If they
  still hold it at the release step, the database is not closed and
  `take_retained_database()` hands the kept handle to the caller, once.
- **A readiness poll or metrics sample still in the engine at the release step:** the database is
  not closed, as for a read that still holds it. The reader drain limit also bounds the wait for it, counted
  from when admission closed.
- **The database held elsewhere:** `release_status()` is `Refused`. Drop every other clone of the
  `Database` before shutting down.
- **Durable work unfinished** (`durable_work_settled()` is `Some(false)`): the log is not closed and
  the database is not closed. `finish_durable_work()` retries the work, but closes and releases
  nothing. `close_after_settlement()` finishes it and then closes the log and the database; it
  blocks, so call it off the async runtime. It can return `Unsettled` with nothing closed; call it
  again later.
- **A log that did not close in time:** `log_outcomes()` says so, and its closing goes on in the
  background.
- **A listener still serving at the deadline:** it is reported as `TimedOut`, and its connections
  are closed, leaving what they were working on unanswered. The listener is not waited for again.

The report's `release_status()` says whether the database closed. Whatever the service did not
release it holds until it is dropped, unless `close_after_settlement()` closes it. If the shutdown
task itself fails, the error returns both listeners; calling `shutdown` on the service then runs
the shutdown if it never started, and otherwise returns its report.

## Performance evidence

Any performance claim requires a **dedicated bench host**: shared CI or a developer machine may
validate harness *mechanics*, but neither can support a performance *claim*. The fixed contract, in full in [the performance contract](../../spec/perf-contract.md):

| ID | Workload |
|---|---|
| HF-1 | Point lookup by index, hot |
| HF-2 | 1-hop expansion, hot, moderate degree |
| HF-3 | Sustained single-writer ingest, hot, batched commits |
| HF-4 | Single small commit latency (`Immediate` fsync) |
| HF-5 | Engine memory ceiling |
| HF-6 | Larger-than-cache correctness and liveness |

A miss against any HF requires a written amendment of the contract, never a silently loosened
threshold. This document states no measured result, benchmark table, or threshold of its own.
