# Grax frontend

A pnpm workspace with one application and three packages:

- `apps/browser` (`@grax/browser`): the application. It runs the editor's statement, three at once at most, stops one
  when asked, and says how each ended; it shows rows, as they come, in a table
  or as JSON, draws the nodes and relationships among them as a graph, and shows a plan as a tree or
  as JSON. Each result is a card: its statement at the head with the buttons to download, to put it
  back in the editor, to pin, to fold and to close, under it how it ended, how many rows came and
  how long it took, and then its views. Under the editor stand `Run`, `Explain`, `Profile`, the
  Read-only switch, `Time limit`, `Parameters` and `Save`. A `PROFILE` is asked about before it is
  sent. A result can be folded or closed, and its statement put back in the editor. `Explain` and
  `Profile` send the editor's statement with that word before it, and leave the text as it is.
  A run that failed with a part of its plan shows that part under the error. It keeps 10 results,
  and no more than 150 MiB of streamed rows. Up to 5 results can be pinned, listed first and kept
  besides those 10, within the same 150 MiB; a pin is refused where it would leave no room for the
  next run.
  An ended result that has a table can be downloaded as CSV or JSON, with the rows the page kept.
  In CSV a text or column name that a spreadsheet could take for a formula gets a `'` in front.
  It has a read-only switch, a time limit for one run, a request to reload where the server speaks
  another wire version, a view of a long value in parts, a light and a dark theme, and statements to
  start from.
  The editor colours a statement, marks control characters, leaves the text as typed and has undo.
  While a statement is typed it offers the database's labels, relationship types and property keys;
  `Enter` takes one and `Escape` closes the list. A name that a statement cannot write as it stands,
  a keyword included, is not offered. Highlighting and completion are off above 100,000 characters.
  `Parameters` gives a statement typed values, which are held in the page only and never stored.
  Three drawers open beside the page. **Schema** lists those names and reads them again on
  `Refresh`. A chosen label or relationship type puts a query for it in the place of the editor's
  text, not run, which one undo takes back; a chosen property key is written at the cursor.
  **History** lists the statements sent since the page was loaded, at most 200 of them and 1 MiB of
  text, and is not stored. **Saved** lists the statements kept with `Save`, at most 200 and 1 MiB.
  Choosing a statement puts it in the editor and does not run it. **Clear local data**, in Saved,
  asks first, then deletes the saved statements, the history and whatever else is stored for this
  address and port; the database is not touched.
  **Admin**, at the foot of the rail, lies over the console, which stays as it was, a run going on
  included; a drawer's button goes back to it. **Overview** shows whether the server says it is
  ready, and why not, then figures of its work, storage, space and index builds; a figure the server
  cannot give is "Unavailable" with why, never 0. **Indexes** lists the indexes with their states,
  creates one from a label and a property, and drops one after asking; the jobs started from this
  page are read every second until they end. Read-only turns off both changes. The page sends each
  change once, and after a refusal or a lost answer says what the list holds. What an admin page
  shows is read again 10 s after the last read ended, not while the page is hidden or after 5
  minutes without input; `Refresh` reads at any time. None of it is stored.
  What is stored in the browser: saved statements, with their names and without parameter values, in
  `localStorage`, for this address and port, and beside them how labels and relationship types are to
  look (their names, the names of properties and the choices, never a value of the database); the
  theme and the Read-only choice in `sessionStorage`, for this tab. All of it can be read by anyone
  who can open that browser profile.
- `packages/language` (`@grax/language`): the editor's look, its colouring and its completion.
- `packages/graph-view` (`@grax/graph-view`): the graph of a result, its layout in a worker and its
  drawing with Sigma on WebGL 2. The page loads the drawing code only when a graph is first shown.
- `packages/wire` (`@grax/wire`): the wire format. It imports nothing else and makes no requests.
- `packages/client` (`@grax/client`): the only package that makes requests.

A finished result with a node, a relationship or a path in any cell opens on **Graph**. Each node and
relationship is drawn once. A node has the colour of its first
label and shows its name, else its id, inside, on up to three lines; the whole name shows on hover.
A relationship shows its type along its line where there is room. What a path or a relationship
names and the statement did not return is a dashed node or a line with no head, known by its id. At
most 1,000 nodes and 3,000 relationships are drawn, and a note says how many of how many. At most
three drawings are kept at once; one scrolled away is drawn again as it was left.

A wheel zooms the drawing about the pointer, and a scroll of the page that began outside it goes on
over it. A drag moves it, with one finger too; two fingers scroll the page. The box at the lower
right zooms in, zooms out, fits, resets, and fills the window. **Fit to view** is off while the whole graph is
in view. On the focused drawing `+`, `-` and `0` do the first three, the arrows move it, `Enter` and
`Shift+Enter` step through the nodes, and `Escape` gives up the choice.

**Fill the window** gives the drawing, with its panel, the whole window of the page (not the whole
screen), under one line with the statement and how it ended. The rest of the page takes no focus
until **Leave the full window** or `Escape` brings the drawing back; a new run does so too.

A node can be dragged to another place, by mouse, pen or finger, and it keeps that place for as long
as the result's card; `Escape` during the drag puts it back. With a node chosen, `Alt` and an arrow
move it a step, `Shift` with them a longer one; on the focused drawing the browser does not take
`Alt+Left` or `Alt+Right` for back and forward.

**Reset the drawing** puts the nodes back where the layout had them, shows all that was hidden, gives
up the choice and fits the view; it asks nothing.

A right click, a long press, the Menu key or `Shift+F10` opens a menu for a node, a relationship or
the drawing: hide it, hide the neighbours that hang on it alone, show only it and its neighbours,
centre it, copy its id or its properties as JSON, show all again, fit, or fill the window. `Delete` hides the chosen
one. Hiding changes the drawing alone, never the database, the table, the JSON view or a download;
what is hidden is counted beside the drawing, with **Show all**, and lasts as long as the result's card.

A label's chip, beside the drawing or above it, opens a small panel: which property stands in its
nodes (a node without it shows its id), their colour and their size. A relationship type's chip does
the same for the text on its lines, their colour and their thickness. A choice holds for that label
or type in every drawing, and a label's colour in the Schema drawer too, until **Back to standard**.

Beside a drawing on a wide card, or behind **Details** on a narrow one, a panel counts the nodes by
label and the relationships by type, or shows the labels, id and properties of the node or
relationship that was chosen by a press. Text from the database is only ever text: controls are shown
as their escapes, and long values are cut, with a way to the whole.

A label has one colour in the whole page: the Schema list, the drawing and the panel read the same
table. A label gets its colour when the page first meets it, as a rule in the order the database
lists the labels; a result drawn before that list has arrived gives its own order, and then a reload
may colour its labels differently. Colours repeat when there are more than six.

`test-page/` is a minimal page that runs a statement through the client. Of a streamed result the client
keeps at most 10,000 rows and 50 MiB of header and row records, and says that it cut the result; of a
result that came in one document it keeps at most 10,000 rows and says how many it dropped. A cut
breaks off the request and asks the server, once, to cancel the statement; the server need not. It says of each
run whether the statement is complete, cut, committed, stopped, past its deadline, failed, or
*unknown*: it may or may not have taken effect.
A run has two promises: `done` says how it ended, and `released` that nothing of it is outstanding
any more. `close()` settles `done` at once; `released` waits until the request is gone, or the client
is closed.
At most three runs of a tab are not released, over all its clients: `start` refuses a fourth with
`RunRefused` (reason `too-many-runs`) and sends nothing. `close()` alone does not make room;
`released` does.
`released` also says when that cancel request was answered in another wire version.
A run's `stop()` asks the server to cancel the statement and waits up to 2 s for its answer to say how
it ended; after that the run is `stopped`, or *unknown* if it could write. The page's Stop button calls
it. Neither server lets the page be framed.
Every run sends the server a deadline. A read is sent 300,000 ms, and `start` takes none for it. A
run that may write sends `deadlineMs`, a whole number of milliseconds from 20,000 to 300,000, or
20,000 if none is given; `start` refuses any other value. The server may cut either shorter. If no
whole answer has come 5 s after the deadline sent, the run ends with the failure `overdue`: the page's
side has given up and sends no cancel. A read so ended has `failed`; a run that may write is
*unknown*, since the statement may have run. An end that came before stands, and a cancel that Stop
had sent keeps its own second.
The page's `Deadline (ms)` field sets `deadlineMs`; left empty, none is given.
Its Run button runs one statement at a time; `Start alongside` starts another beside it and says only
how that one ended. It writes values in its own spelling: only strings and names are in quotes, and
bytes are in hex.

## Setup

Use the Node version in `.node-version` and the pnpm version in `package.json`. Install from this
folder:

```sh
pnpm install --frozen-lockfile --ignore-scripts
```

## Development server

```sh
pnpm exec vite                                   # the application
pnpm exec vite --config vite.harness.config.ts   # the test page
```

Both need a database server. From the repository root, with a folder for a scratch database (the first
argument is the database folder, whatever it is):

```sh
cargo run -p grax-server --example serve -- <folder> 127.0.0.1:8080
```

Each serves on `http://127.0.0.1:5173` and forwards to a database server on `127.0.0.1:8080`, for
requests of its own page only: `GET /health`, `GET /schema`, `GET /metrics`, `GET
/index-jobs/<number>`, `GET`, `POST` and `DELETE /indexes`, `POST /query` and `POST /query/cancel`.
That check is development and test tooling: a local program can forge the headers it reads, and it
does not protect the database server's own port.

The database server has no authentication. It refuses a request with an `Origin` header or one not
addressed to an IP address or `localhost`, and over HTTP a method other than `GET` or `HEAD` without
`Content-Type: application/json` ([request headers](../spec/wire-format.md#request-headers)), so a web
page cannot change anything or read an answer. Any program that can connect can. Do not run it with
data you cannot lose.

## Gate

```sh
pnpm gate --full-size      # every stage, in order; holds a benchmark, see below
pnpm gate --only lint      # one stage; not a gate result
pnpm gate --only browser --without-full-size
```

A whole run that passes writes `target/frontend/gate-summary.json`: the commit and each stage's
count and time. It starts and ends only with every change outside `frontend/` committed or set
aside.

`browser` builds the database server from this checkout (minutes and gigabytes the first time, in
`target/frontend/cargo/`), runs a copy of it on databases made for the run, and deletes both afterwards. The copy is
in a `grax-browser-test-server-*` folder under the system's temporary folder, and each database in a
`grax-browser-test-db-*` folder there; a run that is killed or ends abruptly can leave them. It
needs `cargo` and `lsof`, and refuses uncommitted changes to the Rust files: if you change those and
`frontend/` together, commit the Rust part before running it.

Another browser test reads past the 50 MiB limit of the client; it times nothing and runs with the
rest. One browser test reads a 50 MiB answer and holds the page to limits of time, so it is a benchmark: run it
only when it has been allowed, on an idle machine. Nothing runs it unasked: a plain `pnpm gate` fails at
once, the browser stage takes `--full-size` or `--without-full-size`, and the test itself fails unless
`GRAX_FULL_SIZE_BENCHMARK=1` is set. It writes its figures to `target/frontend/test-results/stream-full.json`,
whose `state` is `asserted` when every assertion of the case held, else `failed` or `incomplete`; whether the
test passed is the runner's verdict, not the file's. After a run with `--full-size` the stage reads the
file and fails unless it is of that run, is of the full case, and is within both limits.

The test page is a harness that the browser tests drive; it is not shipped.
`build` builds both, the application to `target/frontend/dist` and the test page to
`target/frontend/harness/dist`, checks what each emits, and writes one id beside both; `browser`
refuses builds of two runs. `size` and `licences` read the application. The browser tests write
screenshots of the application to `target/frontend/screenshots/`.

The `size` and `browser` stages need the headless browser, installed once with
`pnpm exec playwright install --only-shell chromium` (a download).

`fixtures` decodes the server's wire fixtures in `crates/grax-wire/fixtures/v3/`; every case
must be handled.

Stages so far: install, format, lint, types, unit, fixtures, build, size, licences, browser. Install and licences ask the
public npm registry about every locked package, so they need the network. `install` takes a Linux
machine to have glibc: on one with musl it fails. The build holds the
notices of what it ships in `THIRD-PARTY-NOTICES.txt`; `size` and `licences` read the last build. `build`
also refuses inline code, `eval`, telemetry calls and external references in what it emits; the one
exception to inline code is `react-dom`'s probe `setAttribute('oninput', 'return;')`. `size`
loads the built page from a server on 127.0.0.1 that sends the database server's page headers, allows
requests for built files and one `GET /schema` for each load of the page, which that server answers
itself and which is not counted in the size (the page must set `data-ready` on its root element when
its first work is done), fails on any policy violation (in workers too), and limits what was loaded to
1,048,576 bytes gzipped. Built and test output goes to `target/frontend/` in the repository root. The gate compares
the repository and the linked build folder before and after a run: a file that is new or changed there,
outside `target/frontend/` and installed packages, fails it. It does not look elsewhere on the machine,
such as the system's temporary folder, where the browser tests make their database.
