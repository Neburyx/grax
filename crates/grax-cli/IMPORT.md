# Importing CSV files

`grax import` makes a new Grax database from CSV files. The files have the header format of
`neo4j-admin database import`. It only makes new databases: it does not add to one that exists.

Grax is pre-release software. Keep your CSV files, so that you can make the database again.

It runs on Linux and macOS. Build the `grax` program as described in the
[README](../../README.md#quick-start):

```sh
cargo build --release -p grax-cli
```

The program is `target/release/grax`. The commands below expect it on your `PATH`.

## A first import

Make these four files in an empty folder.

`titles.csv`:

```csv
tconst:ID,title,year:int
tt0133093,The Matrix,1999
tt0111257,Speed,1994
```

`people_header.csv`:

```csv
personId:ID,name,born:int
```

`people.csv`:

```csv
nm0000206,Keanu Reeves,1964
nm0005251,Carrie-Anne Moss,1967
```

`acted_in.csv`:

```csv
:START_ID,:END_ID,role
nm0000206,tt0133093,Neo
nm0005251,tt0133093,Trinity
nm0000206,tt0111257,Jack Traven
```

Import them into a database named `movies`:

```sh
grax import movies \
    --nodes=Title=titles.csv \
    --nodes=Person:Human=people_header.csv,people.csv \
    --relationships=ACTED_IN=acted_in.csv \
    --index ':Title(tconst)'
```

Every node from `titles.csv` gets the label `Title`, every person the labels `Person` and `Human`,
and every relationship the type `ACTED_IN`. The command prints each step as it begins, and at the
end what it made. Then ask the database who acted in a film:

```sh
grax open movies -c "MATCH (p:Person)-[r:ACTED_IN]->(t:Title {tconst: 'tt0133093'}) RETURN p.name, r.role"
```

The answer holds these two rows:

```text
p.name             | r.role
"Keanu Reeves"     | "Neo"
"Carrie-Anne Moss" | "Trinity"
```

To serve the database over HTTP and gRPC instead, give its path to `grax-server`, for example in
`GRAX_DATABASE_PATH`. Read [its page](../grax-server/README.md) first: it has no
authentication yet.

## The files

Each `--nodes` or `--relationships` option names one group of files, separated by commas. The
first file of a group starts with the header line; the files after it hold rows only. A group may
be a single file that holds both.

The header says what each column is:

| Header | In | What the column holds |
|---|---|---|
| `name:ID` | node files | The node's id, also stored as the property `name` |
| `:ID` | node files | The node's id, not stored |
| `:LABEL` | node files | Labels, more than one separated by `;` |
| `:START_ID`, `:END_ID` | relationship files | The ids of the two ends |
| `:TYPE` | relationship files | The relationship type |
| `name` or `name:type` | both | A property; without a type it is a string |
| `name:type[]` | both | A list, its elements separated by `;` |
| `:IGNORE` | both | Nothing: the column is skipped |

The types are `string`, `char`, `byte`, `short`, `int`, `long`, `float`, `double` and `boolean`.
`float` and `double` are both 64-bit, and a `boolean` is `true` or `false`. Dates, times, points
and vectors are not supported: import such a column as `string`.

Ids are text and must be unique. To use the same id for different kinds of node, give each kind an
id space: `:ID(Person)` in the node header, and `:START_ID(Person)` or `:END_ID(Person)` where a
relationship refers to it.

An empty field means that the row has no such property. In a string column, `""` is an empty
string; in other columns it is refused.

Labels given in the option are added to those of the `:LABEL` column. A type given in the option
is used where the `:TYPE` column is empty or absent. Labels, types and property names must be
names a query can write: no spaces, and no reserved words such as `order`.

A row that is wrong ends the import, with the file and the line in the message. Nothing is left
behind, so correct the file and run the command again. Two kinds of row can be
[left out instead](#rows-that-are-left-out).

Some things that `neo4j-admin` accepts are refused:

- A line break inside a field, quoted or not.
- A blank line.
- An empty id, and an empty element in a list or in `:LABEL`.
- A quote inside a field that does not start with one, and text after a closing quote.
- Header options in braces.

Spaces around a value are kept. A line may be up to 8 MiB long, a header line and one node or
relationship up to 1 MiB, and an id up to 4 KiB.

## Options

```text
grax import <new-db> --nodes[=Label:Label]=<file>,... [options]
```

| Option | Meaning | Default |
|---|---|---|
| `--nodes[=L1:L2]=files` | A group of node files. At least one is needed | |
| `--relationships[=TYPE]=files` | A group of relationship files | |
| `--index ':Label(property)'` | An index to build; may be given up to 1,000 times | none |
| `--delimiter c` | The mark between fields | `,` |
| `--array-delimiter c` | The mark between the elements of a list | `;` |
| `--quote c` | The quote | `"` |
| `--threads n` | The threads to use | one for each core |
| `--memory n` | The memory to use, in bytes or with `K`, `M` or `G` | half of the machine's |
| `--temp folder` | Where the sort files go | inside the work folder |
| `--no-space-check` | Go on where the estimate says there is no room | |
| `--skip-bad-relationships` | Leave out relationships with an end that no node has | |
| `--skip-duplicate-nodes` | Leave out nodes whose id an earlier node has | |
| `--bad-tolerance n` | The most rows that may be left out, up to 10,000,000 | 1,000 |
| `--report-file path` | Where the rows that are left out are listed | `<new-db>.import-report` |

A mark is one ASCII character; write `\t` for a tab. The three marks must differ, and none may
be a line break. A value that begins with `--` must be joined
to its option with `=`.

A file whose name holds a comma cannot be given: rename it. In `--nodes` and `--relationships`,
the text before the first `=` of the value is read as labels or a type. For a file whose name
holds `=` and that has none, put an empty one in front: `--nodes==a=b.csv`.

The command starts by printing the most threads it will use and the memory it has chosen. **In a
container, give `--memory`**: the default is read from the machine and its control group, and can be
more than the container may use.

## Rows that are left out

Without one of the two `--skip-` options, the import stops at ids given twice or at ends that no
node has, and names the first twenty. A row that cannot be read, or holds a wrong value, always
stops it.

`--skip-duplicate-nodes` keeps the first node with an id, in the order the files are given, and
leaves out the others; relationships that name the id go to the first. The node files are then
read twice, so each has to be a regular file, not a pipe. Do not change the files while they are
imported. `--skip-bad-relationships` leaves out
each relationship with a start or an end that no node has. The rest of the database is what the
files without those rows would give, but for one thing: a label, relationship type or property
name that only left-out relationships have stays in the database.

Both kinds count towards `--bad-tolerance`, one for each row. Up to it, the command says how many
rows it left out and ends with status `0`. With more, the import fails with status `1`. The report
then holds the first of the rows, up to the tolerance and twenty more, and stays, unlike everything
else the import made. Where the duplicate nodes alone are more than the tolerance, the import
stops before it reads the relationships, and the report lists only nodes.

The report has one line for each row it lists, the node rows first, both in the order of the files. The
fields are separated by tabs:

```text
file  line  duplicate-node  space  id  first-file  first-line
file  line  missing-start   space  id
file  line  missing-end     space  id
file  line  missing-both    start-space  start-id  end-space  end-id
```

The space is empty for ids without one. A tab, a line break and a backslash in a field are written
as `\t`, `\n`, `\r` and `\\`.

The import does not write over a report. Once the report is complete it stays, also when the
import then fails or is cancelled: move or delete it before the next run.

## Disk space

The database, the work files and the sort files all need room, and the sort files are large. With
`--temp` the sort files can go to another volume.

Before the steps that write much, the command estimates what the step needs. Where the volume does
not have it, the first checks warn and the later ones stop. It is an estimate and can be wrong in
either direction. `--no-space-check` turns the refusal off. A volume that fills up then ends the
import with an error.

## When an import stops

While it runs, an import keeps its work in `<new-db>.import-tmp`, next to the new database. With
`--temp`, it also makes `<database name>.import-sorts` in that folder, and removes it before the
database is published.

- **An error, or Ctrl-C once:** the import removes what it made. If it could not remove something,
  it says what.
- **Ctrl-C twice:** it stops at once and names what it leaves.
- **The process is killed, or the machine stops:** the database folder, the work folder and the
  sort folder stay. A database that was not finished does not open.

Before you delete anything, make sure that no other import is using the same database name or the
same `--temp` folder. If `grax open` opens the database, it is complete: keep it, and delete only
the work and sort folders. Delete the database only if `grax open` says that it was not finished,
`migration required: no on-disk schema found`, or says `not a Grax column-family store` of a folder
with no file named `CURRENT`, which a kill in the first moment of an import leaves. A failure for
another reason, such as the database being in use or the limit on open files, says nothing about it.

The command ends with status `0` when the database is complete, and `130` after a second Ctrl-C.
Status `1` usually means that there is no database, but not where the message says that the
database is complete: then it is.

## Open files

Grax keeps all the table files of a database open. `grax import`, `grax open` and `grax-server`
raise the soft limit on open files as far as the system allows. Where that is still too low, the
import says so before it starts. If a large database does not open, raise the hard limit
(`ulimit -n`, or the setting of your service manager) and try again.
