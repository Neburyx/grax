"""What a run's input writes, read from the driver's `denominators` report of the run.

The report works out the puts from the input, by the driver's mapping of the product's writes: none
of them is observed. It is read whole and held to the writer's shape: a line it does not write, a
line missing or counts that do not follow from the cell refuse it. The report names no record, so
the file's name ties it to one; the cell's commits, path and base, and on RocksDB the record's
flushes, are all that can check that.
"""

from __future__ import annotations

import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass

import write_hypothesis as hyp
from write_records import Refused, Run

# Every family of a dump. The last is one that redb's store does not have.
FAMILIES = (
    "meta", "nodes", "edges", "label_fwd", "label_rev", "reltype_fwd", "reltype_rev",
    "propkey_fwd", "propkey_rev", "out_adj", "in_adj", "out_pair", "label_index", "degree",
    "stat_label_count", "stat_reltype_count", "self_loop_degree", "index_by_definition",
    "index_catalog", "prop_index", "index_next_generation", "stat_index_entry_count",
    "stat_index_distinct_count", "index_jobs", "stat_index_value_count",
)
# Put once for each edge, each key once.
PER_EDGE = ("edges", "out_adj", "in_adj", "out_pair")
# Written by every run of edges; `self_loop_degree` only by one with a loop.
WRITTEN = (*PER_EDGE, "degree", "stat_reltype_count", "meta")
# The counters of `meta` that each edge puts, by arm; `commit_seq` is put once a commit.
EDGE_COUNTERS = {
    "redb": ("next_edge_id", "stat_edge_count"),
    "rocksdb": ("next_edge_id", "stat_edge_count", "stat_edges_created"),
}
COMMIT_SEQ = "commit_seq"
META_VALUE_BYTES = 8
# The inputs' nodes: one for so many edges of the input's stream, and two at least.
MEAN_DEGREE = {"tuning": 8, "holdout": 20}
RELATION_TYPES = 8
PROPERTY_KEYS = ("weight", "category", "ordering", "characters")
# The bytes of an edge's properties in its stored record, fewest and most.
PROPERTY_BYTES = {"one_property": (3, 4), "three_property": (29, 43)}
# Key and value bytes of one row, where every row of a family is as wide as every other.
WIDTHS = {
    "out_adj": (20, 8), "in_adj": (20, 8), "out_pair": (28, 0), "degree": (13, 8),
    "self_loop_degree": (12, 8), "stat_reltype_count": (4, 8),
}
COUNTERS = ("degree", "self_loop_degree", "stat_reltype_count")
# The rows of `meta`, whose values are all of 8 bytes but the uuid's and the engine's name.
META_KEYS = (
    "commit_seq", "next_edge_id", "next_index_id", "next_index_job_id", "next_label_id",
    "next_node_id", "next_propkey_id", "next_reltype_id", "stat_edge_count", "stat_node_count",
    "uuid", "storage_engine", "schema_version",
)
META_OWN_KEY = {"redb": "stat_max_degree_upper_bound", "rocksdb": "stat_edges_created"}
OPEN_RECORD = (1, len("schema_version"), META_VALUE_BYTES)

_N = r"(0|[1-9][0-9]{0,19})"
_SIZE = rf"rows {_N} key_bytes {_N} value_bytes {_N}"
_LINES = {
    "run": re.compile(rf"derived (\w+) run write_paths ([\w,]*) commits {_N}"),
    "note": re.compile(
        r"derived (\w+) run commit keys and puts are worked out from the input and none is "
        r"observed; a flush observed is of the whole run, not of a write path"
    ),
    "rows": re.compile(rf"(derived|observed) (\w+) (\w+) (base|end) {_SIZE}"),
    "open": re.compile(rf"derived (rocksdb) meta open_record {_SIZE}"),
    "redb": re.compile(r"(redb) run: no operation is observed, only the rows left"),
    "family": re.compile(
        rf"derived (\w+) (\w+) run keys {_N} key_bytes {_N} value_bytes {_N} commit_keys {_N} "
        rf"puts {_N} put_key_bytes {_N} put_value_bytes {_N} overwrites {_N}"
    ),
    "puts": re.compile(
        rf"derived (\w+) (\w+) puts write_path (\w+) puts {_N} key_bytes {_N} value_bytes {_N}"
    ),
    "flushed": re.compile(
        rf"observed (rocksdb) (\w+) run flushed entries {_N} key_bytes {_N} value_bytes {_N} "
        rf"tables {_N} \((?:bytes held|entries held within bounds, bytes not held)\)"
    ),
}


@dataclass(frozen=True)
class Written:
    # `{family: (puts, their key plus value bytes, the keys each commit wrote, summed)}`.
    families: dict

    @property
    def bytes(self) -> int:
        """The encoded bytes of every put of the run, as this arm encodes them."""
        return sum(size for _, size, _ in self.families.values())


def _observed(run: Run) -> dict:
    """`{family: (entries, key bytes, value bytes, tables)}` of every flush the record holds."""
    names, rows, jobs = hyp.stated_flushes(run.engine_records, run.engine_log_sha256)
    hyp.summed_flushes(names, rows, jobs)
    found = defaultdict(lambda: (0, 0, 0, 0))
    for row in rows:
        entries = row["entries"]
        of_row = (
            entries,
            row["raw_key_bytes"] - entries * hyp.ENGINE_KEY_BYTES,
            row["raw_value_bytes"],
            row["tables"],
        )
        found[row["family"]] = tuple(map(sum, zip(found[row["family"]], of_row)))
    return dict(found)


def _parsed(text: str, arm: str) -> dict:
    """The report's lines by kind and by what each is of, each once and of the run's arm."""
    found = {kind: {} for kind in _LINES}
    if not text.endswith("\n"):
        raise Refused("the report is not whole")
    for line in text[:-1].split("\n"):
        for kind, form in _LINES.items():
            if match := form.fullmatch(line):
                break
        else:
            raise Refused(f"a line that the driver does not write: {line!r}")
        groups = match.groups()
        if kind == "rows":
            of, values, stated = groups[2:4] + groups[:1], groups[4:], groups[1]
        elif kind == "puts":
            of, values, stated = groups[1:3], groups[3:], groups[0]
        elif kind in ("family", "flushed"):
            of, values, stated = groups[1], groups[2:], groups[0]
        else:
            of, values, stated = kind, groups[1:], groups[0]
        if stated != arm:
            raise Refused(f"not a report of a {arm} run")
        if of in found[kind]:
            raise Refused(f"a line is stated twice: {line!r}")
        found[kind][of] = tuple(int(v) if v.isdigit() else v for v in values)
        if any(type(v) is int and v >= 2**64 for v in found[kind][of]):
            raise Refused(f"a number beyond 64 bits: {line!r}")
    return found


def _nodes(run: Run) -> int:
    source = json.loads(run.stated_cell)["input"]
    edges, degree = source.get("edges"), MEAN_DEGREE.get(source.get("profile"))
    if degree is None or type(edges) is not int or edges < run.cell.end:
        raise Refused("an input whose nodes are not known")
    return max(2, math.ceil(edges / degree))


def _record_bytes(run: Run, nodes: int) -> tuple[int, int]:
    """The fewest and most bytes of one edge's record: its ends, type and number of properties, of
    seven bits to a byte, and its properties."""
    fewest, most = PROPERTY_BYTES[run.cell.payload]
    end = math.ceil(max((nodes - 1).bit_length(), 1) / 7)
    return 4 + fewest, 2 * end + 2 + most


def _most(family: str, edges: int, nodes: int) -> int:
    """The most rows of a counter family once `edges` edges are in."""
    if family == "degree":
        return min(2 * edges, 2 * RELATION_TYPES * nodes)
    if family == "self_loop_degree":
        return min(edges, RELATION_TYPES * nodes)
    return min(edges, RELATION_TYPES)


def _fixed_rows(arm: str, nodes: int) -> dict:
    """`{family: (rows, key bytes, value bytes)}` of the families that the edges do not add to,
    but `meta`: nodes with neither label nor property, the names of the types and of the property
    keys, and nothing else."""
    types = sum(len(f"relation-{i}") for i in range(RELATION_TYPES)), 4 * RELATION_TYPES
    keys = sum(map(len, PROPERTY_KEYS)), 4 * len(PROPERTY_KEYS)
    meta_keys = (*META_KEYS, META_OWN_KEY[arm])
    meta_values = META_VALUE_BYTES * (len(meta_keys) - 2) + 16 + len(arm)
    fixed = dict.fromkeys(FAMILIES, (0, 0, 0))
    fixed |= {
        "meta": (len(meta_keys), sum(map(len, meta_keys)), meta_values),
        "nodes": (nodes, 8 * nodes, 2 * nodes),
        "reltype_fwd": (RELATION_TYPES, *types),
        "reltype_rev": (RELATION_TYPES, *types[::-1]),
        "propkey_fwd": (len(PROPERTY_KEYS), *keys),
        "propkey_rev": (len(PROPERTY_KEYS), *keys[::-1]),
    }
    for family in ("edges", *WIDTHS):
        del fixed[family]
    return fixed


def _rows_held(rows: dict, run: Run, arm: str, nodes: int) -> dict:
    """What the run added to each family, as `(rows, key bytes, value bytes)`, from the rows of
    both stores, each of which is held to what the input can have made."""
    families = FAMILIES if arm == hyp.ROCKSDB else FAMILIES[:-1]
    whole = {
        (family, point, kind)
        for family in families
        for point in ("base", "end")
        for kind in ("derived", "observed")
    }
    if set(rows) != whole:
        raise Refused("not every family's rows at the base and the end")
    if any(rows[f, p, "derived"] != rows[f, p, "observed"] for f, p, _ in whole):
        raise Refused("rows observed that are not the derived ones")
    fixed = _fixed_rows(arm, nodes)
    fewest, most = _record_bytes(run, nodes)
    for point, edges in (("base", run.cell.base), ("end", run.cell.end)):
        for family in families:
            count, key_bytes, value_bytes = size = rows[family, point, "derived"]
            if family == "edges":
                held = (count, key_bytes) == (edges, 8 * edges)
                held = held and fewest * count <= value_bytes <= most * count
            elif family in WIDTHS:
                key, value = WIDTHS[family]
                held = (key_bytes, value_bytes) == (key * count, value * count)
                if family in PER_EDGE:
                    held = held and count == edges
                else:
                    held = held and count <= _most(family, edges, nodes)
            else:
                held = size == fixed[family]
            if not held:
                raise Refused(f"the rows of {family} at the {point} are not what the input makes")
    added = {
        family: tuple(
            end - base
            for base, end in zip(rows[family, "base", "derived"], rows[family, "end", "derived"])
        )
        for family in families
    }
    if any(value < 0 for size in added.values() for value in size):
        raise Refused("rows that the input takes away")
    low, high = fewest * run.cell.edges, most * run.cell.edges
    if not low <= added["edges"][2] <= high:
        raise Refused("the rows of edges added are not what the input makes")
    return added


def _meta_holds(line, edges: int, commits: int, arm: str) -> bool:
    keys, key_bytes, value_bytes, commit_keys, puts, put_key, put_value, _ = line
    counters = EDGE_COUNTERS[arm]
    count = len(counters) + 1
    names = len(COMMIT_SEQ), sum(map(len, counters))
    return (keys, key_bytes, value_bytes, commit_keys, puts, put_key, put_value) == (
        count,
        sum(names),
        META_VALUE_BYTES * count,
        commits * count,
        commits + edges * len(counters),
        commits * names[0] + edges * names[1],
        META_VALUE_BYTES * (commits + edges * len(counters)),
    )


def _family_holds(family: str, line, run: Run, commits: int, arm: str, nodes: int) -> bool:
    keys, key_bytes, value_bytes, commit_keys, puts, put_key, put_value, overwrites = line
    edges, ordinary = run.cell.edges, run.cell.write_path == "ordinary"
    if overwrites != max(puts - keys, 0) or not 0 < keys <= commit_keys <= puts:
        return False
    if family == "meta":
        return _meta_holds(line, edges, commits, arm)
    if family == "edges":
        return (keys, commit_keys, puts, key_bytes, put_key, put_value) == (
            edges, edges, edges, 8 * edges, key_bytes, value_bytes
        )
    key, value = WIDTHS[family]
    widths = (key * keys, value * keys, key * puts, value * puts)
    if (key_bytes, value_bytes, put_key, put_value) != widths:
        return False
    if family in PER_EDGE:
        return (keys, commit_keys, puts) == (edges, edges, edges)
    # A commit writes no more keys than its edges have, nor than the run writes.
    each, least = {"degree": (2, 2), "stat_reltype_count": (1, 1), "self_loop_degree": (1, 0)}[
        family
    ]
    full, rest = divmod(edges, run.cell.edges_per_commit)
    most = full * min(each * run.cell.edges_per_commit, keys) + min(each * rest, keys)
    if keys > _most(family, run.cell.end, nodes) or not least * commits <= commit_keys <= most:
        return False
    if family == "self_loop_degree":
        # The ingest path puts a key once a commit, and a commit of one edge has one at most.
        once = not ordinary or run.cell.edges_per_commit == 1
        return puts <= edges and (not once or puts == commit_keys)
    return puts == (each * edges if ordinary else commit_keys)


def _flushes_held(families: dict, flushed: dict) -> None:
    """The driver's own check of the flushes against the rows written and the open's record, which
    `meta` holds beside them. A family flushed once, `meta` once more for that record, holds each
    written key once; one flushed more often, no more often than it was written."""
    if unknown := sorted(set(flushed) - set(FAMILIES)):
        raise Refused(f"{unknown[0]} was flushed and is no family of the input")
    for family in FAMILIES:
        line = families.get(family, (0, 0, 0, 0))
        size, often, once = line[:3], line[3], 1
        if family == "meta":
            size = tuple(map(sum, zip(size, OPEN_RECORD)))
            often, once = often + OPEN_RECORD[0], once + OPEN_RECORD[0]
        if family not in flushed:
            held = size[0] == 0
        else:
            entries, key_bytes, value_bytes, tables = flushed[family]
            if tables == once:
                held = size[0] > 0 and (entries, key_bytes, value_bytes) == size
            else:
                held = 0 < size[0] <= entries <= often
        if not held:
            raise Refused(f"the flushes of {family} are not of the rows written")


def read(text: str, run: Run) -> Written:
    """What one run wrote, or a refusal of the report as not being of the run."""
    arm = run.engine
    found = _parsed(text, arm)
    commits = math.ceil(run.cell.edges / run.cell.edges_per_commit)
    if found["run"].get("run") != (run.cell.write_path, commits):
        raise Refused("not the write path and commits of the run's cell")
    redb = arm != hyp.ROCKSDB
    stated = ("note" in found["note"], bool(found["redb"]), bool(found["open"]))
    if stated != (True, redb, not redb):
        raise Refused("the report is not whole")
    if not redb and found["open"]["open"] != OPEN_RECORD:
        raise Refused("not the record that an open writes")
    nodes = _nodes(run)
    added = _rows_held(found["rows"], run, arm, nodes)
    families, puts = found["family"], found["puts"]
    if not set(WRITTEN) <= set(families) <= {*WRITTEN, "self_loop_degree"}:
        raise Refused("not the families that a run of edges writes")
    if set(puts) != {(family, run.cell.write_path) for family in families}:
        raise Refused("not the puts of each family on the cell's write path")
    for family, line in families.items():
        if puts[family, run.cell.write_path] != line[4:7]:
            raise Refused(f"the puts of {family} by write path are not those of the run")
        if not _family_holds(family, line, run, commits, arm, nodes):
            raise Refused(f"the counts of {family} do not follow from the run's cell")
    for family, (count, key_bytes, value_bytes) in added.items():
        line = families.get(family)
        if family in ("edges", *PER_EDGE):
            held = line is not None and line[:3] == (count, key_bytes, value_bytes)
        elif family in COUNTERS:
            # Every row the run added was written, and no key but of a row left at the end.
            end = found["rows"][family, "end", "derived"][0]
            held = count <= (line[0] if line else 0) <= end
        else:
            held = count == 0
        if not held:
            raise Refused(f"the keys of {family} are not the rows the run added")
    if found["flushed"] != ({} if redb else _observed(run)):
        raise Refused("the flushes it observed are not the record's")
    if not redb:
        _flushes_held(families, found["flushed"])
    written = {f: (line[4], line[5] + line[6], line[3]) for f, line in families.items()}
    for family in hyp.FAMILIES:
        written.setdefault(family, (0, 0, 0))
    return Written(written)
