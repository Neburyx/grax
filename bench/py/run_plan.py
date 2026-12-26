"""The run plan: which runs a set holds, on which machine and in which order.

A plan is one JSON object with exactly these fields:

    {"profile": "tuning" | "holdout" | "gated",
     "cells": ["<cell name>", ...],
     "machines": {"<machine>": {"first_arm": "rocksdb" | "redb"}, ...},
     "runs": [{"machine": ..., "cell": ..., "engine": ..., "repetition": ...}, ...]}

A cell name stands for one case with one warm state. `runs` is in the order each machine runs them, and `repetition`
counts from 0. A cell, engine and repetition appear once, on whichever machine."""

import json
import re

PROFILES = ("tuning", "holdout", "gated")
ENGINES = ("rocksdb", "redb")
# Three runs of a case at most.
CASE_RUNS = 3
# Cell and machine names become parts of file names and of attempt identifiers.
NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*")


class Invalid(ValueError):
    pass


def require(holds, reason):
    if not holds:
        raise Invalid(f"the run plan {reason}")


def exact(found, keys, what):
    require(isinstance(found, dict), f"has a {what} that is not an object")
    require(not keys - found.keys(), f"lacks {sorted(keys - found.keys())} in a {what}")
    require(not found.keys() - keys, f"has unknown {sorted(found.keys() - keys)} in a {what}")


def name(found):
    return isinstance(found, str) and NAME.fullmatch(found) is not None


def unique_keys(pairs):
    found = dict(pairs)
    if len(found) != len(pairs):
        raise Invalid("a field is stated twice")
    return found


def parse(text):
    """The plan, or `Invalid` with the first thing wrong with it."""
    try:
        plan = json.loads(text, object_pairs_hook=unique_keys)
    except json.JSONDecodeError as error:
        raise Invalid(f"the run plan is not JSON: {error}") from None
    exact(plan, {"profile", "cells", "machines", "runs"}, "plan")
    require(plan["profile"] in PROFILES, f"names an unknown profile: {plan['profile']!r}")
    cells, machines, runs = plan["cells"], plan["machines"], plan["runs"]
    require(isinstance(cells, list) and cells and all(map(name, cells)), "has no list of cell names")
    require(len(set(cells)) == len(cells), "names a cell twice")
    require(isinstance(machines, dict) and machines and all(map(name, machines)), "names no machines")
    for machine in machines.values():
        exact(machine, {"first_arm"}, "machine")
        require(machine["first_arm"] in ENGINES, "names an unknown first arm")
    require(isinstance(runs, list) and runs, "has no runs")
    seen, first = set(), {}
    for run in runs:
        exact(run, {"machine", "cell", "engine", "repetition"}, "run")
        require(name(run["machine"]) and run["machine"] in machines, "has a run on an unnamed machine")
        require(name(run["cell"]) and run["cell"] in cells, "has a run of an unnamed cell")
        require(run["engine"] in ENGINES, "has a run of an unknown engine")
        repetition = run["repetition"]
        require(type(repetition) is int and 0 <= repetition < CASE_RUNS, f"has a repetition {repetition!r}")
        key = run["cell"], run["engine"], repetition
        require(key not in seen, f"holds one run twice: {key}")
        seen.add(key)
        first.setdefault(run["machine"], run["engine"])
    require(not set(cells) - {cell for cell, _, _ in seen}, "names a cell with no run")
    for machine, stated in machines.items():
        require(first.get(machine) == stated["first_arm"], f"does not start {machine} with its first arm")
    return plan
