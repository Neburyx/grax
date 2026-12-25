#!/usr/bin/env python3
"""Validate R16 plans and compare every post-reopen multiset independently.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

import graxbench_spec as spec
from r16_isolation import validate_ledger

MAX_INPUT = 128 * 1024
MAX_OUTPUT = 64 * 1024


def read(path):
    with path.open("rb") as stream:
        raw = stream.read(MAX_INPUT + 1)
    if not raw or len(raw) > MAX_INPUT:
        raise ValueError("R16 parity input is empty or oversized")
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def capture(document, run_id, cell):
    if (not isinstance(document, dict)
            or set(document) != {"schema_version", "run_id", "cell", "rows", "count", "triples"}
            or document["schema_version"] != 1 or document["run_id"] != run_id
            or document["cell"] != cell or document["rows"] != spec.R16_ROWS
            or type(document["count"]) is not int or document["count"] < 0
            or not isinstance(document["triples"], list)
            or len(document["triples"]) != spec.R16_ROWS):
        raise ValueError(f"invalid {cell} post-reopen capture")
    triples = document["triples"]
    if (any(not isinstance(row, list) or len(row) != 3
            or any(type(value) is not int for value in row) for row in triples)
            or triples != sorted(triples)):
        raise ValueError(f"invalid {cell} relationship multiset")
    return triples, document["count"]


def plan(document, run_id, cell, transport):
    if (not isinstance(document, dict)
            or set(document) != {"schema_version", "run_id", "cell", "transport", "plan"}
            or document["schema_version"] != 1 or document["run_id"] != run_id
            or document["cell"] != cell or document["transport"] != transport):
        raise ValueError(f"invalid {cell} plan identity")
    plan_value = document["plan"]
    if not isinstance(plan_value, dict) or set(plan_value) != {"segments"} \
            or not isinstance(plan_value["segments"], list) or len(plan_value["segments"]) != 1:
        raise ValueError(f"{cell} plan must have exactly one root")
    nodes = []
    ids = set()
    def walk(node):
        if (not isinstance(node, dict) or set(node) != {"id", "name", "args", "children"}
                or type(node["id"]) is not int or not isinstance(node["name"], str)
                or not isinstance(node["args"], list) or not isinstance(node["children"], list)):
            raise ValueError(f"malformed {cell} plan node")
        if node["id"] in ids:
            raise ValueError(f"duplicate {cell} plan node id")
        ids.add(node["id"])
        args = {}
        for arg in node["args"]:
            if (not isinstance(arg, dict) or set(arg) != {"name", "value"}
                    or not isinstance(arg["name"], str) or not isinstance(arg["value"], str)
                    or arg["name"] in args):
                raise ValueError(f"malformed {cell} plan arguments")
            args[arg["name"]] = arg["value"]
        nodes.append((node["name"], args, len(node["children"])))
        for child in node["children"]:
            walk(child)
    walk(plan_value["segments"][0])
    root = plan_value["segments"][0]
    if root["name"] != "Create" or len(root["children"]) != 1:
        raise ValueError(f"{cell} plan root is not the single write frontier")
    outer = root["children"][0]
    if outer["name"] != "ApplySeek" or len(outer["children"]) != 1:
        raise ValueError(f"{cell} plan lacks the outer seek consumer")
    inner = outer["children"][0]
    if inner["name"] != "ApplySeek" or len(inner["children"]) != 1:
        raise ValueError(f"{cell} plan lacks the inner seek consumer")
    generator = inner["children"][0]
    if generator["name"] != "ApplyUnwind" or generator["children"]:
        raise ValueError(f"{cell} seeks are not driven by one leaf generator")
    names = [item[0] for item in nodes]
    if names.count("ApplyUnwind") != 1 or names.count("ApplySeek") != 2:
        raise ValueError(f"{cell} plan lacks one generator and two seek consumers")
    if any(name in {"LabelScan", "AllNodesScan", "Join", "CrossProduct"} for name in names):
        raise ValueError(f"{cell} plan contains a forbidden fallback or combination")
    seeks = [item for item in nodes if item[0] == "ApplySeek"]
    if any(args.get("applied_kind") != '\"IndexSeekScan\"'
           or "Correlated" not in args.get("applied_predicate", "")
           or not args.get("applied_key", "").startswith("IndexKey { label:")
           or children != 1 for _, args, children in seeks):
        raise ValueError(f"{cell} ApplySeek is not a correlated indexed consumer")
    unwind = next(item for item in nodes if item[0] == "ApplyUnwind")
    if unwind[2] != 0:
        raise ValueError(f"{cell} generator has another root")
    unwind_slot = unwind[1].get("slot")
    applied_slots = [args.get("applied_slot") for _, args, _ in seeks]
    pattern = (r'Conjuncts\(\[Eq\(Correlated\(OtherField \{ slot: '
               + re.escape(unwind_slot or "") + r', field: "(s|d)" \}\)\)\]\)')
    fields = [match.group(1) if (match := re.fullmatch(
        pattern, args["applied_predicate"])) else None for _, args, _ in seeks]
    if (not unwind_slot or any(not slot for slot in applied_slots)
            or len(set(applied_slots)) != 2 or set(fields) != {"s", "d"}):
        raise ValueError(f"{cell} seeks do not both correlate on the generated row")
    return {"cell": cell, "apply_unwind": 1, "apply_seek": 2,
            "applied_kinds": ["IndexSeekScan", "IndexSeekScan"], "accepted": True}


def assemble(captures, plans, isolation, digests):
    validate_ledger(isolation)
    run_id = isolation["run_id"]
    captured = {cell: capture(value, run_id, cell) for cell, value in captures.items()}
    actual = {cell: value[0] for cell, value in captured.items()}
    counts = {cell: value[1] for cell, value in captured.items()}
    plan_findings = [plan(plans[cell], run_id, cell, cell) for cell in ("embedded", "http")]
    expected = [[row["s"], row["d"], row["w"]] for row in spec.r16_relationship_rows()]
    expected.sort()
    comparisons = []
    def check(name, left_label, left, right_label, right):
        if left != right:
            raise ValueError(f"{name} mismatch: {left_label} != {right_label}")
        comparisons.append({"name": name, "left": left_label, "right": right_label,
                            "rows_left": len(left), "rows_right": len(right), "equal": True})
    for cell in ("embedded", "http", "bolt"):
        check(f"r16_edges/generator/{cell}", cell, actual[cell], "generator_oracle", expected)
    check("r16_edges/embedded/bolt", "embedded", actual["embedded"], "bolt", actual["bolt"])
    check("r16_edges/http/bolt", "http", actual["http"], "bolt", actual["bolt"])
    count_comparisons = []
    def check_count(name, left_label, left, right_label, right):
        if left != right:
            raise ValueError(f"{name} mismatch: {left_label} != {right_label}")
        count_comparisons.append({"name": name, "left": left_label, "right": right_label,
                                  "left_count": left, "right_count": right, "equal": True})
    for cell in ("embedded", "http", "bolt"):
        check_count(f"r16_count/expected/{cell}", cell, counts[cell],
                    "literal_expected", spec.R16_ROWS)
    check_count("r16_count/embedded/bolt", "embedded", counts["embedded"],
                "bolt", counts["bolt"])
    check_count("r16_count/http/bolt", "http", counts["http"],
                "bolt", counts["bolt"])
    return {"schema_version": 1, "kind": "r16_plan_and_parity", "run_id": run_id,
            "oracle": {"source": "frozen_generator", "rows": len(expected)},
            "plans": plan_findings, "comparisons": comparisons,
            "count_comparisons": count_comparisons, "input_sha256": digests}


def atomic(path, document):
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise ValueError("R16 parity output is invalid")
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload); stream.flush(); os.fsync(stream.fileno())
        os.replace(temporary, path); temporary = None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    for name in ("embedded-capture", "http-capture", "bolt-capture",
                 "embedded-plan", "http-plan", "isolation"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(); args.out.unlink(missing_ok=True)
    try:
        inputs = {}
        digests = {}
        for name in ("embedded_capture", "http_capture", "bolt_capture",
                     "embedded_plan", "http_plan", "isolation"):
            inputs[name], digests[name] = read(getattr(args, name))
        output = assemble(
            {"embedded": inputs["embedded_capture"], "http": inputs["http_capture"],
             "bolt": inputs["bolt_capture"]},
            {"embedded": inputs["embedded_plan"], "http": inputs["http_plan"]},
            inputs["isolation"], digests)
        atomic(args.out, output)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R16 parity rejected: {error}", file=os.sys.stderr); return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
