#!/usr/bin/env python3
"""Collect bounded Neo4j image, resource, and running-settings provenance for R16.

The output names no storage engine and is not for comparisons or published figures.
"""

import argparse
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

from r15_provenance import ProvenanceError, validate as validate_common

MAX_COMMON = 16 * 1024
MAX_OUTPUT = 256 * 1024
MAX_SETTINGS = 4096
MAX_SETTINGS_BYTES = 192 * 1024
MAX_SETTING_VALUE_BYTES = 4096
IMAGE_TAG = "neo4j:5.26-community"
SAFE = re.compile(r"^[ -~]{1,4096}$")
IMAGE_ID = re.compile(r"^sha256:[0-9a-f]{64}$")
REGISTRY_DIGEST = re.compile(r"^[^@\s]+@sha256:[0-9a-f]{64}$")


def validate_setting_row(row, index, previous=None):
    """Validate one SHOW SETTINGS row without reflecting its potentially sensitive values."""
    if not isinstance(row, dict) or set(row) != {
            "name", "value", "startupValue", "isExplicitlySet"}:
        raise ProvenanceError(f"Neo4j setting row {index} has invalid fields")
    if not isinstance(row["name"], str) or SAFE.fullmatch(row["name"]) is None:
        raise ProvenanceError(f"Neo4j setting row {index} name has invalid type or bounds")
    if previous is not None and row["name"] <= previous:
        raise ProvenanceError(f"Neo4j setting row {index} is duplicated or unordered")
    for field in ("value", "startupValue"):
        value = row[field]
        if value is None:
            continue
        if not isinstance(value, str):
            kind = type(value).__name__[:64]
            raise ProvenanceError(
                f"Neo4j setting row {index} field {field} has invalid type {kind}")
        try:
            encoded = value.encode("utf-8")
        except UnicodeEncodeError as error:
            raise ProvenanceError(
                f"Neo4j setting row {index} field {field} is not valid UTF-8") from error
        if len(encoded) > MAX_SETTING_VALUE_BYTES:
            raise ProvenanceError(
                f"Neo4j setting row {index} field {field} exceeds its byte bound")
    if type(row["isExplicitlySet"]) is not bool:
        kind = type(row["isExplicitlySet"]).__name__[:64]
        raise ProvenanceError(
            f"Neo4j setting row {index} field isExplicitlySet has invalid type {kind}")
    return row["name"]


def command(argv):
    try:
        result = subprocess.run(argv, capture_output=True, check=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as error:
        raise ProvenanceError("required Neo4j provenance command failed") from error
    if result.stderr or len(result.stdout) > 8192:
        raise ProvenanceError("Neo4j provenance command output is invalid")
    value = result.stdout.decode("utf-8").strip()
    if SAFE.fullmatch(value) is None:
        raise ProvenanceError("Neo4j provenance value is absent or unsafe")
    return value


def read_common(path):
    with path.open("rb") as stream:
        raw = stream.read(MAX_COMMON + 1)
    if not raw or len(raw) > MAX_COMMON:
        raise ProvenanceError("common provenance is empty or oversized")
    return validate_common(json.loads(raw))


def validate(document, common):
    """Validate the exact Neo4j/Bolt provenance shape used by R16 evidence."""
    if not isinstance(document, dict) or set(document) != {
            "schema_version", "run_id", "commit_id", "engine", "transport", "dataset_config",
            "host_identity", "resource_envelope", "neo4j_image", "transport_identity",
            "durability"}:
        raise ProvenanceError("Neo4j provenance fields are not exact")
    if (document["schema_version"] != 1 or document["run_id"] != common["run_id"]
            or document["commit_id"] != common["commit_id"]
            or document["engine"] != "neo4j" or document["transport"] != "bolt"
            or document["dataset_config"] != common["dataset_config"]):
        raise ProvenanceError("Neo4j provenance identity does not match the common run")
    expected_host = {field: common[field] for field in (
        "hostname", "cpu_ram_spec", "toolchain", "storage_medium", "dedicated_host_ack",
        "storage_medium_verified", "host_equivalence")}
    if document["host_identity"] != expected_host:
        raise ProvenanceError("Neo4j host identity does not match the qualified common run")
    resource = document["resource_envelope"]
    if not isinstance(resource, dict) or resource != {"docker": {
            "memory_bytes": 12 * 1024**3, "memory_swap_bytes": 12 * 1024**3, "cpus": 16}}:
        raise ProvenanceError("Neo4j container resource envelope is not frozen")
    image = document["neo4j_image"]
    if not isinstance(image, dict) or set(image) != {
            "tag", "registry_digest", "pulled_local_image_id", "container_image_id"} \
            or image["tag"] != IMAGE_TAG \
            or not isinstance(image["registry_digest"], str) \
            or REGISTRY_DIGEST.fullmatch(image["registry_digest"]) is None \
            or not isinstance(image["pulled_local_image_id"], str) \
            or IMAGE_ID.fullmatch(image["pulled_local_image_id"]) is None \
            or image["container_image_id"] != image["pulled_local_image_id"]:
        raise ProvenanceError("Neo4j image identity is missing or inconsistent")
    transport = document["transport_identity"]
    if not isinstance(transport, dict) or set(transport) != {
            "uri_scheme", "driver_version", "server_agent"} \
            or transport["uri_scheme"] != "bolt" \
            or any(not isinstance(transport[field], str) or SAFE.fullmatch(transport[field]) is None
                   for field in ("driver_version", "server_agent")):
        raise ProvenanceError("Neo4j Bolt transport identity is missing or unsafe")
    durability = document["durability"]
    if not isinstance(durability, dict) or set(durability) != {"neo4j_settings"} \
            or not isinstance(durability["neo4j_settings"], list) \
            or not durability["neo4j_settings"]:
        raise ProvenanceError("Neo4j settings capture is missing")
    if len(durability["neo4j_settings"]) > MAX_SETTINGS:
        raise ProvenanceError("Neo4j settings capture exceeds its record bound")
    previous = None
    settings_bytes = 0
    for index, row in enumerate(durability["neo4j_settings"], start=1):
        previous = validate_setting_row(row, index, previous)
        settings_bytes += len(json.dumps(row, separators=(",", ":")).encode())
        if settings_bytes > MAX_SETTINGS_BYTES:
            raise ProvenanceError("Neo4j settings capture exceeds its byte bound")
    return document


def collect(args):
    import neo4j

    common = read_common(args.common)
    registry = command(["docker", "image", "inspect", IMAGE_TAG,
                        "--format", "{{index .RepoDigests 0}}"])
    pulled = command(["docker", "image", "inspect", IMAGE_TAG, "--format", "{{.Id}}"])
    running = command(["docker", "inspect", args.container, "--format", "{{.Image}}"])
    if "@sha256:" not in registry or IMAGE_ID.fullmatch(pulled) is None \
            or IMAGE_ID.fullmatch(running) is None or pulled != running:
        raise ProvenanceError("Neo4j image identity is missing or does not match the container")
    memory = int(command(["docker", "inspect", args.container,
                          "--format", "{{.HostConfig.Memory}}"]), 10)
    swap = int(command(["docker", "inspect", args.container,
                        "--format", "{{.HostConfig.MemorySwap}}"]), 10)
    nano_cpus = int(command(["docker", "inspect", args.container,
                             "--format", "{{.HostConfig.NanoCpus}}"]), 10)
    if (memory, swap, nano_cpus) != (12 * 1024**3, 12 * 1024**3, 16_000_000_000):
        raise ProvenanceError("Neo4j container resource envelope is not frozen")

    driver = neo4j.GraphDatabase.driver(args.uri, auth=(args.user, args.password))
    session = None
    settings = []
    try:
        driver.verify_connectivity()
        server_agent = driver.get_server_info().agent
        session = driver.session(database="system")
        records = session.run(
            "SHOW SETTINGS YIELD name, value, startupValue, isExplicitlySet ORDER BY name")
        previous = None
        settings_bytes = 0
        for index, record in enumerate(records, start=1):
            if index > MAX_SETTINGS:
                raise ProvenanceError("Neo4j settings capture exceeds its record bound")
            row = {name: record[name] for name in (
                "name", "value", "startupValue", "isExplicitlySet")}
            previous = validate_setting_row(row, index, previous)
            settings_bytes += len(json.dumps(row, separators=(",", ":")).encode())
            if settings_bytes > MAX_SETTINGS_BYTES:
                raise ProvenanceError("Neo4j settings capture exceeds its byte bound")
            settings.append(row)
    finally:
        try:
            if session is not None:
                session.close()
        finally:
            driver.close()
    if not settings:
        raise ProvenanceError("Neo4j settings capture is empty")
    document = {
        "schema_version": 1,
        "run_id": common["run_id"],
        "commit_id": common["commit_id"],
        "engine": "neo4j",
        "transport": "bolt",
        "dataset_config": common["dataset_config"],
        "host_identity": {field: common[field] for field in (
            "hostname", "cpu_ram_spec", "toolchain", "storage_medium", "dedicated_host_ack",
            "storage_medium_verified", "host_equivalence")},
        "resource_envelope": {"docker": {
            "memory_bytes": memory, "memory_swap_bytes": swap, "cpus": nano_cpus // 1_000_000_000,
        }},
        "neo4j_image": {"tag": IMAGE_TAG, "registry_digest": registry,
                         "pulled_local_image_id": pulled, "container_image_id": running},
        "transport_identity": {"uri_scheme": "bolt", "driver_version": neo4j.__version__,
                               "server_agent": server_agent},
        "durability": {"neo4j_settings": settings},
    }
    return validate(document, common)


def atomic(path, document):
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_OUTPUT or not path.parent.is_dir():
        raise ProvenanceError("Neo4j provenance output is invalid")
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
    parser.add_argument("--common", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--container", default="graxbench-neo4j")
    parser.add_argument("--uri", default="bolt://127.0.0.1:7687")
    parser.add_argument("--user", default="neo4j")
    parser.add_argument("--password", default="graxbench123")
    args = parser.parse_args(); args.out.unlink(missing_ok=True)
    try:
        atomic(args.out, collect(args))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ProvenanceError, ValueError) as error:
        args.out.unlink(missing_ok=True)
        print(f"R16 Neo4j provenance rejected: {error}", file=os.sys.stderr); return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
