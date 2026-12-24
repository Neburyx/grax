#!/usr/bin/env python3
"""Verify a live Grax benchmark scope before replacing this process with its payload.

The output names no storage engine and is not for comparisons or published figures.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import selectors
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SCHEMA_VERSION = 1
MAX_SYSTEMCTL_BYTES = 4096
MAX_FACTS_BYTES = 1024
PROPERTY_NAMES = (
    "MemoryMax",
    "MemorySwapMax",
    "MemoryAccounting",
    "CPUQuotaPerSecUSec",
    "CPUAccounting",
)
ARCH_RE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")
SIZE_RE = re.compile(r"^([1-9][0-9]*)([KMGTPE]?)$", re.IGNORECASE)
DURATION_RE = re.compile(r"^([0-9]+(?:\.[0-9]+)?)(us|ms|s|min)$")


class EnvelopeError(ValueError):
    pass


def parse_size(value: str) -> int:
    match = SIZE_RE.fullmatch(value)
    if match is None:
        raise EnvelopeError("expected memory is not a finite positive binary size")
    number = int(match.group(1))
    exponent = "KMGTPE".find(match.group(2).upper()) + 1 if match.group(2) else 0
    result = number * (1024**exponent)
    if result > (1 << 63) - 1:
        raise EnvelopeError("expected memory is too large")
    return result


def parse_cpu_count(value: str) -> int:
    if not re.fullmatch(r"[1-9][0-9]*", value):
        raise EnvelopeError("expected CPU count is not a positive integer")
    count = int(value)
    if count > 1024:
        raise EnvelopeError("expected CPU count is too large")
    return count


def parse_duration_micros(value: str) -> int:
    match = DURATION_RE.fullmatch(value)
    if match is None:
        raise EnvelopeError("CPU quota is not a finite supported duration")
    number = float(match.group(1))
    multiplier = {"us": 1, "ms": 1_000, "s": 1_000_000, "min": 60_000_000}[
        match.group(2)
    ]
    micros = number * multiplier
    if not micros.is_integer() or not 0 < micros <= (1 << 63) - 1:
        raise EnvelopeError("CPU quota is not an exact positive microsecond duration")
    return int(micros)


def parse_properties(raw: str) -> dict[str, str]:
    properties: dict[str, str] = {}
    for line in raw.splitlines():
        if "=" not in line:
            raise EnvelopeError("malformed systemd property output")
        name, value = line.split("=", 1)
        if name not in PROPERTY_NAMES:
            raise EnvelopeError("unknown systemd property")
        if name in properties:
            raise EnvelopeError("duplicate systemd property")
        properties[name] = value
    if set(properties) != set(PROPERTY_NAMES):
        raise EnvelopeError("incomplete systemd property output")
    return properties


def validate_properties(
    properties: dict[str, str],
    expected_memory: str,
    expected_cpus: str,
    system_name: str,
    architecture: str,
) -> dict[str, object]:
    if system_name != "Linux":
        raise EnvelopeError("resource-envelope evidence requires Linux")
    if ARCH_RE.fullmatch(architecture) is None:
        raise EnvelopeError("architecture is empty or unsafe")
    if set(properties) != set(PROPERTY_NAMES):
        raise EnvelopeError("resource facts have missing or unknown properties")

    memory_bytes = parse_size(expected_memory)
    cpu_count = parse_cpu_count(expected_cpus)
    try:
        applied_memory = int(properties["MemoryMax"])
        applied_swap = int(properties["MemorySwapMax"])
    except ValueError as error:
        raise EnvelopeError("memory controls are not finite integers") from error
    if applied_memory != memory_bytes:
        raise EnvelopeError("applied memory maximum does not match the request")
    if applied_swap != 0:
        raise EnvelopeError("applied swap maximum is not zero")
    if properties["MemoryAccounting"] != "yes" or properties["CPUAccounting"] != "yes":
        raise EnvelopeError("resource accounting is not enabled")

    quota_micros = parse_duration_micros(properties["CPUQuotaPerSecUSec"])
    if quota_micros != cpu_count * 1_000_000:
        raise EnvelopeError("applied CPU quota does not match the request")

    return {
        "schema_version": SCHEMA_VERSION,
        "platform": "linux",
        "architecture": architecture,
        "memory_max_bytes": applied_memory,
        "memory_swap_max_bytes": applied_swap,
        "memory_accounting": True,
        "cpu_quota_micros_per_sec": quota_micros,
        "cpu_quota_cores": cpu_count,
        "cpu_accounting": True,
    }


def read_live_properties(unit: str) -> dict[str, str]:
    command = ["systemctl", "show", "--no-pager"]
    command.extend(f"--property={name}" for name in PROPERTY_NAMES)
    command.append(unit)
    stdout, returncode = run_bounded(command, MAX_SYSTEMCTL_BYTES, 10)
    if returncode != 0:
        raise EnvelopeError("systemd scope inspection failed")
    try:
        raw = stdout.decode("utf-8")
    except UnicodeDecodeError as error:
        raise EnvelopeError("systemd property output is not UTF-8") from error
    return parse_properties(raw)


def run_bounded(command: list[str], byte_limit: int, timeout_seconds: int) -> tuple[bytes, int]:
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError as error:
        raise EnvelopeError("systemd scope inspection failed") from error
    assert process.stdout is not None and process.stderr is not None
    selector = selectors.DefaultSelector()
    buffers = {process.stdout.fileno(): bytearray(), process.stderr.fileno(): bytearray()}
    try:
        for stream in (process.stdout, process.stderr):
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ)
        deadline = time.monotonic() + timeout_seconds
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise EnvelopeError("systemd scope inspection timed out")
            events = selector.select(remaining)
            if not events:
                raise EnvelopeError("systemd scope inspection timed out")
            for key, _ in events:
                descriptor = key.fileobj.fileno()
                total = sum(len(buffer) for buffer in buffers.values())
                chunk = os.read(descriptor, min(4096, byte_limit - total + 1))
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                buffers[descriptor].extend(chunk)
                if sum(len(buffer) for buffer in buffers.values()) > byte_limit:
                    raise EnvelopeError("systemd property output exceeds its bound")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise EnvelopeError("systemd scope inspection timed out")
        returncode = process.wait(timeout=remaining)
        return bytes(buffers[process.stdout.fileno()]), returncode
    except (OSError, subprocess.TimeoutExpired) as error:
        raise EnvelopeError("systemd scope inspection failed") from error
    finally:
        selector.close()
        if process.poll() is None:
            process.kill()
        process.wait()


def write_facts(path: Path, facts: dict[str, object]) -> None:
    payload = (json.dumps(facts, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(payload) > MAX_FACTS_BYTES:
        raise EnvelopeError("resource fact record exceeds its bound")
    parent = path.parent
    if not parent.is_dir():
        raise EnvelopeError("resource fact output parent does not exist")
    temporary_name: str | None = None
    try:
        descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=parent)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_name, path)
        temporary_name = None
        directory = os.open(parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError as error:
        raise EnvelopeError("resource fact record could not be committed") from error
    finally:
        if temporary_name is not None:
            try:
                os.unlink(temporary_name)
            except FileNotFoundError:
                pass


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--unit", required=True)
    parser.add_argument("--expected-memory", required=True)
    parser.add_argument("--expected-cpus", required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command and args.command[0] == "--":
        args.command = args.command[1:]
    if not args.command:
        parser.error("a payload command is required after --")
    return args


def main() -> int:
    args = parse_args()
    try:
        properties = read_live_properties(args.unit)
        facts = validate_properties(
            properties,
            args.expected_memory,
            args.expected_cpus,
            platform.system(),
            platform.machine(),
        )
        if args.out is not None:
            write_facts(args.out, facts)
        os.execvp(args.command[0], args.command)
    except EnvelopeError as error:
        print(f"Grax resource envelope rejected: {error}", file=sys.stderr)
        return 1
    except OSError:
        print("Grax resource envelope rejected: payload could not start", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
