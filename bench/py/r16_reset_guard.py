#!/usr/bin/env python3
"""Reject destructive R16 reset targets outside the selected benchmark data root."""

import argparse
from pathlib import Path


def validate(target, expected, data_root):
    target = Path(target)
    expected = Path(expected)
    data_root = Path(data_root).resolve(strict=True)
    if not target.is_absolute() or not expected.is_absolute() or target.is_symlink():
        raise ValueError("reset target must be an absolute, non-symlink path")
    resolved = target.resolve(strict=True)
    expected_resolved = expected.resolve(strict=True)
    home = Path.home().resolve(strict=True)
    if (resolved != expected_resolved or resolved == Path("/") or resolved == home
            or resolved.parent != data_root):
        raise ValueError("reset target escapes the selected benchmark data root")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", required=True)
    parser.add_argument("--expected", required=True)
    parser.add_argument("--data-root", required=True)
    args = parser.parse_args()
    validate(args.target, args.expected, args.data_root)


if __name__ == "__main__":
    main()
