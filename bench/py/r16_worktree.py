#!/usr/bin/env python3
"""Fail closed unless an R16 producer is the exact clean reviewed checkout."""

from __future__ import annotations

import argparse
import re
import subprocess
from pathlib import Path

COMMIT = re.compile(r"^[0-9a-f]{40}$")


class WorktreeError(ValueError):
    pass


def git(repo: Path, *args: str, limit: int = 4096) -> str:
    try:
        result = subprocess.run(["git", "-C", str(repo), *args], capture_output=True,
                                check=True, timeout=15)
    except (OSError, subprocess.SubprocessError) as error:
        raise WorktreeError("cannot inspect R16 producer worktree") from error
    if result.stderr or len(result.stdout) > limit:
        raise WorktreeError("R16 producer worktree output is invalid or oversized")
    try:
        return result.stdout.decode()
    except UnicodeDecodeError as error:
        raise WorktreeError("R16 producer worktree output is not UTF-8") from error


def validate(repo: Path, expected_commit: str | None = None) -> str:
    repo = repo.resolve(strict=True)
    if not repo.is_dir() or git(repo, "rev-parse", "--show-toplevel").strip() != str(repo):
        raise WorktreeError("R16 repository root is not exact")
    commit = git(repo, "rev-parse", "HEAD", limit=128).strip()
    if COMMIT.fullmatch(commit) is None:
        raise WorktreeError("R16 producer commit is malformed")
    if expected_commit is not None and commit != expected_commit:
        raise WorktreeError("R16 producer commit is not the reviewed commit")
    if git(repo, "status", "--porcelain=v1", "-uall"):
        raise WorktreeError("R16 producer worktree is dirty")
    return commit


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--expected-commit")
    args = parser.parse_args()
    try:
        print(validate(args.repo_root, args.expected_commit))
    except (OSError, WorktreeError) as error:
        print(f"R16 worktree rejected: {error}", file=__import__("sys").stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
