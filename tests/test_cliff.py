"""Runs the real git-cliff with cliff.toml on throwaway repos.

CI installs git-cliff; elsewhere these are skipped unless it's on the PATH.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

_CONFIG = Path(__file__).parent.parent / "cliff.toml"

pytestmark = pytest.mark.skipif(
    shutil.which("git-cliff") is None and "CI" not in os.environ,
    reason="git-cliff isn't installed",
)


def _git(repo: Path, *args: str) -> None:
    identity = ("-c", "user.name=Test", "-c", "user.email=test@example.com")
    subprocess.run(["git", *identity, *args], cwd=repo, check=True, capture_output=True)


def _repo(path: Path, *messages: str, tag: str = "v0.1.0") -> Path:
    _git(path, "init", "--quiet")
    _git(path, "commit", "--allow-empty", "-m", "feat: start")
    _git(path, "tag", tag)
    for message in messages:
        _git(path, "commit", "--allow-empty", "-m", message)
    return path


def _cliff(repo: Path, *args: str) -> str:
    command = ["git-cliff", "--config", str(_CONFIG), *args]
    result = subprocess.run(command, cwd=repo, check=True, capture_output=True, text=True)
    return result.stdout.strip()


@pytest.mark.parametrize(
    ("message", "version"),
    [
        ("fix: a", "v0.1.1"),
        ("perf: a", "v0.1.1"),
        ("feat(relay): a", "v0.2.0"),
        ("feat!: a", "v0.2.0"),
        ("chore!: a", "v0.2.0"),
        ("fix: a\n\nBREAKING CHANGE: b", "v0.2.0"),
        ("docs: a", "v0.1.0"),
        ("chore(deps): a", "v0.1.0"),
        ("Update a thing", "v0.1.0"),
    ],
)
def test_a_commit_before_1_0_bumps_the_version_its_type_calls_for(
    tmp_path: Path, message: str, version: str
) -> None:
    assert _cliff(_repo(tmp_path, message), "--bumped-version") == version


def test_a_breaking_change_from_1_0_bumps_the_major_version(tmp_path: Path) -> None:
    assert _cliff(_repo(tmp_path, "feat!: a", tag="v1.2.0"), "--bumped-version") == "v2.0.0"


def test_the_changelog_lists_user_facing_changes_with_breaking_ones_first(tmp_path: Path) -> None:
    repo = _repo(
        tmp_path,
        "fix(relay): keep the lease (#3)",
        "docs: explain it (#4)",
        "feat: add a thing (#5)",
        "refactor!: drop the old name (#6)",
        "perf: claim faster (#7)",
    )

    notes = _cliff(repo, "--tag", "v0.2.0", "--strip", "all", "v0.1.0..HEAD")

    assert [line for line in notes.splitlines() if line] == [
        "### Breaking changes",
        "- Drop the old name (#6)",
        "### Added",
        "- Add a thing (#5)",
        "### Fixed",
        "- Keep the lease (#3)",
        "### Faster",
        "- Claim faster (#7)",
    ]
