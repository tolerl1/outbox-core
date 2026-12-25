"""Runs the release scripts in a throwaway repo, with stand-ins for the tools that reach outside."""

from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest

_SCRIPTS = Path(__file__).parent.parent / "scripts"

# Each stand-in logs its arguments, then answers from the environment.
_STUBS = {
    "git-cliff": 'if [ "$1" = --bumped-version ]; then echo "$NEXT"; else echo "- Notes"; fi',
    "curl": 'printf "%s" "$PYPI_STATUS"',
    "uv": 'exit "$UV_EXIT"',
    "gh": 'if [ "$2" = view ]; then echo "$GH_ERROR" >&2; exit "$GH_VIEW_EXIT"; fi; cat >> "$LOG"',
}


@dataclass(slots=True)
class Sandbox:
    """A clone of a one-commit repo, and the environment the workflow would give the scripts."""

    repo: Path
    env: dict[str, str]

    def git(self, *args: str) -> str:
        identity = ("-c", "user.name=Test", "-c", "user.email=test@example.com")
        command = ["git", *identity, *args]
        result = subprocess.run(command, cwd=self.repo, check=True, capture_output=True, text=True)
        return result.stdout.strip()

    def move_main(self) -> None:
        self.git("commit", "--quiet", "--allow-empty", "-m", "fix: newer")
        self.git("push", "--quiet", "origin", "main")

    def run(self, script: str, **env: str) -> subprocess.CompletedProcess[str]:
        command = [sys.executable, str(_SCRIPTS / script)]
        return subprocess.run(
            command, cwd=self.repo, env=self.env | env, capture_output=True, text=True
        )

    def read(self, variable: str) -> str:
        path = Path(self.env[variable])
        return path.read_text(encoding="utf-8") if path.exists() else ""


@pytest.fixture
def sandbox(tmp_path: Path) -> Sandbox:
    """Provide a repo whose main is pushed, with every stand-in answering as if all is well."""
    stubs = tmp_path / "bin"
    stubs.mkdir()
    for name, body in _STUBS.items():
        stub = stubs / name
        stub.write_text(f'#!/bin/sh\necho "{name} $*" >> "$LOG"\n{body}\n', encoding="utf-8")
        stub.chmod(0o755)
    origin = tmp_path / "origin.git"
    repo = tmp_path / "repo"
    subprocess.run(["git", "init", "--quiet", "--bare", str(origin)], check=True)
    subprocess.run(["git", "init", "--quiet", "-b", "main", str(repo)], check=True)
    (repo / "pyproject.toml").write_text('[project]\nversion = "0.1.0"\n', encoding="utf-8")
    box = Sandbox(repo, dict(os.environ))
    box.git("remote", "add", "origin", str(origin))
    box.git("add", "pyproject.toml")
    box.git("commit", "--quiet", "-m", "feat: start")
    box.git("push", "--quiet", "origin", "main")
    box.env |= {
        "PATH": f"{stubs}{os.pathsep}{os.environ['PATH']}",
        "LOG": str(tmp_path / "log"),
        "GITHUB_OUTPUT": str(tmp_path / "output"),
        "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
        "GITHUB_REF": "refs/heads/main",
        "GITHUB_SHA": box.git("rev-parse", "HEAD"),
        "DRY_RUN": "false",
        "VERSION": "0.2.0",
        "NEXT": "v0.2.0",
        "PYPI_STATUS": "404",
        "UV_EXIT": "0",
        "GH_VIEW_EXIT": "1",
        "GH_ERROR": "release not found",
    }
    return box


def test_the_plan_gives_the_next_version_and_shows_its_changelog(sandbox: Sandbox) -> None:
    sandbox.git("tag", "v0.1.0")

    assert sandbox.run("release_plan.py").returncode == 0

    assert sandbox.read("GITHUB_OUTPUT") == "version=0.2.0\n"
    assert sandbox.read("GITHUB_STEP_SUMMARY") == "Next version: 0.2.0\n\n- Notes\n"
    commits = f"v0.1.0..{sandbox.env['GITHUB_SHA']}"
    assert f"git-cliff --tag v0.2.0 --strip all {commits}\n" in sandbox.read("LOG")


def test_the_first_release_uses_the_version_in_pyproject(sandbox: Sandbox) -> None:
    assert sandbox.run("release_plan.py").returncode == 0

    assert sandbox.read("GITHUB_OUTPUT") == "version=0.1.0\n"


def test_a_dry_run_shows_the_version_but_releases_nothing(sandbox: Sandbox) -> None:
    sandbox.run("release_plan.py", DRY_RUN="true")

    assert sandbox.read("GITHUB_OUTPUT") == "version=\n"
    summary = sandbox.read("GITHUB_STEP_SUMMARY")
    assert summary.startswith("Dry run: nothing was published.\n\nNext version: 0.1.0")


def test_the_plan_gives_no_version_when_nothing_warrants_a_release(sandbox: Sandbox) -> None:
    sandbox.git("tag", "v0.1.0")

    sandbox.run("release_plan.py", NEXT="v0.1.0")

    assert sandbox.read("GITHUB_OUTPUT") == "version=\n"
    summary = sandbox.read("GITHUB_STEP_SUMMARY")
    assert summary == "No release: nothing since v0.1.0 warrants a release.\n"


def test_the_plan_gives_no_version_once_main_has_moved_on(sandbox: Sandbox) -> None:
    sandbox.move_main()

    sandbox.run("release_plan.py")

    assert sandbox.read("GITHUB_OUTPUT") == "version=\n"
    assert "main has moved on" in sandbox.read("GITHUB_STEP_SUMMARY")


def test_the_plan_refuses_to_run_anywhere_but_main(sandbox: Sandbox) -> None:
    result = sandbox.run("release_plan.py", GITHUB_REF="refs/heads/other")

    assert result.returncode != 0
    assert "Start a release from main, not refs/heads/other." in result.stderr


def test_publishing_uploads_to_pypi_before_creating_the_release(sandbox: Sandbox) -> None:
    assert sandbox.run("release_publish.py").returncode == 0

    log = sandbox.read("LOG")
    created = f"gh release create v0.2.0 --target {sandbox.env['GITHUB_SHA']}"
    assert 0 < log.index("uv publish") < log.index(created)
    assert log.endswith("- Notes")


def test_a_failed_upload_creates_no_release(sandbox: Sandbox) -> None:
    assert sandbox.run("release_publish.py", UV_EXIT="1").returncode != 0

    assert "gh release create" not in sandbox.read("LOG")


def test_nothing_is_published_once_main_has_moved_on(sandbox: Sandbox) -> None:
    sandbox.move_main()

    result = sandbox.run("release_publish.py")

    assert result.returncode != 0
    assert "main has moved on" in result.stderr
    assert "uv publish" not in sandbox.read("LOG")


def test_a_re_run_adds_a_missing_release_even_after_main_moved_on(sandbox: Sandbox) -> None:
    sandbox.move_main()

    assert sandbox.run("release_publish.py", PYPI_STATUS="200").returncode == 0

    created = f"gh release create v0.2.0 --target {sandbox.env['GITHUB_SHA']}"
    assert created in sandbox.read("LOG")


def test_a_version_that_is_already_released_is_left_alone(sandbox: Sandbox) -> None:
    assert sandbox.run("release_publish.py", PYPI_STATUS="200", GH_VIEW_EXIT="0").returncode == 0

    assert "uv publish" not in sandbox.read("LOG")


@pytest.mark.parametrize("problem", [{"PYPI_STATUS": "503"}, {"GH_ERROR": "HTTP 502"}])
def test_nothing_is_published_when_a_service_gives_no_clear_answer(
    sandbox: Sandbox, problem: dict[str, str]
) -> None:
    assert sandbox.run("release_publish.py", **problem).returncode != 0

    assert "uv publish" not in sandbox.read("LOG")
