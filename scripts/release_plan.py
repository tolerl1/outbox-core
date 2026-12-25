"""Work out whether main warrants a release, and say so on the run's summary page.

Writes `version` for the Release workflow's later steps: empty for none, and for a dry run.
"""

import os
import re
import subprocess
import tomllib
from pathlib import Path

_VERSION_TAG = re.compile(r"v\d+\.\d+\.\d+")


def _run(*command: str) -> str:
    """Run a command and return what it prints. A failure stops the script."""
    return subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE).stdout.strip()


def _plan() -> tuple[str, str]:
    """Work out the next version.

    Returns:
        tuple[str, str]: the version and its changelog, or an empty version and why there's none
    """
    # This stops mistakes, not people with write access: a run uses the branch's own workflow file.
    ref = os.environ.get("GITHUB_REF", "")
    if ref != "refs/heads/main":
        raise SystemExit(f"Start a release from main, not {ref or 'an unknown ref'}.")
    head = os.environ["GITHUB_SHA"]
    tip = _run("git", "ls-remote", "origin", "refs/heads/main").split()
    if not tip:
        raise SystemExit("Couldn't read the tip of main.")
    if tip[0] != head:
        return "", "main has moved on, so start a new run to release its newer commit"

    tags = _run("git", "tag", "--merged", "HEAD", "--sort=-version:refname").splitlines()
    last = next((tag for tag in tags if _VERSION_TAG.fullmatch(tag)), None)
    if last is None:
        # The first release has no tag to count from, so it uses the version in pyproject.toml.
        project = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))["project"]
        following = f"v{project['version']}"
    else:
        following = _run("git-cliff", "--bumped-version")
    if not _VERSION_TAG.fullmatch(following):
        raise SystemExit(f'"{following}" isn\'t a version.')
    if following == last:
        return "", f"nothing since {last} warrants a release"
    # The same command and range the publish script writes the release notes with.
    commits = f"{last}..{head}" if last else head
    return following[1:], _run("git-cliff", "--tag", following, "--strip", "all", commits)


def main() -> None:
    """Write the plan to the log, the summary page, and the step's output."""
    dry_run = os.environ.get("DRY_RUN") == "true"
    version, detail = _plan()
    summary = f"Next version: {version}\n\n{detail}" if version else f"No release: {detail}."
    if dry_run:
        summary = f"Dry run: nothing was published.\n\n{summary}"
    print(summary)
    if page := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(page).open("a", encoding="utf-8") as file:
            file.write(f"{summary}\n")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as file:
        file.write(f"version={'' if dry_run else version}\n")


if __name__ == "__main__":
    main()
