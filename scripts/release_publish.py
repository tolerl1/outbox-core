"""Publish VERSION to PyPI, then create its tag and GitHub Release.

Safe to re-run after a failure: files already on PyPI are skipped, and a missing release is added.
"""

import os
import re
import subprocess

_VERSION_TAG = re.compile(r"v\d+\.\d+\.\d+")
_PYPI = "https://pypi.org"


def _run(*command: str, stdin: str | None = None) -> str:
    """Run a command and return what it prints. A failure stops the script."""
    result = subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE, input=stdin)
    return result.stdout.strip()


def _is_published(version: str) -> bool:
    """Whether PyPI already has this version, even if only some of its files."""
    url = f"{_PYPI}/pypi/outbox-core/{version}/json"
    status = _run("curl", "-sS", "--retry", "3", "-o", os.devnull, "-w", "%{http_code}", url)
    if status not in {"200", "404"}:
        raise SystemExit(f"Couldn't ask PyPI about {version}: it answered {status}.")
    return status == "200"


def _has_release(tag: str) -> bool:
    """Whether GitHub already has a release for this tag."""
    result = subprocess.run(["gh", "release", "view", tag], text=True, capture_output=True)
    if result.returncode != 0 and "release not found" not in result.stderr:
        raise SystemExit(f"Couldn't ask GitHub about {tag}:\n{result.stderr}")
    return result.returncode == 0


def main() -> None:
    """Publish the built files in dist/, then tag the commit with a release."""
    head = os.environ["GITHUB_SHA"]
    version = os.environ["VERSION"]
    tag = f"v{version}"
    if not _VERSION_TAG.fullmatch(tag):
        raise SystemExit(f'"{version}" isn\'t a version.')

    published = _is_published(version)
    if _has_release(tag):
        if not published:
            raise SystemExit(f"{tag} has a GitHub Release but isn't on PyPI. Check both by hand.")
        print(f"{tag} is already released.")
        return
    if not published:
        tip = _run("git", "ls-remote", "origin", "refs/heads/main").split()
        if not tip:
            raise SystemExit("Couldn't read the tip of main.")
        if tip[0] != head:
            raise SystemExit(
                "Nothing published: main has moved on, so start a new run to release its newer "
                "commit."
            )

    # Written before publishing, so a changelog problem can't leave a version without a release.
    tags = _run("git", "tag", "--merged", head, "--sort=-version:refname").splitlines()
    last = next((name for name in tags if _VERSION_TAG.fullmatch(name)), None)
    commits = f"{last}..{head}" if last else head
    notes = _run("git-cliff", "--tag", tag, "--strip", "all", commits)

    # --check-url skips files PyPI already has, and fails if they differ from these.
    _run("uv", "publish", "--trusted-publishing", "always", "--check-url", f"{_PYPI}/simple/")
    print(f"Published outbox-core {version}.")
    _run(
        *("gh", "release", "create", tag, "--target", head, "--title", tag, "--notes-file", "-"),
        stdin=notes,
    )
    print(f"Created {tag} on {head}.")


if __name__ == "__main__":
    main()
