# Decisions

Choices made while building outbox-core, newest at the bottom. IDs are stable; code comments and
tests can refer to them. Each entry has the question, the options, the answer, and who decided
(user, or the agent's call for the user to review).

## D-001: Approved packages

**Question:** Which packages can agents use without asking?

**Options:** All current direct dependencies; or dev and docs packages only.

**Answer (2026-12-23, user):** All current direct dependencies. Anything new needs approval first.

## D-002: Dependency cooldown

**Question:** Must package versions be public for 7 days before use?

**Options:** Yes, 7 days; or no cooldown.

**Answer (2026-12-23, user):** Yes, 7 days, enforced by `exclude-newer` in `pyproject.toml`.

## D-003: Feature doc location

**Question:** Where do short feature docs live?

**Options:** `specs/features/`; `docs/features/`; or `specs/features/` replacing the numbered spec process.

**Answer (2026-12-23, user):** `specs/features/`, because `docs/` is the source of the public site. Numbered specs are still required as before.

## D-004: AI attribution

**Question:** Turn off co-author trailers and session links in commits and PRs?

**Options:** Turn off; or keep on.

**Answer (2026-12-23, user):** Turn off, set in `.claude/settings.json`.

## D-005: Message contents in logs

**Question:** Which data must never be logged?

**Options:** Offered with other data and security rules; this one was chosen.

**Answer (2026-12-23, user):** Never log payloads, headers, or partition keys.

## D-006: Releases are owner-only

**Question:** Which steps can only the maintainer do?

**Options:** Offered with other owner-only steps; this one was chosen.

**Answer (2026-12-23, user):** Releases: `cz bump`, version tags, and publishing to PyPI.

## D-007: No broker providers in core

**Question:** What should agents never add without asking?

**Options:** Offered with other exclusions; this one was chosen.

**Answer (2026-12-23, user):** Real broker providers in the core package.

## D-008: Plain punctuation in docs

**Question:** Which new standing rules apply to every feature?

**Options:** Plain punctuation; domain-neutral examples; or nothing new.

**Answer (2026-12-23, user):** Plain punctuation: no em dashes, emoji, or filler intensifiers in documentation.

## D-009: Release tool

**Question:** What works out versions and changelogs?

**Options:** git-cliff; or Commitizen.

**Answer (2026-12-23, user):** git-cliff, replacing Commitizen. Amends D-006: releases are now started from the Release workflow, still only by the maintainer.

## D-010: Changelog location

**Question:** Where does the changelog live?

**Options:** GitHub Releases only; or also `CHANGELOG.md`.

**Answer (2026-12-23, user):** GitHub Releases only. Upgrade notes for schema changes go in `docs/schema.md`.

## D-011: Publishing

**Question:** Does the Release workflow publish to PyPI?

**Options:** Yes; or GitHub Release only.

**Answer (2026-12-23, user):** Yes, started by hand, using PyPI trusted publishing so no token is stored.

## D-012: Breaking changes before 1.0

**Question:** What does a breaking change bump at `0.x`?

**Options:** Minor; or straight to 1.0.0.

**Answer (2026-12-23, user):** Minor. The maintainer chooses when to release 1.0.
