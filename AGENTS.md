# Contributing to outbox-core - guide for AI coding agents (and humans)

This file is the canonical onboarding document for anyone - human or agent -
making changes to this repository. `CLAUDE.md` and
`.github/copilot-instructions.md` both defer to it. The three skills in
`src/outbox/.agents/skills/` are **not** for working on this repo; they're
bundled into the published package and shipped to consumers of the library
(see "Docs that must stay in sync" below). Treat them as documentation to
keep in sync, not instructions to follow here.

## What this project is

A broker-agnostic transactional outbox for SQLAlchemy (async) + Postgres.
Callers enqueue an outbox row in the same transaction as their domain write;
a `Relay` later claims rows with `FOR UPDATE SKIP LOCKED` + leases and
delivers them to a pluggable `MessageProvider`.

Three contracts define the library. Never write code, docs, or tests that
weaken them:

1. **At-least-once delivery.** Messages are never lost, occasionally
   duplicated. Consumers dedupe on the row `id` carried by `OutboundMessage`.
2. **No ordering guarantee across different or absent partition keys.**
   Claim *selection* is oldest-first (`available_at, id`) so retries don't
   jump the queue, but nothing promises delivery order between distinct
   `partition_key`s or unkeyed messages - don't add tests or docs that
   assert one there. The carve-out: messages sharing a non-null
   `partition_key` are never claimed concurrently - the claim query only
   claims a keyed row once every earlier same-key row has resolved to
   `delivered` or `dead_letter`, claiming oldest-id-first among committed
   rows, which matches enqueue order for the common case of
   non-overlapping same-key writers. The unique index
   `ix_outbox_claimed_key` enforces one claim per key. Overlapping same-key
   writers and a manual dead-letter requeue can still change the order (see
   `specs/0001-partition-key-ordering.md` and
   `docs/delivering.md#per-key-ordering`). This is a real, intentional
   narrowing of the contract, not a bug - don't "fix" the claim query to
   ignore `partition_key`, and don't weaken the predicate without updating
   this doc, the spec, and `docs/delivering.md` together.
3. **Broker-agnostic core.** Transport specifics (size limits, partitioning
   semantics, content-type mapping) belong in providers, never in the core.

## Project rules

Standing rules every change follows. Add to this list when the maintainer
sets a new one.

- Plain punctuation in documentation, including the shipped skills: no em
  dashes, no emoji, no filler intensifiers (such as "genuinely").

## Watch for

- **Skipped integration tests look like a pass.** `uv run pytest` skips them
  without `OUTBOX_TEST_DATABASE_URL`; check the skip count before claiming
  the relay or schema works. CI sets `OUTBOX_REQUIRE_DATABASE`, which turns
  that skip into a failure.
- **Slow batches outlive their lease.** The lease clock starts at claim time
  for the whole batch, so anything that slows dispatch can cause duplicates
  and burn `attempts` without a real send failure.
- **One message's failure must not cancel its siblings.** An exception that
  escapes into the dispatch `TaskGroup` cancels sends already in flight.
- **Pool size limits concurrency.** Each failed send borrows a connection to
  record its outcome, so `dispatch_concurrency` above the pool size stalls.
- **Empty is not "all".** An empty `topics` list must be rejected, never
  treated as "no filter".
- **Every transition sets `updated_at`.** There is no trigger, and purge
  queries depend on it.
- **`RETURNING` order is not guaranteed.** Test which rows were claimed, not
  the order they came back in.

## Before you write code

1. Read `README.md`, `TASKS.md`, and `DECISIONS.md`.
2. Check whether the change needs a spec first (see "Specs before code").

## Repo map

| Path | What lives there |
|---|---|
| `src/outbox/writer.py` | `OutboxWriter.enqueue()` - inserts into the caller's transaction, never commits |
| `src/outbox/relay/claim.py` | Claim query (raw SQL template) + lease reclaim / poison-message dead-lettering |
| `src/outbox/relay/outcomes.py` | Fenced outcome writes: delivered / retry / dead-letter |
| `src/outbox/relay/dispatcher.py` | `Relay` - poll loop, concurrency, retry orchestration, logging |
| `src/outbox/relay/_delivered.py` | Groups delivered messages so their outcomes are written together |
| `src/outbox/relay/_sql.py` | `seconds_interval()` - mirrors `make_interval` in the claim SQL template |
| `src/outbox/schemas.py` | SQLAlchemy Core table - must mirror `migrations/sql/0001_initial.sql` exactly |
| `src/outbox/migrations/` | Shipped DDL + `ddl()` helper + `python -m outbox.migrations` |
| `src/outbox/config.py`, `retry.py`, `types.py`, `errors.py` | Validated config, backoff policy, dataclasses, exceptions |
| `src/outbox/providers/` | `MessageProvider` protocol + `InMemoryProvider` reference implementation |
| `src/outbox/__init__.py` | Root exports - this is the versioned public API (`test_public_api.py` enforces it) |
| `tests/` | Unit tests at top level; `tests/integration/` needs a real Postgres |
| `src/outbox/.agents/skills/` | Consumer-facing Claude Code skills, bundled into the published package (shipped artifacts, not contributor docs) |
| `docs/` + `zensical.toml` | The docs site ([Zensical](https://zensical.org)); deployed to GitHub Pages by `.github/workflows/docs.yml` |
| `cliff.toml`, `scripts/` | Release rules, and the scripts the Release workflow runs |
| `specs/` | Design specs for non-trivial changes - see `specs/README.md` for when one is required |
| `specs/features/` | Short feature docs, one per feature (see "Specs before code") |
| `TASKS.md`, `DECISIONS.md` | Live checklist, and the log of choices made |

## Commands

```bash
uv sync                     # install everything (uv is the only supported workflow)
uv run pytest               # unit tests; integration tests skip without a DB
uv run ruff check .
uv run ruff format .
uv run pyright              # strict mode; zero errors is the bar

uv run --group docs zensical serve   # preview the docs site locally
uv run --group docs zensical build   # build it (outputs to site/, gitignored)
```

Integration tests need a real, already-running Postgres (16, 17, or 18 - CI
runs all three); nothing is spun up for you:

```bash
docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=outbox postgres:18
export OUTBOX_TEST_DATABASE_URL=postgresql://postgres:outbox@localhost:5432/postgres
uv run pytest -m integration
```

Run all four checks (ruff check, ruff format, pyright, pytest) before
declaring any change done. If you touched `schemas.py`, the migration SQL, or
anything under `src/outbox/relay/`, also run the integration suite against a
real Postgres. CI runs exactly these; doc-only changes (`*.md`
outside `src/`) don't trigger CI. The skills under `src/outbox/.agents/skills/`
are part of the published package, so editing them triggers CI like any
other `src/` change.

## Dependencies

- Add only packages on the approved list. For anything else, ask first: what
  it does, why it's needed, and the alternative without it. When the
  maintainer approves one, add it here in the same PR.
- Package versions must have been public for 7 days before use, enforced by
  `exclude-newer` under `[tool.uv]` in `pyproject.toml`.

### Approved packages

- Runtime: `sqlalchemy[asyncio]`, `asyncpg`, `pydantic`
- Build: `uv_build`
- Dev only: `pytest`, `pytest-asyncio`, `ruff`, `pyright`
- Docs only: `zensical`
- GitHub Actions only: git-cliff (versions and changelogs), pinned by version
  and checksum in `.github/actions/git-cliff`

## Invariants - do not break these

- **Schema is defined twice, deliberately.** `schemas.py` and
  `migrations/sql/0001_initial.sql` must stay byte-for-byte equivalent in
  meaning. The integration suite builds its schema from the SQL file, so
  drift fails tests - but only if the integration suite runs. If you touch
  either file, change both, and run `-m integration` against a real Postgres.
- **`attempts` increments at claim time only** (in the claim query's
  `RETURNING`). Outcome writers must never touch it - that's the
  poison-message guard: a worker that dies mid-send still consumed an attempt.
  The one exception is `release_unsent()`, which gives back the attempt of a
  message that was never passed to `send()` (see `specs/0005-graceful-stop.md`).
- **Outcome writes are fenced** (`status = 'claimed' AND worker_id = :worker_id`)
  and rely on a call-discipline invariant documented in `outcomes.py::_fenced`:
  `poll_once()` awaits all in-flight dispatches before returning, and cycles
  run serially per worker. Don't reuse the outcome helpers anywhere that
  breaks this without adding a real fencing token.
- **No user data in SQL text.** The claim template's `.format()` only ever
  interpolates fixed literal clauses; everything caller-supplied goes
  through bind parameters. Keep it that way.
- **`enqueue()` never manages a transaction.** It inserts into the caller's
  session and returns; commit is the caller's job.
- **`send()` is a single attempt.** The relay owns retry/backoff/dead-letter.
  Providers raise on failure; they never retry internally or swallow
  exceptions.
- **Two claim queries, one meaning.** `_CLAIM_BY_KEY` and `_CLAIM_IN_ORDER` in
  `claim.py` must select the same rows. Change both together;
  `test_both_claim_queries_select_the_same_rows` compares them.
- **Mirrored SQL helpers.** `_sql.py::seconds_interval` and the textual
  `make_interval(secs => :lease_seconds)` in `claim.py` must stay in sync
  (both files carry a comment saying so).
- **`worker_id` is kept on dead-letter rows** (forensics: which worker held
  the fatal claim) and cleared on every other transition out of `claimed`.
  `claimed_at`/`lease_expires_at` are cleared on all of them.

## Style

- Python ≥3.12, `ruff` (line length 100), `pyright` strict - all must pass.
- Google-style docstrings on public functions/classes, with types repeated in
  `Args:`/`Returns:`/`Raises:` sections (match the existing files).
- Dataclasses with `slots=True` for message types; pydantic
  (`frozen=True`) for config, with a `field_validator` per constraint.
- Tests: descriptive full-sentence names
  (`test_an_outcome_write_failure_does_not_abandon_the_rest_of_the_batch`),
  `pytest-asyncio` in auto mode, DB-touching tests under `tests/integration/`
  marked `integration`.
- Comments explain *why* (invariants, race conditions), not *what*.

## Security and data

- Never log message contents: payloads, headers, or partition keys. Log row
  ids, topics, and attempt counts instead.

## Versioning rules that affect code review

Read `VERSIONING.md` before changing any public surface. The ones that bite:

- **Any change to the `MessageProvider` protocol shape is breaking, no
  exceptions** - every downstream provider implements it.
- The public API is what `src/outbox/__init__.py` exports
  (`test_public_api.py` is the gate). Adding an export is minor; renaming or
  removing one is breaking.
- Schema changes need a migration file plus an "Upgrading from vX" note in
  `docs/schema.md` - never edit `0001_initial.sql` in place once released.
- At `0.x`, breaking changes bump **minor** (SemVer major-zero rules).

## Docs that must stay in sync with code

When you change behavior, sweep all of these - they describe the same
surfaces independently and drift silently:

- `README.md` - user-facing behavior, config, schema, operational guidance.
- `docs/` - the published site covers the same ground as the README in more
  depth (`writing.md`, `delivering.md`, `schema.md`, `operations.md`); a
  behavior change that touches one almost always touches both.
- `docs/reference.md` - hand-maintained API reference for the root `outbox`
  package plus `outbox.migrations.ddl()`; a signature, field, default, or
  validation-rule change anywhere in the public surface must be transcribed
  here too.
- `src/outbox/.agents/skills/outbox-integrate`,
  `src/outbox/.agents/skills/outbox-new-provider`,
  `src/outbox/.agents/skills/outbox-review` - consumer-facing docs that quote
  API names, field lists, and index definitions. If you touch
  `OutboxMessage`, `OutboundMessage`, `MessageProvider`, the schema, or the
  write-path rules, check all three.
- Docstrings that state contracts (ordering, fencing, attempt counting) -
  they're load-bearing documentation, not decoration.

## Specs before code

Non-trivial changes - public API surface, `MessageProvider` protocol, schema,
or delivery semantics - start as a short design doc in `specs/`, reviewed in
its own `docs:` PR before implementation. `specs/README.md` defines exactly
when one is required and the lifecycle; `specs/TEMPLATE.md` is the format.
Bug fixes, docs, tests, and contract-preserving refactors don't need one.

Feature docs live in `specs/features/<slug>.md`, **not** `docs/features/`:
`docs/` is the source of the public site. A feature doc does not replace a
numbered spec; changes that need a spec still get one in its own PR first.

## Commits and PRs

- [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`,
  `fix:`, `docs:`, …, `!` or `BREAKING CHANGE:` for breaks).
- The repo squash-merges; **PR titles** are the enforced conventional-commit
  surface (a CI check validates them).
- The PR title decides the next release and is its changelog line: `fix` and
  `perf` bump patch, `feat` bumps minor, and a breaking change bumps minor at
  `0.x`. Other types release nothing. The rules live in `cliff.toml`.
- The Release workflow (`.github/workflows/release.yml`) runs only when the
  maintainer starts it. PyPI trusts that filename: don't rename it.
- Don't hand-edit the version in `pyproject.toml`. The workflow sets it in its
  own copy; git tags hold the real version.

## Owner-only steps

When a task reaches one of these, stop and say exactly which.

- Releases: starting the Release workflow, pushing version tags, PyPI
  account and trusted publisher settings, and the protection rules of the
  `pypi` GitHub environment.

## Not doing

Don't add these without asking.

- Real broker providers (Kafka, SQS, RabbitMQ, ...) in the core package.
