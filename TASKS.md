# Tasks

The live checklist. Each item names the files it lives in. No `TODO` in code without an entry
here.

## Now

## Later

- [ ] Once `specs/0007-permanent-errors.md` is accepted, build it: dead-letter permanent failures at once.
      Files: `src/outbox/errors.py`, `src/outbox/relay/dispatcher.py`
- [ ] Once `specs/0004-send-timeout.md` is accepted, build it: send timeout and lease check.
      Files: `src/outbox/config.py`, `src/outbox/relay/dispatcher.py`
- [ ] Once `specs/0002-one-claim-per-key.md` is accepted, build it: one claim per partition key.
      Files: `src/outbox/relay/claim.py`, `src/outbox/schemas.py`
- [ ] Once `specs/0003-topic-scoped-reclaim.md` is accepted, build it: reclaim only the relay's own topics.
      Files: `src/outbox/relay/claim.py`
- [ ] Once `specs/0005-graceful-stop.md` is accepted, build it: graceful stop.
      Files: `src/outbox/relay/dispatcher.py`, `src/outbox/relay/outcomes.py`
- [ ] Once `specs/0008-bounded-claim-cost.md` is accepted, build it: fast claims behind a deep keyed backlog.
      Files: `src/outbox/relay/claim.py`
- [ ] Once `specs/0009-batched-outcomes.md` is accepted, build it: batch delivered outcomes.
      Files: `src/outbox/relay/dispatcher.py`, `src/outbox/relay/outcomes.py`
- [ ] Once `specs/0006-crash-isolation.md` is accepted, build it: isolate a message that kills its worker.
      Files: `src/outbox/relay/claim.py`, `src/outbox/schemas.py`
- [ ] Decide whether an empty-string `partition_key` should be rejected. Today it is a real key, so
      all such messages block each other. File: `src/outbox/types.py`
- [ ] Add the `partition_key` exception to the "no ordering guarantee" wording, to match
      `AGENTS.md`. Files: `.github/copilot-instructions.md`, `specs/README.md`
- [ ] Update the pre-commit hook versions: ruff is pinned to v0.7.4 there, but the project
      requires 0.16.1 or newer. File: `.pre-commit-config.yaml`
- [ ] Owner only, before the first release: protect the `pypi` GitHub environment (deploy from `main` only, required
      reviewer), then set the same environment name on the PyPI trusted publisher. Until then the
      environment protects nothing. File: `.github/workflows/release.yml`
