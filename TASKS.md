# Tasks

The live checklist. Each item names the files it lives in. No `TODO` in code without an entry
here.

## Now

- [ ] Owner only: protect the `pypi` GitHub environment (deploy from `main` only, required
      reviewer), then set the same environment name on the PyPI trusted publisher. Until then the
      environment protects nothing. File: `.github/workflows/release.yml`

## Later

- [ ] Spec: stop two same-key messages being claimed at once after overlapping writes or a requeue.
      File: `src/outbox/relay/claim.py`
- [ ] Spec: limit lease reclaim to the relay's own topics. File: `src/outbox/relay/claim.py`
- [ ] Spec: send timeout, and a lease check before each send. Files:
      `src/outbox/relay/dispatcher.py`, `src/outbox/config.py`
- [ ] Spec: graceful stop, and not charging unsent messages for a crash or shutdown. Files:
      `src/outbox/relay/dispatcher.py`, `src/outbox/relay/claim.py`
- [ ] Spec: dead-letter permanent failures such as `PayloadTooLargeError` at once. Files:
      `src/outbox/errors.py`, `src/outbox/relay/dispatcher.py`
- [ ] Spec: cheaper claims behind a deep keyed backlog, and batched outcome writes. Files:
      `src/outbox/relay/claim.py`, `src/outbox/relay/outcomes.py`
- [ ] Decide whether an empty-string `partition_key` should be rejected. Today it is a real key, so
      all such messages block each other. File: `src/outbox/types.py`

- [ ] Add the `partition_key` exception to the "no ordering guarantee" wording, to match
      `AGENTS.md`. Files: `.github/copilot-instructions.md`, `specs/README.md`
- [ ] Update the pre-commit hook versions: ruff is pinned to v0.7.4 there, but the project
      requires 0.16.1 or newer. File: `.pre-commit-config.yaml`
