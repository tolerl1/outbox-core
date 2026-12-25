# Tasks

The live checklist. Each item names the files it lives in. No `TODO` in code without an entry
here.

## Now

## Later

- [ ] Decide whether an empty-string `partition_key` should be rejected. Today it is a real key, so
      all such messages block each other. File: `src/outbox/types.py`
- [ ] Add the `partition_key` exception to the "no ordering guarantee" wording, to match
      `AGENTS.md`. Files: `.github/copilot-instructions.md`, `specs/README.md`
- [ ] Update the pre-commit hook versions: ruff is pinned to v0.7.4 there, but the project
      requires 0.16.1 or newer. File: `.pre-commit-config.yaml`
- [ ] Owner only, before the first release: protect the `pypi` GitHub environment (deploy from `main` only, required
      reviewer), then set the same environment name on the PyPI trusted publisher. Until then the
      environment protects nothing. File: `.github/workflows/release.yml`
