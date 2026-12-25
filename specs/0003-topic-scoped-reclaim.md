# Spec 0003: Limit lease reclaim to the relay's own topics

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: #10

## Problem

`RelayConfig(topics=[...])` limits what a relay claims, but not what it
reclaims. Every poll, a relay reclaims expired leases for the whole table and
applies its own `max_attempts`. A relay with `max_attempts=1` for one topic
therefore dead-letters another relay's message after its first expired lease,
even if that relay allows ten attempts.

## Goals / Non-goals

Goals:

- A relay only returns to pending, or dead-letters, rows it could have claimed.

Non-goals:

- Different `max_attempts` for relays that share a topic. That stays
  unsupported and documented.
- Storing `max_attempts` on the row.

## Design

`reclaim_expired_leases()` takes the same `topics` argument as `claim_batch()`
and adds `topic IN (...)` to the query that selects expired rows. `None` means
all topics, as it does for claiming. An empty list raises `ValueError`.
`Relay.poll_once()` passes `self._config.topics`.

The filter covers both outcomes, on purpose. Filtering only the dead-letter
half would let a foreign relay keep returning a crashing message to `pending`,
and it would never be dead-lettered.

### Public API impact

None. `outbox.relay.claim` is internal. Minor bump, because reclaim behavior
changes for topic-filtered relays.

### Schema impact

None. `ix_outbox_claimed_lease` still finds the expired rows, and the topic is
a filter on that small set.

### Contracts and invariants

- **At-least-once**: unaffected. An expired row whose topic no relay serves
  stays `claimed` instead of `pending`. Nobody would have claimed it either way,
  and a relay for that topic reclaims it as soon as one starts.
- **Per-key ordering**: unaffected. `claimed` and `pending` rows both block
  later messages with the same key, across topics.
- **Poison-message guard**: kept, and now always applied with the policy of a
  relay that serves the topic.
- **`attempts`, fencing**: unaffected.

## Failure modes

- **The only relay for a topic is down**: its expired rows wait until it
  returns. Today another relay would move them to `pending`, where they would
  wait just the same. The "expired claims" monitoring query shows them.
- **Mixed versions**: a relay without this change still reclaims table-wide
  until it is upgraded.

## Alternatives considered

- **Filter only the dead-letter half.** Rejected: it defeats the
  poison-message guard, as above.
- **Store `max_attempts` per row at claim time.** Rejected: a schema change to
  solve what a filter solves.
- **Document one `max_attempts` per table.** Done as an interim step in #10.

## Test plan

Integration:

- A relay for topic A leaves an expired topic B row untouched, whether or not
  it has attempts left.
- A relay for topic B reclaims it, and dead-letters it at its own limit.
- `topics=None` reclaims every topic.
- An empty list raises `ValueError`.

## Docs impact

`docs/delivering.md` (Topic filtering), `docs/operations.md`, and the
`outbox-integrate` skill, which all describe table-wide reclaim or one shared
`max_attempts`.

## Open questions

None.
