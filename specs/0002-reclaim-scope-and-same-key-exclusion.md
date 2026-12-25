# Spec 0002: Scope lease reclaim to the relay's topics, and make same-key exclusion hold in both directions

- **Status**: Draft
- **Author(s)**: Claude (agent), driven by toler1
- **Date**: 2026-12-25
- **Related**: Spec 0001 (per-key ordering); found in a review of `main` at 3cf1133

## Problem

Two places where the relay does something the docs say it does not.

**1. Lease reclaim ignores the relay's `topics` filter.** `Relay.poll_once()`
calls `reclaim_expired_leases(session, max_attempts=...)` with its own
`RetryPolicy.max_attempts`, and the reclaim statement matches every expired
`claimed` row in the table. A relay only *claims* rows for its `topics`, but
it *reclaims* rows for all of them. With two relays on different topics and
different retry policies, the stricter one decides the other's rows:

- Relay A: `topics=["a"]`, `max_attempts=3`. Relay B: `topics=["b"]`,
  `max_attempts=10`.
- A topic-b row is on attempt 3 when relay B's process dies mid-send.
- Relay A's next reclaim pass sees `attempts >= 3` and dead-letters it. Relay
  B's policy allowed seven more attempts.

Running one relay per topic with its own policy is the reason `topics`
exists, so this is the configuration the bug hits.

**2. Same-key messages can be claimed concurrently.** The claim predicate
blocks a keyed row only on rows with a *lower* `id` that are `pending` or
`claimed`. Nothing blocks a lower-id row from being claimed while a
higher-id same-key row is in flight. Two ways to get there:

- Overlapping writers. Transaction T1 inserts row 1 (key k), T2 inserts row
  2 (key k) and commits first. Row 2 is claimed. T1 commits. Row 1 has no
  lower-id blocker, so it is claimed while row 2 is still `claimed`.
- Dead-letter requeue. Row 1 dead-letters, row 2 becomes claimable and is
  claimed, and an operator requeues row 1 while row 2 is in flight.

`AGENTS.md`, `docs/delivering.md`, and the `RelayConfig` docstring all say
same-key messages are "never claimed concurrently" with no exception. The
docs do admit that overlapping writers can be claimed out of id order, but
not that they can be in flight together. A provider that relies on one
in-flight send per key (a session, a FIFO group with a single consumer)
gets two.

## Goals / Non-goals

Goals:

- A relay with a `topics` filter reclaims and dead-letters only rows on
  those topics.
- A keyed row is not claimed while any other row sharing its key is
  `claimed`, whichever has the lower `id`, to the extent a single claim
  statement can enforce it (see Failure modes for the remaining window).
- No change for unkeyed rows or for a relay with `topics=None`.

Non-goals:

- Fixing delivery order for overlapping writers. Row 2 still goes out before
  row 1 in the example above; that stays documented as the writer's job.
- Per-topic retry policies inside one relay.
- Any `MessageProvider` change.

## Design

**Reclaim.** `reclaim_expired_leases` gains an optional `topics` parameter,
applied as `topic IN (...)` on the reclaim `UPDATE`, with the same
empty-list rejection `claim_batch` has. `Relay.poll_once()` passes
`self._config.topics`.

**Claim predicate.** Add a second blocking condition:

```sql
AND (
    o.partition_key IS NULL
    OR (
        NOT EXISTS (                       -- unchanged: earlier unresolved row
            SELECT 1 FROM outbox_message blocker
            WHERE blocker.partition_key = o.partition_key
              AND blocker.id < o.id
              AND blocker.status IN ('pending', 'claimed')
        )
        AND NOT EXISTS (                   -- new: any same-key row in flight
            SELECT 1 FROM outbox_message inflight
            WHERE inflight.partition_key = o.partition_key
              AND inflight.status = 'claimed'
        )
    )
)
```

Two subqueries instead of one widened subquery, because dropping the
`id < o.id` bound from the existing one would make the head row of a key
scan that key's whole pending backlog on every poll.

### Public API impact

None at the root. `reclaim_expired_leases` is internal
(`outbox.relay.claim`); the new parameter is optional. Behavior changes for
existing deployments, so this ships as a `fix:`.

### Schema impact

The new subquery wants an index on `(partition_key)` scoped to
`status = 'claimed' AND partition_key IS NOT NULL`. The existing
`ix_outbox_partition_key_blocking` covers it only by walking every
unresolved row for the key. Nothing has been released yet (no version
tags), so the index can go into `0001_initial.sql` and `schemas.py`
together; after a release it would need `0002_*.sql` and an upgrade note.

### Contracts and invariants

- At-least-once: unaffected. Reclaim still returns or dead-letters every
  expired row; a different relay does it.
- Ordering: the carve-out becomes closer to what the docs already state. No
  new ordering promise.
- `attempts` at claim time, outcome fencing, `updated_at` on every
  transition, no user data in SQL text (topics stay bind parameters):
  unaffected.

## Failure modes

- **A topic with no running relay is never reclaimed.** Today any relay
  cleans up any topic. After this change, expired rows on a topic nobody
  serves stay `claimed`, and a keyed one keeps blocking its key across
  topics (key blocking is global). They were not going to be delivered
  anyway, but they now show up as stuck `claimed` rows instead of `pending`.
  Operations docs need a query for "claimed with an expired lease".
- **Remaining window for concurrent claims.** The new check reads committed
  state. If worker 1's claim of row 2 has not committed when worker 2's
  statement takes its snapshot, and row 1 committed in between, worker 2
  does not see row 2 as `claimed` and takes row 1. The window shrinks from
  the length of a send to the length of a claim statement, but it is not
  zero. Closing it needs a per-key lock (see Alternatives).
- **Requeue while in flight.** Covered by the new check: the requeued row
  waits until the in-flight same-key row resolves.

## Alternatives considered

- **Document instead of fix (both issues).** Say all relays on a table must
  share `max_attempts`, and narrow "never claimed concurrently" to
  non-overlapping writers. Cheapest, and honest, but it gives up the reason
  to use `topics` and the property providers most want from a key.
- **`pg_advisory_xact_lock(hashtext(partition_key))` in the claim.** Closes
  the remaining window. Rejected for now: spec 0001 chose to avoid a
  coordination primitive, and hash collisions serialize unrelated keys.
- **Store `max_attempts` on the row at enqueue.** Makes reclaim
  policy-independent, but it is a schema and writer API change for a
  problem the topic filter already solves.

## Test plan

Integration (real Postgres):

- A relay filtered to topic a leaves an expired topic-b row `claimed`; a
  relay filtered to topic b reclaims it under its own `max_attempts`.
- `topics=None` still reclaims every topic.
- A committed lower-id row is not claimable while a higher-id same-key row
  is `claimed`, and becomes claimable once it resolves.
- A requeued dead letter is not claimable while a newer same-key row is
  `claimed`.
- `EXPLAIN` on the claim query uses the new index for the in-flight check.

Unit: empty `topics` is rejected by `reclaim_expired_leases`.

## Docs impact

`AGENTS.md` (contract 2 wording and the repo map), `docs/delivering.md`
(per-key ordering, the requeue caveat), `docs/operations.md` (stuck
`claimed` rows on unserved topics), `docs/schema.md` and all three skills
(index list), `docs/reference.md` (nothing at the root; check the
`RelayConfig.topics` text), and the `claim_batch` and `_reclaim_stmt`
docstrings.

## Open questions

- Is the remaining claim-statement window acceptable, or should the
  advisory lock go in now?
- Should a relay with a `topics` filter log when it sees expired rows on
  other topics, so an unserved topic is visible?
