# Spec 0002: Enforce one in-flight claim per partition key

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: spec 0001, #10

## Problem

Contract 2 says messages sharing a `partition_key` are never claimed
concurrently. The claim query only looks for unresolved rows with a *lower*
`id`, so there are two ways to break that:

- **Overlapping writers.** `id` 1 is inserted but not committed. `id` 2 commits
  and is claimed. `id` 1 commits, sees no earlier blocker, and is claimed too.
- **Requeue.** `id` 1 is dead-lettered, `id` 2 is claimed, and the documented
  requeue query puts `id` 1 back while `id` 2 is still being sent.

Both reproduce on Postgres 16.2 and 18.7. A provider or consumer that relies on
one send at a time per key then gets two.

## Goals / Non-goals

Goals:

- At most one row per non-null `partition_key` is `claimed` at any time, with
  no exceptions, enforced by the database.
- No cost for unkeyed rows.

Non-goals:

- Restoring order. In both cases above, `id` 1 is still sent after `id` 2.
- Stopping a late send. A worker whose lease expired may still be inside
  `send()` when the next message is claimed (see spec 0004).

## Design

Two parts. A partial unique index makes a second claim impossible:

```sql
CREATE UNIQUE INDEX ix_outbox_claimed_key ON outbox_message (partition_key)
    WHERE status = 'claimed' AND partition_key IS NOT NULL;
```

A second predicate in the claim query avoids the conflict in the normal case.
It is one probe of that index:

```sql
AND (o.partition_key IS NULL OR NOT EXISTS (
    SELECT 1 FROM outbox_message inflight
    WHERE inflight.partition_key = o.partition_key
      AND inflight.status = 'claimed'
))
```

The predicate alone leaves a small window: a claim that has not committed yet is
invisible to the next one. There the index makes the second claim wait for the
first, then fail with a unique violation. `poll_once()` catches that violation
(matched by constraint name) and a deadlock error, rolls back, and retries the
claim up to three times. After that it treats the cycle as having claimed
nothing.

Prototype on Postgres 18.7: with the first claim committed, the second claims
nothing until the first resolves. With the first claim still open, the second
waits, fails on `ix_outbox_claimed_key`, and its retry claims only other rows.

### Public API impact

None. Patch bump: this restores documented behavior.

### Schema impact

One new partial unique index. If nothing has been released when this lands, it
goes into `0001_initial.sql`
and `schemas.py` together, as spec 0001 did. Otherwise it needs a new
migration file and an "Upgrading from vX" note in `docs/schema.md`.

Creating it fails if two same-key rows are already `claimed`, so the upgrade
note must say to stop the relays and let their leases expire first.

### Contracts and invariants

- **At-least-once**: unaffected. A failed claim rolls back and changes no row.
- **No-ordering contract**: contract 2 gets stronger. The two exceptions
  listed in `AGENTS.md` go away for claiming, and stay for order.
- **`attempts` at claim time only**: unaffected. A rolled-back claim also rolls
  back its increment.
- **Fencing, transaction ownership**: unaffected. `enqueue()` inserts `pending`
  rows, which the index does not cover, so it can never hit a violation.

## Failure modes

- **Conflict**: the whole batch rolls back, unkeyed rows included, and is
  retried at once. This needs two writers or a requeue on one key within the
  few milliseconds a claim takes.
- **Deadlock**: two claims that each hold a key the other wants. Postgres
  aborts one, which retries.
- **Worker dies while claiming**: its transaction rolls back and the waiting
  claim proceeds.
- **Older relay without the retry** during a rolling upgrade: it logs a failed
  poll cycle and tries again after `poll_interval`.

## Alternatives considered

- **Predicate only.** Rejected: it narrows the window but doesn't close it.
- **Advisory lock per key.** Rejected for the reasons in spec 0001, and it only
  helps callers that take the lock.
- **Document the exceptions.** Done as an interim step in #10. Consumers would
  still have to handle them.

## Test plan

Integration:

- Overlapping writers: the lower `id` is not claimable while the higher one is
  `claimed`, and is once it resolves.
- Requeue during an in-flight same-key send: same assertion.
- Two claims racing on one key with the first held open: one wins, the other
  retries and still returns the unkeyed rows.
- Existing concurrent-claimer tests pass unchanged.
- The schema comparison test covers the new index.

## Docs impact

`AGENTS.md` contract 2, `docs/delivering.md` (the "claimed at once" caveat),
`docs/schema.md`, `docs/operations.md` (requeue), and the index list in the
`outbox-integrate` skill.

## Open questions

- What the extra index costs on keyed claims and outcomes. Not measured yet;
  measure it before accepting this spec.
