# Spec 0009: Batch delivered outcomes

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: spec 0004, #10

## Problem

Each delivered message is recorded in its own transaction, so bookkeeping limits
a relay however fast the transport is. One relay process with a provider that
does no work reached 569 to 965 messages per second. At that rate, a backlog of
one million messages needs 17 to 29 minutes of bookkeeping alone. An earlier
review's prototype that recorded each batch of 100 in one statement was 13 to
19 times faster.

## Goals / Non-goals

Goals:

- Far less database work per delivered message when sends are fast.
- No added delay that matters when sends are slow.

Non-goals:

- Batching retries and dead letters. They are rare and carry their own values.
- Batch sending. That would need a new provider protocol.

## Design

Collect the ids of delivered messages and write them together:

```sql
UPDATE outbox_message
SET status = 'delivered', delivered_at = now(), updated_at = now(),
    claimed_at = NULL, lease_expires_at = NULL, worker_id = NULL
WHERE id = ANY(:ids) AND status = 'claimed' AND worker_id = :worker_id
RETURNING id
```

The relay flushes when 50 ids are waiting, when the oldest has waited 100 ms,
and at the end of every batch before `poll_once()` returns. Ids missing from
`RETURNING` were fenced out and are logged as they are today.

If a flush fails, each of its messages is written once on its own, so one
problem doesn't affect the others. Those that fail again stay `claimed`, exactly
as after a failed outcome write today.

### Public API impact

None. The two limits start as internal constants. Minor bump, because the
duplicate window changes.

### Schema impact

None. The update finds rows by primary key.

### Contracts and invariants

- **At-least-once**: kept, but duplicates after a crash become likelier. Today
  a crash can repeat the messages being sent or recorded at that moment. With
  this change it can also repeat up to 50 that finished in the last 100 ms.
- **One message's failure must not affect its siblings**: kept by the
  one-by-one fallback.
- **Fencing and call discipline**: same fence, and nothing stays unwritten when
  `poll_once()` returns.
- **Per-key ordering**: unaffected. A key's next message waits until the flush
  is committed, and a batch holds only one message per key.
- **Lease sizing**: a delivered message must be written before its lease ends.
  100 ms fits in the 10% margin of spec 0004 for leases of one second or more.

## Failure modes

- **Worker dies before a flush**: the waiting messages are sent again after
  their lease expires. Consumers already have to handle duplicates.
- **Database down**: the flush and the fallback fail, and the rows stay
  `claimed`, as today.
- **Cancellation**: waiting ids are lost and those messages are repeated. A
  graceful stop (spec 0005) flushes first.
- **Lease expired while waiting**: the fence skips that id and it is logged.

## Alternatives considered

- **Write once per batch.** Rejected: with slow sends, messages would wait for
  the whole batch and a crash could repeat all of it.
- **Run more relays.** Works today (about 2,400 messages per second with four in
  the earlier review) and stays the answer beyond one process.
- **Raise `dispatch_concurrency`.** Helps up to about 965 messages per second
  here, then the database round trips dominate.

## Test plan

Integration:

- A fast batch of 100 uses at most a few outcome statements.
- With slow sends, each message is recorded within about 100 ms.
- A failed flush falls back to single writes, and one bad id doesn't stop the
  rest.
- A reclaimed id inside a flush is skipped and logged; the others are written.
- Nothing is left unwritten when `poll_once()` returns.

## Docs impact

`docs/delivering.md` (concurrency, pool size), `docs/index.md` (at-least-once),
and `docs/operations.md` (shutdown).

## Open questions

- Does anyone need more than about 900 messages per second from one process? If
  not, this can wait.
- Should the two limits be settings? Leaning no until someone needs to change
  them.
