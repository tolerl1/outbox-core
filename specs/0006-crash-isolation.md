# Spec 0006: Keep a message that kills its worker from dead-lettering others

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: spec 0005, #10

## Problem

Every message in a batch uses an attempt when it is claimed. If one message
kills the worker every time (out of memory, a crash in native code), the whole
batch loses an attempt with it, is claimed together again, and reaches
`dead_letter` together. In a test with a batch of 10 and five crashes, all ten
were dead-lettered. With the default batch size, one bad message can take 99
healthy ones with it.

## Goals / Non-goals

Goals:

- A message that keeps killing its worker is dead-lettered on its own.
- Every other message in the batch loses at most one attempt to it.

Non-goals:

- `max_attempts=1`. The first crash uses the only attempt there is.
- Working out which message caused a crash from a single crash.

## Design

Remember that a row's lease expired, and send such rows alone.

- New column `lease_expiries INTEGER NOT NULL DEFAULT 0`. Reclaim adds 1 when it
  returns a row to `pending`. `schedule_retry()` resets it to 0, because a
  recorded failure proves the worker survived.
- The normal claim adds `AND o.lease_expiries = 0`.
- A second claim takes one row with `lease_expiries > 0`, with the same topic and
  per-key rules, and sends it with nothing else in progress.
- When suspects are waiting, `run_forever()` alternates between one suspect and
  one normal batch, without sleeping after a suspect. Neither can starve the
  other.

After a crash, each healthy message is delivered on its own next turn. The bad
one crashes alone until it runs out of attempts.

### Public API impact

None. Minor bump for the schema and behavior change.

### Schema impact

One column and one partial index:

```sql
CREATE INDEX ix_outbox_suspect ON outbox_message (available_at, id)
    WHERE status = 'pending' AND lease_expiries > 0;
```

If nothing has been released when this lands, it goes into `0001_initial.sql`
and `schemas.py` together, as spec 0001 did. Otherwise it needs a new
migration file and an "Upgrading from vX" note in `docs/schema.md`. The
documented requeue query must also reset the column.

### Contracts and invariants

- **At-least-once**: unaffected.
- **`attempts` at claim time only**: unaffected. The new column counts something
  else and never decides dead-lettering.
- **Per-key ordering**: a suspect still blocks its key in both claims. The
  blocking check must not look at `lease_expiries`.
- **Fencing, call discipline**: unaffected. Suspect and normal cycles run one
  after the other in the same worker.

## Failure modes

- **Slow batches**: leases also expire when a batch is merely slow, so its tail
  becomes suspects and is sent one at a time. That is slower, but safe, and a
  sign the lease is too short. Spec 0004 makes that visible.
- **Many suspects after an outage of the workers**: they drain one at a time per
  relay, alternating with normal batches, so new traffic is not held up.
- **Several relays**: each may run one suspect. A crash takes only its own
  process down.
- **Mixed versions**: an older relay ignores the column and claims suspects in
  normal batches, which is today's behavior.

## Alternatives considered

- **Mark each message just before sending it.** Precise, but adds one more
  database write to every send.
- **Tag suspects through `last_error`.** Rejected: it overwrites the provider's
  error and makes the claim depend on free text.
- **Recommend `batch_size=1`.** Rejected: it costs everyone throughput.

## Test plan

Integration:

- Simulated crash loop with one bad message in a batch of ten: the bad one ends
  in `dead_letter`, the other nine in `delivered` with two attempts.
- A suspect is never claimed together with another row.
- A failed send resets `lease_expiries`.
- Suspects and normal rows both progress when both are waiting.
- A keyed suspect still blocks later messages with its key.

## Docs impact

`docs/operations.md` (shutdown, requeue, monitoring), `docs/delivering.md`,
`docs/schema.md`, and the index list in the `outbox-integrate` skill.

## Open questions

- Is a crash that repeats common enough here to justify a column? If not, the
  documented workaround (a smaller `batch_size`) may be enough. This spec is
  the least urgent of the set.
