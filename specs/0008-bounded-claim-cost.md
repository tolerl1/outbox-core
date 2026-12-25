# Spec 0008: Keep claims fast behind a deep keyed backlog

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: spec 0001, spec 0002, #10

## Problem

The claim query walks pending rows oldest first and checks each keyed one for an
earlier blocker. When one key is blocked with many messages behind it, every
claim by every relay walks all of them, including relays that only want other
messages. With 200,000 rows behind one key a claim took about 0.3 seconds,
against 1 to 3 ms without them. An earlier review measured 10 seconds or more
when Postgres chose a worse plan.

## Goals / Non-goals

Goals:

- One deep key no longer slows claims for everything else.
- No meaningful slowdown for unkeyed traffic or for many shallow keys.

Non-goals:

- Any change to which rows are claimable, or to oldest-first selection.
- Faster draining of a single key.

## Design

Three query shapes, measured on Postgres 18.7 with 2,000 unkeyed rows behind the
keyed ones, selecting a batch of 100 (best of three runs):

| Backlog | Current | Head of key | Skip scan |
|---|---|---|---|
| No keyed rows | 0.4 ms | 0.4 ms | 0.9 ms |
| 1 key, 100,000 blocked | 142 ms | 532 ms | 0.7 ms |
| 1,000 keys, 100 each | 0.5 ms | 1.0 ms | 11 ms |
| 100,000 keys, 1 each | 0.6 ms | 0.6 ms | 858 ms |

- **Head of key** replaces `NOT EXISTS` with "is this the key's lowest
  unresolved `id`". It still visits every blocked row.
- **Skip scan** jumps from key to key with a recursive query over
  `ix_outbox_partition_key_blocking`, reads only the first row of each key, and
  merges those with the oldest unkeyed rows. Its cost follows the number of keys.

Neither the current query nor the skip scan is good everywhere, so use each
where it is fast:

1. Run the skip scan, but stop after 1,000 keys.
2. If it ran out of keys before that limit, it has seen every key's first row.
   Use its result.
3. Otherwise there are many keys. Run the current query.

Each branch must lock its own rows with `FOR UPDATE SKIP LOCKED` before the
limit applies. If the lock came after, concurrent relays would pick the same
rows and skip each other's, and claim too few.

### Public API impact

None. Patch bump.

### Schema impact

One partial index for the unkeyed branch:

```sql
CREATE INDEX ix_outbox_pending_unkeyed ON outbox_message (available_at, id)
    WHERE status = 'pending' AND partition_key IS NULL;
```

If nothing has been released when this lands, it goes into `0001_initial.sql`
and `schemas.py` together, as spec 0001 did. Otherwise it needs a new
migration file and an "Upgrading from vX" note in `docs/schema.md`.

### Contracts and invariants

- **Per-key ordering**: must be identical. "The key's lowest unresolved `id`"
  and "no unresolved lower `id`" select the same row on one snapshot. If spec
  0002 lands, its extra check applies to both paths.
- **Oldest-first selection**: kept. Both branches are merged by
  `available_at, id`.
- **`attempts`, fencing, at-least-once**: unaffected. Only row selection changes.
- **No user data in SQL text**: unaffected. The new limits are constants or bind
  parameters.

## Failure modes

- **Many keys and one deep key together**: the limit is reached, the current
  query runs, and the claim is as slow as today plus about 11 ms.
- **Keys appear while the scan runs**: it reads one snapshot, so new rows are
  simply seen next time.
- **Bad plan**: two smaller queries with one index each leave Postgres less
  room to pick a sequential scan, but the tests must check the plan.

## Alternatives considered

- **Head of key only.** Rejected: the table shows it is slower where it matters.
- **Skip scan only.** Rejected: about 1,400 times slower with 100,000 keys.
- **A stored "blocked" flag per row.** Rejected: every outcome write would have
  to update the next row of its key, and writers would need to know about
  blockers when they enqueue.
- **A separate table per key state.** Rejected: a second source of truth.

## Test plan

Integration:

- The existing per-key tests run against both paths.
- A randomized comparison: on the same data, both paths return the same rows as
  the current query, above and below the key limit.
- Concurrent claimers still split the pending rows without double claims or
  short batches.
- A check that each path uses its index with 100,000 blocked rows. Assert on
  the plan, not on time.

## Docs impact

`docs/schema.md`, `docs/delivering.md` (the deep backlog warning), and the
index list in the `outbox-integrate` skill.

## Open questions

- Is the added complexity worth it before someone hits this? Monitoring the
  per-key backlog, documented in #10, may be enough for now.
- Is 1,000 keys the right limit? It should come from a benchmark that includes
  topic filters, which this one did not.
