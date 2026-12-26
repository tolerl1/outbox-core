# Spec 0005: Graceful stop that returns unsent messages

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: spec 0004, #10

## Problem

The only way to stop `run_forever()` is to cancel it. Every unfinished message
in the batch, sent or not, then stays `claimed` until its lease expires and has
used an attempt. Messages on their last attempt are dead-lettered without ever
being sent. In a test with ten messages on their last attempt, cancelling after
two sends dead-lettered the other eight. A routine deploy should cost nothing.

## Goals / Non-goals

Goals:

- A planned stop finishes the sends in progress and returns the rest to
  `pending` at once, with their attempt given back.

Non-goals:

- Crashes. A dead process can't release anything (see spec 0006).
- Changing cancellation, which stays immediate.
- Installing signal handlers. That belongs to the application.

## Design

Add `Relay.stop()`: synchronous, safe to call more than once, and final for that
instance. It sets an event.

- `run_forever()` checks the event before each cycle and waits on it instead of
  sleeping, so an idle relay stops at once. It then returns normally.
- Inside a batch, each message checks the event just before `send()`. Messages
  already being sent finish and record their outcome. The others are collected.
- At the end of the batch, one fenced statement releases the collected rows:

```sql
UPDATE outbox_message
SET status = 'pending', attempts = attempts - 1, claimed_at = NULL,
    lease_expires_at = NULL, worker_id = NULL, updated_at = now()
WHERE id = ANY(:ids) AND status = 'claimed' AND worker_id = :worker_id
```

`RelayCycleResult` gains `released: int = 0`, so its counts still add up to
`claimed`.

If spec 0004 is accepted, the messages it skips because the lease ran out use
the same release. The fence makes that safe if another relay got there first.

### Public API impact

A new method and a new result field with a default. Minor bump.

### Schema impact

None.

### Contracts and invariants

- **`attempts` increments at claim time only**: this needs a carve-out, and is
  the reason for the spec. The rule exists so that a message that kills its
  worker still uses an attempt. A released message was never passed to `send()`
  and its worker is alive, so it can't be that message. New wording: outcome
  writers never touch `attempts`; only the release of a message that was never
  passed to `send()` may give back the attempt its claim used.
- **At-least-once**: unaffected. Release only moves a row to `pending`.
- **Fencing**: the release uses the same fence and runs before `poll_once()`
  returns, so the call-discipline rule in `outcomes.py::_fenced` holds.
- **Per-key ordering**: unaffected. A released row blocks its key as before, but
  is claimable at once instead of after the lease.

## Failure modes

- **Release fails** (a database blip): logged, and the rows wait for their lease
  as they do today.
- **Process killed while stopping**: same as a crash today.
- **A send hangs during the stop**: the stop waits for it. Spec 0004 bounds
  that. Until then the application can cancel after its own deadline.
- **Lease expired first**: the fence skips the row and the other relay's result
  stands.

## Alternatives considered

- **Release on cancellation too.** Rejected: it needs a shielded database write
  during cancellation, and makes "cancel is immediate" untrue.
- **Release without giving the attempt back.** Rejected: frequent deploys would
  still use up attempts on messages nobody tried to send.
- **Stop claiming and send the whole batch.** Rejected: a full batch can take
  longer than a typical shutdown grace period.

## Test plan

Unit: `stop()` during the idle wait returns promptly; calling it twice is fine;
calling it before `run_forever()` makes that return at once.

Integration:

- Stop mid-batch: sends in progress are recorded, the rest are `pending` with
  their previous `attempts` and no claim fields.
- Rows on their last attempt survive a stop.
- A row reclaimed by another relay is not touched by the release.
- A failed release leaves the rows `claimed` and does not raise.

## Docs impact

`AGENTS.md` (the `attempts` invariant), `docs/operations.md` (shutdown),
`docs/reference.md`, and the `outbox-integrate` skill.

## Open questions

- Should a stopped relay be restartable? Leaning no: creating a new one is easy,
  and it avoids a race between `stop()` and a restart.
