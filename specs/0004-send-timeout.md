# Spec 0004: Bound each send by a timeout and the lease

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: spec 0002, spec 0005, #10

## Problem

The relay awaits `send()` with no limit and never looks at its own lease.

- One `send()` that never returns stalls that relay's poll loop for good, and
  nothing is logged.
- A slow batch keeps sending messages whose lease has already expired. Another
  relay may have reclaimed them, so they are sent twice, and same-key messages
  can arrive out of order. On a last attempt the row ends as `dead_letter`
  although the message was delivered.

## Goals / Non-goals

Goals:

- No `send()` that honors cancellation can stall a relay.
- The relay never starts a send for a lease it knows has expired.

Non-goals:

- Extending leases (a heartbeat). It can build on this later, but without a
  timeout it would let a hung send hold its lease forever.
- Bounding a provider that blocks the event loop or ignores cancellation.

## Design

Add one optional setting: `RelayConfig.send_timeout: timedelta | None = None`.
It must be positive and shorter than `lease_duration`.

`poll_once()` records `time.monotonic()` just before the claim statement, so the
relay's view of the lease always ends before the database's. For each message:

1. `remaining = lease_duration - elapsed`, less a margin of 10% of
   `lease_duration` that leaves time to write the outcome.
2. If nothing remains, don't send. Log a `WARNING`, leave the row `claimed`, and
   count it as `failed`, the same as a failed outcome write today.
3. Otherwise run the send in `asyncio.timeout(min(send_timeout, remaining))`.
   With `send_timeout` unset, `remaining` is the limit.

A timeout raises `TimeoutError`, which the existing failure path retries or
dead-letters like any other error.

### Public API impact

One optional config field, so a minor bump. The lease limit applies even
without it, so a send that used to outlive its lease now fails. The
`MessageProvider` shape does not change.

### Schema impact

None.

### Contracts and invariants

- **At-least-once**: unaffected. A timed-out send may still have reached the
  transport, so its retry can be a duplicate, which the contract allows.
- **`attempts` at claim time only**: unaffected. A message skipped in step 2
  has still used an attempt. Spec 0005 can give it back.
- **Fencing**: unaffected. Outcome writes now normally land inside the lease,
  so they are fenced out less often.
- **Lease sizing**: the sizing rule stays. Undersized leases now show up as
  warnings instead of silent duplicates.

## Failure modes

- **Transport hangs**: every send in the batch times out. With no
  `send_timeout`, the first can use the whole lease and the rest are skipped, so
  the docs should recommend setting it.
- **Skipped on a last attempt**: the row is dead-lettered on reclaim without
  having been sent. That happens today too; spec 0005 fixes it.
- **Provider swallows cancellation**: the send can still overrun. Documented as
  a provider bug.
- **Clock changes**: none, because the relay uses a monotonic clock and the
  database keeps its own.

## Alternatives considered

- **Leave it to providers.** Documented in #10, but one provider that forgets
  still stalls the relay silently.
- **Require `send_timeout`.** Rejected: it breaks every existing config, and the
  lease already gives a sensible limit.
- **Heartbeat only.** Rejected: it hides a hung send instead of ending it.

## Test plan

Unit: `send_timeout` validation (zero, negative, not shorter than the lease).

Integration:

- A hanging send fails with `TimeoutError`, is retried, and the loop goes on.
- With no `send_timeout`, a hanging send ends before the lease does.
- In a batch that overruns its lease, later messages are never passed to
  `send()`, and each logs a warning.
- A timeout on the last attempt dead-letters the row.

## Docs impact

`docs/delivering.md` (providers, lease sizing), `docs/reference.md`, and the
`outbox-new-provider` and `outbox-integrate` skills.

## Open questions

- Is 10% the right margin, or should it be a fixed second? Leaning 10%, so it
  scales with short leases.
