# Spec 0007: Dead-letter permanent failures at once

- **Status**: Implemented
- **Author(s)**: AI agent, for toler1
- **Date**: 2026-12-25
- **Related**: #10

## Problem

Some failures can't succeed on a retry: a payload over the transport's limit, a
rejected schema, a topic that doesn't exist. The relay retries them like any
other. Core even defines `PayloadTooLargeError` for one of these cases, and
gives it no special treatment. Such a message is sent `max_attempts` times,
blocks its partition key for the whole backoff schedule, and only then shows up
as a dead letter. The longer retry schedule now recommended in the docs makes
that wait longer.

Core defines this signal and providers raise it, so it should be settled before
provider packages are built on the current behavior.

## Goals / Non-goals

Goals:

- A provider can say "don't retry this", and the relay dead-letters the message
  on that attempt.

Non-goals:

- Core deciding which transport errors are permanent. Only providers know.
- Any change to the `MessageProvider` shape.

## Design

Add one exception and make the existing one a subclass:

```python
class PermanentDeliveryError(OutboxError):
    """Raised by a provider when retrying can't succeed."""


class PayloadTooLargeError(PermanentDeliveryError): ...
```

`Relay._handle_failure()` dead-letters when the error is a
`PermanentDeliveryError` or the policy is out of attempts. The write, the
`ERROR` log and the `dead_lettered` count are the existing ones. Providers keep
the original error with `raise PermanentDeliveryError(...) from error`.

### Public API impact

One new export, `outbox.PermanentDeliveryError`. Minor bump. Behavior changes
for a provider that already raises `PayloadTooLargeError`: its messages are
dead-lettered on the first attempt. That belongs in the release note.

### Schema impact

None.

### Contracts and invariants

- **At-least-once**: unaffected. The row is parked in `dead_letter` with its
  payload and can be requeued.
- **Single-attempt `send()`**: unaffected. The relay still owns the decision to
  retry; the provider only gives it more information.
- **`attempts`, fencing, `worker_id` on dead letters**: unaffected.
- **Per-key ordering**: a permanent failure unblocks its key sooner, exactly as
  running out of attempts does.
- **Broker-agnostic core**: the signal is generic. No transport detail enters
  core.

## Failure modes

- **A provider marks a temporary error as permanent**: messages are
  dead-lettered during an outage. The docs should say to use this only when the
  same message can never succeed, and never for authentication or network
  errors.
- **A misconfigured limit** dead-letters a lot of messages quickly. They are
  intact and can be requeued after the fix.
- **Outcome write fails**: the row stays `claimed` and is sent again after its
  lease, as today.

## Alternatives considered

- **Special-case `PayloadTooLargeError`.** Rejected: it puts one transport
  concern in core and helps no other permanent failure.
- **Return a result from `send()`.** Rejected: it breaks every provider.
- **A list of exception types in `RelayConfig`.** Rejected: the knowledge
  belongs to the provider, not to each application.

## Test plan

Unit: `PayloadTooLargeError` is a `PermanentDeliveryError` and an `OutboxError`;
the public API test lists the new export.

Integration:

- Each error dead-letters on attempt 1, with one `send()` call, one `ERROR`
  record, and the error in `last_error`.
- Any other `OutboxError` or exception is still retried.
- A later message with the same key is claimable straight away.

## Docs impact

`docs/delivering.md`, `docs/reference.md`, the `MessageProvider` docstring, and
the `outbox-new-provider` skill, which all say the relay retries every error.

## Open questions

None.
