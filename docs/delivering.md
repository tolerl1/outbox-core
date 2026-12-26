# Delivering

## Implementing a provider

Implement the `outbox.MessageProvider` protocol for your transport - it's a
`typing.Protocol`, so there is nothing to subclass, only a shape to match:

```python
from outbox import OutboundMessage


class MyProvider:
    async def send(self, message: OutboundMessage) -> None: ...
```

Raise on failure, don't retry internally - the relay owns retry, backoff,
and dead-lettering. A caught-and-logged exception that returns normally
looks like a successful delivery to the relay: the row gets marked
`delivered` even though nothing was sent. That's the dual-write bug
relocated into the provider.

The relay limits every send. `RelayConfig(send_timeout=...)` caps a single
`send()`, and no send may run past 90% of the lease. A send that runs out of
time is cancelled, fails with `TimeoutError`, and is retried like any other
failure. Set a client timeout in your provider as well, a little shorter, so
that you get the client's own error. Don't swallow `asyncio.CancelledError`, and
don't block the event loop: the relay can't stop a send that does.

Raise `outbox.PermanentDeliveryError` when sending the same message again can
never succeed, for example because the transport rejects its format. The relay
dead-letters it at once, which also frees its partition key. Don't raise it for
network, authentication, or throttling errors: an outage would then dead-letter
your whole backlog.

`send()` must be `async def`. `isinstance(provider, MessageProvider)` only
checks that a `send` attribute exists, so a synchronous one passes that check,
then sends the message on every attempt and still ends up dead-lettered.

The `OutboundMessage` you receive carries the row's `id` - stable across
redeliveries, so it's the dedup key to propagate to consumers (put it in a
transport message id/header; it is unique per outbox table only, so prefix it
with the service name if several services share a destination) - plus `topic`, `payload`, `content_type`
(`application/json` for dict payloads), `headers`, and `partition_key`.
Map `headers` onto the transport's native metadata mechanism, and
`partition_key` (when set) onto its partitioning/grouping concept if one
exists - see "Per-key ordering" below for what a non-null value guarantees
about the order `send()` is called in.

If the transport has a hard message-size limit, check `len(message.payload)`
and raise `outbox.PayloadTooLargeError` rather than silently truncating - the
core enforces no limit because it's transport-agnostic, so the check
belongs in the provider. It is a `PermanentDeliveryError`, so the message is
dead-lettered at once.

`outbox.InMemoryProvider` is a real reference implementation, useful for
local development and tests - sent messages land in `.sent` for assertions.

## Running a relay

```python
from datetime import timedelta
from outbox import Relay, RelayConfig, RetryPolicy

config = RelayConfig(
    retry_policy=RetryPolicy(
        max_attempts=12,
        base_backoff=timedelta(seconds=1),
        max_backoff=timedelta(minutes=5),
        jitter=True,
    ),
    send_timeout=timedelta(seconds=10),
)
relay = Relay(session_factory, my_provider, config)

await relay.run_forever()  # long-running process, until relay.stop()
# or: result = await relay.poll_once()  # one cycle, e.g. from a cron job
```

`run_forever()` sleeps for `poll_interval` between cycles, except after a
cycle that claimed a full batch, delivered a keyed message, or sent a message
whose lease had expired before. A single `poll_once()` call delivers at most one message per partition key.

## Sizing the retry policy

A message that runs out of attempts is dead-lettered and waits for a
[manual requeue](operations.md#recovering-dead-lettered-rows), so the policy
has to outlast the transport outages you expect. The time it covers is the sum
of the backoffs: the example above waits at most about 18 minutes in total.
With `jitter=True` each wait is a random fraction of its backoff, so expect
about half that on average; set `jitter=False` if you need the full window.
Retries also wait for the next poll, so backoffs shorter than `poll_interval`
make little difference.

The trade-off is that a longer policy also makes a message that can never be
delivered block its partition key for longer, and appear in `dead_letter`
later.

## Concurrency and lease sizing

By default the relay dispatches one claimed message at a time. If your
provider's `send()` is I/O-bound (a network round-trip per message), raise
`RelayConfig(dispatch_concurrency=N)` to overlap up to `N` sends within a
single poll cycle - no ordering is guaranteed either way across different or
absent partition keys, so this is safe for any such batch. Messages sharing a
partition key are never claimed concurrently regardless of `N` (see "Per-key
ordering" below), so raising `dispatch_concurrency` doesn't parallelize a
single key's throughput - its throughput is bounded by its own round-trip
latency instead (plus one poll cycle per message). Failed sends record their outcome on
their own connection, so size the pool to at least `N`. Successful ones are
recorded together, within about 100 ms or 50 messages. If a worker dies before
that, those messages are sent again.

**Size `lease_duration` against the whole batch, not one send.** The lease
clock starts at claim time for every row in the batch, and dispatch works
through the batch at `dispatch_concurrency`; budget roughly
`batch_size / dispatch_concurrency × p99 send latency`, with headroom. When
the lease runs out mid-batch, the relay stops sending, logs a `WARNING`, and
returns the remaining messages to `pending` without costing them an attempt. The
work isn't lost, but it is claimed again for nothing, so treat that warning as a
sizing problem. With the defaults (batch 100, sequential dispatch, 30s lease)
mean send latency must stay under about 270ms. Otherwise shrink `batch_size`,
raise `dispatch_concurrency`, or extend `lease_duration`.

Set `send_timeout` too. Without it, one hung send can use up the whole batch's
time.

## Per-key ordering

Messages sharing a non-null `partition_key` are never claimed concurrently: a
pending row is only claimable once every earlier row (lower `id`) sharing its
`partition_key` has resolved to a terminal status (`delivered` or
`dead_letter`) - while an earlier same-key row sits `pending` (not yet
attempted, or mid-retry-backoff) or `claimed` (in flight), later same-key
rows simply aren't eligible to be claimed by anyone. Rows are claimed
oldest-`id`-first among each key's *committed* pending rows, so for the
common case - one enqueuing transaction in flight per key at a time - this
delivers messages in the order you enqueued them.

That "by id" guarantee is about committed rows, not insertion order across
concurrent transactions: `id` is assigned when a row is
`INSERT`ed, not when its transaction commits, and the claim query can only
ever see rows that have already committed. If two same-key messages are
enqueued from overlapping transactions, whichever transaction commits first
becomes claimable first, even if it happens to hold the higher `id`. The two are
still never claimed at the same time. If your
consumers need a strict ordering guarantee under concurrent same-key
writers, make sure same-key enqueues don't overlap - e.g. serialize writes
for a given key so only one enqueuing transaction per key is ever in flight.

This holds across any number of concurrent `Relay` workers/processes without
any extra coordination on your part: the claim query reads ordinary row status,
and a unique index allows only one claimed row per key. No advisory locks or
external lock service are involved. Messages with a `null`
`partition_key` (the default) are unaffected (the check is a no-op for them)
and different keys never block each other.

This mirrors what native per-key ordering on other transports already does:
SQS FIFO message groups and Kafka partitions only preserve the order they
*receive* messages in, so producer-side ordering is a prerequisite either
way. It comes with the same trade-off those transports have:

- **A stuck or slow-retrying keyed message head-of-line-blocks every later
  message sharing its key**, for as long as its retry backoff runs, until it
  either delivers or exhausts `max_attempts` and dead-letters (which is
  terminal and unblocks the key). Today, one bad message only delays itself;
  under per-key ordering, one bad message delays its entire key's backlog.
  Alert on a growing per-key backlog the same way you'd alert on overall
  `dead_letter` count (see [Monitoring](operations.md#monitoring)).
- **A lease-expiry reclaim can delay unblocking longer than a normal retry
  would.** A worker dying mid-send while holding a keyed claim leaves that
  key blocked until `lease_expires_at` passes and the next
  `reclaim_expired_leases` pass notices - this can take longer than an
  ordinary failure's backoff. Don't make `lease_duration` longer than the
  batch needs for this reason, but don't undersize it either (next point).
- **Order can break when a send outlives its lease.** The relay cancels a send
  before its lease ends, but a cancelled request may still reach the transport,
  and a provider that ignores cancellation can keep sending. The key may have
  moved on by then. A row in `dead_letter` with `lease expired after N attempts`
  may have been delivered for the same reason.
- **A deep backlog on a blocked key can still slow claims when many keys are
  waiting.** Up to 1,000 waiting keys, a claim never looks at the rows behind a
  blocked message. Above that, it walks them in order. Monitor the
  [per-key backlog](operations.md#monitoring).
- **`dispatch_concurrency` stops bounding a key's parallelism.** Since only
  one same-key message can be `claimed` at a time, a batch full of one key's
  messages dispatches effectively serially no matter how high
  `dispatch_concurrency` is set; a key's throughput is bounded by its own
  round-trip latency, not concurrency.
- **A manual dead-letter requeue does not retroactively fix order.** If an
  older keyed message dead-letters while a newer same-key message is already
  claimed and delivers (the older message's terminal status stops blocking
  the newer one), and you later requeue the older message with the
  [requeue query](operations.md#recovering-dead-lettered-rows), it delivers *after* the newer one already went
  out. Nothing can retroactively repair this - it's a known limitation, not
  a bug to work around.

Ordering is scoped to the key alone, globally - not per-topic. Two messages
with the same `partition_key` block each other even if they're on different
topics; if you need per-topic scoping, encode the topic into the key itself
(e.g. `f"{topic}:{key}"`).

## Topic filtering

`RelayConfig(topics=[...])` scopes a relay to specific topics.

The filter also applies to expired leases: a relay only reclaims messages from
its own topics. **Relays that share a topic should use the same
`max_attempts`**, because whichever one notices an expired lease applies its own
limit. If a topic's only relay is down, its expired messages wait until one
serves that topic again.

If you shard relays by topic and a relay's topics are a small slice of the pending
backlog, add another partial index so its claim query doesn't rescan the
whole hot set every poll. It helps a relay limited to a single topic:

```sql
CREATE INDEX ix_outbox_pending_topic ON outbox_message (topic, available_at, id)
    WHERE status = 'pending';
```
