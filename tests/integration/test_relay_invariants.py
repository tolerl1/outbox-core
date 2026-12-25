"""Pins documented relay behavior that the other integration tests don't reach."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from outbox.config import RelayConfig
from outbox.providers.in_memory import InMemoryProvider
from outbox.relay.claim import claim_batch, reclaim_expired_leases
from outbox.relay.dispatcher import Relay
from outbox.relay.outcomes import mark_dead_letter, mark_delivered, schedule_retry
from outbox.retry import RetryPolicy
from outbox.schemas import outbox_message
from outbox.types import OutboundMessage, OutboxMessage
from outbox.writer import OutboxWriter

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("clean_outbox_table")]

Sessions = async_sessionmaker[AsyncSession]
_LEASE = timedelta(seconds=30)
_EXPIRED = {
    "status": "claimed",
    "worker_id": "dead-worker",
    "claimed_at": text("now() - interval '1 hour'"),
    "lease_expires_at": text("now() - interval '1 minute'"),
}


class FailingProvider:
    def __init__(self, message: str = "boom") -> None:
        self.message = message
        self.calls = 0

    async def send(self, message: OutboundMessage) -> None:
        self.calls += 1
        raise RuntimeError(self.message)


class HangingProvider:
    def __init__(self) -> None:
        self.started = asyncio.Event()

    async def send(self, message: OutboundMessage) -> None:
        self.started.set()
        await asyncio.Event().wait()


def _config(**overrides: Any) -> RelayConfig:
    settings: dict[str, Any] = {
        "retry_policy": RetryPolicy(
            max_attempts=3,
            base_backoff=timedelta(milliseconds=10),
            max_backoff=timedelta(milliseconds=10),
        ),
        # Longer than any test waits, so a test only passes if the sleep is skipped.
        "poll_interval": timedelta(seconds=20),
        **overrides,
    }
    return RelayConfig(**settings)


async def _insert(engine: AsyncEngine, **values: Any) -> int:
    async with engine.begin() as conn:
        result = await conn.execute(
            insert(outbox_message)
            .values(**{"topic": "t", "payload": b"{}", **values})
            .returning(outbox_message.c.id)
        )
        return result.scalar_one()


async def _claim(engine: AsyncEngine) -> list[int]:
    async with engine.begin() as conn:
        claimed = await claim_batch(conn, batch_size=10, lease_duration=_LEASE, worker_id="w1")
    return [message.id for message in claimed]


async def _row(engine: AsyncEngine) -> Any:
    async with engine.connect() as conn:
        return (await conn.execute(select(outbox_message))).one()


async def _run_until(relay: Relay, done: Callable[[], bool], seconds: float) -> None:
    """Run the relay until done() is true or the time is up, then stop it."""
    task = asyncio.create_task(relay.run_forever())
    try:
        for _ in range(int(seconds / 0.01)):
            if done():
                break
            await asyncio.sleep(0.01)
    finally:
        task.cancel()
        # Bounded, so a relay that swallows cancellation fails the test instead of hanging it.
        await asyncio.wait({task}, timeout=1)
    assert task.cancelled()


async def test_the_provider_receives_exactly_what_was_enqueued(session_factory: Sessions) -> None:
    """Verify payload, headers, content type, and partition key all reach send()."""
    writer = OutboxWriter()
    async with session_factory() as session, session.begin():
        raw_id = await writer.enqueue(
            session,
            OutboxMessage(
                topic="raw",
                payload=b"\xff\x00raw",
                headers={"trace": "abc"},
                partition_key="k1",
                content_type="application/x-custom",
            ),
        )
        dict_id = await writer.enqueue(session, OutboxMessage(topic="dict", payload={"id": 7}))
    provider = InMemoryProvider()

    await Relay(session_factory, provider, _config()).poll_once()

    sent = {message.id: message for message in provider.sent}
    assert sent[raw_id] == OutboundMessage(
        id=raw_id,
        topic="raw",
        payload=b"\xff\x00raw",
        content_type="application/x-custom",
        headers={"trace": "abc"},
        partition_key="k1",
    )
    assert json.loads(sent[dict_id].payload) == {"id": 7}
    assert sent[dict_id].headers == {}
    assert sent[dict_id].partition_key is None


async def test_a_keyed_backlog_drains_without_waiting_for_the_poll_interval(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify each keyed delivery is followed at once by the key's next message."""
    ids = [await _insert(engine, partition_key="k") for _ in range(5)]
    provider = InMemoryProvider()

    await _run_until(
        Relay(session_factory, provider, _config()), lambda: len(provider.sent) == 5, seconds=5
    )

    assert [message.id for message in provider.sent] == ids


async def test_a_failing_keyed_message_does_not_skip_the_sleep(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a stuck key can't turn run_forever into a busy loop."""
    await _insert(engine, partition_key="k")
    provider = FailingProvider()

    await _run_until(Relay(session_factory, provider, _config()), lambda: False, seconds=0.3)

    assert provider.calls == 1


@pytest.mark.parametrize(
    ("attempts", "status", "level"),
    [(1, "pending", logging.WARNING), (3, "dead_letter", logging.ERROR)],
)
async def test_the_relay_logs_every_reclaimed_lease(
    engine: AsyncEngine,
    session_factory: Sessions,
    caplog: pytest.LogCaptureFixture,
    attempts: int,
    status: str,
    level: int,
) -> None:
    """Verify reclaimed rows are logged, and exhausted ones at ERROR like any dead-letter."""
    message_id = await _insert(
        engine,
        **_EXPIRED,
        attempts=attempts,
        last_error="earlier failure",
        available_at=text("now() + interval '1 hour'"),
    )

    with caplog.at_level(logging.WARNING, logger="outbox.relay.dispatcher"):
        await Relay(session_factory, InMemoryProvider(), _config()).poll_once()

    row = await _row(engine)
    assert row.status == status
    assert (row.last_error == "earlier failure") is (status == "pending")
    assert [record.levelno for record in caplog.records] == [level]
    assert f"id={message_id} topic=t" in caplog.records[0].getMessage()
    assert "lease expired" in caplog.records[0].getMessage()


async def test_a_locked_row_blocks_neither_claiming_nor_reclaiming_the_others(
    engine: AsyncEngine,
) -> None:
    """Verify claim and reclaim both skip rows another transaction holds."""
    locked = [await _insert(engine), await _insert(engine, **_EXPIRED)]
    free_pending = await _insert(engine)
    free_expired = await _insert(engine, **_EXPIRED)

    async with engine.connect() as holder:
        await holder.execute(
            select(outbox_message.c.id).where(outbox_message.c.id.in_(locked)).with_for_update()
        )
        async with asyncio.timeout(5):
            assert await _claim(engine) == [free_pending]
            async with engine.begin() as conn:
                reclaimed = await reclaim_expired_leases(conn, max_attempts=3)

    assert [message.id for message in reclaimed] == [free_expired]


Transition = Callable[[AsyncSession, int], Awaitable[object]]


async def _deliver(session: AsyncSession, message_id: int) -> bool:
    return await mark_delivered(session, message_id, worker_id="w1")


async def _retry(session: AsyncSession, message_id: int) -> bool:
    return await schedule_retry(
        session, message_id, backoff=timedelta(seconds=9), error=RuntimeError("x"), worker_id="w1"
    )


async def _dead_letter(session: AsyncSession, message_id: int) -> bool:
    return await mark_dead_letter(session, message_id, error=RuntimeError("x"), worker_id="w1")


async def _reclaim(session: AsyncSession, message_id: int) -> object:
    return await reclaim_expired_leases(session, max_attempts=3)


async def _claim_in_session(session: AsyncSession, message_id: int) -> object:
    return await claim_batch(session, batch_size=1, lease_duration=_LEASE, worker_id="w1")


_CLAIMED = {"status": "claimed", "worker_id": "w1"}


@pytest.mark.parametrize(
    ("before", "transition", "after"),
    [
        ({}, _claim_in_session, "claimed"),
        (_CLAIMED, _deliver, "delivered"),
        (_CLAIMED, _retry, "pending"),
        (_CLAIMED, _dead_letter, "dead_letter"),
        ({**_EXPIRED, "attempts": 1}, _reclaim, "pending"),
        ({**_EXPIRED, "attempts": 3}, _reclaim, "dead_letter"),
    ],
)
async def test_every_transition_sets_updated_at(
    engine: AsyncEngine,
    session_factory: Sessions,
    before: dict[str, Any],
    transition: Transition,
    after: str,
) -> None:
    """Verify updated_at moves on every transition, since purge queries depend on it."""
    message_id = await _insert(engine, **before, updated_at=text("now() - interval '1 day'"))

    async with session_factory() as session, session.begin():
        await transition(session, message_id)

    async with engine.connect() as conn:
        age = await conn.scalar(select(func.now() - outbox_message.c.updated_at))
    assert (await _row(engine)).status == after
    assert age is not None and age < timedelta(hours=1)


async def test_schedule_retry_clears_the_claim(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a retried row carries no trace of the claim it came from."""
    message_id = await _insert(engine)
    await _claim(engine)

    async with session_factory() as session, session.begin():
        await _retry(session, message_id)

    row = await _row(engine)
    assert (row.worker_id, row.claimed_at, row.lease_expires_at) == (None, None, None)


@pytest.mark.parametrize("transition", [_deliver, _retry, _dead_letter])
async def test_an_outcome_is_fenced_out_once_the_row_is_no_longer_claimed(
    engine: AsyncEngine, session_factory: Sessions, transition: Transition
) -> None:
    """Verify a matching worker_id isn't enough: a dead-letter row keeps its own."""
    message_id = await _insert(engine, status="dead_letter", worker_id="w1", last_error="original")

    async with session_factory() as session, session.begin():
        applied = await transition(session, message_id)

    row = await _row(engine)
    assert applied is False
    assert (row.status, row.last_error) == ("dead_letter", "original")


async def test_an_outcome_that_lost_its_claim_is_logged(
    engine: AsyncEngine, session_factory: Sessions, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a late send whose row was reclaimed leaves a warning behind."""
    await _insert(engine)

    class ReclaimedMidSend:
        async def send(self, message: OutboundMessage) -> None:
            async with engine.begin() as conn:
                await conn.execute(update(outbox_message).values(status="pending", worker_id=None))

    with caplog.at_level(logging.WARNING, logger="outbox.relay.dispatcher"):
        await Relay(session_factory, ReclaimedMidSend(), _config()).poll_once()

    assert ["fenced out" in record.getMessage() for record in caplog.records] == [True]


async def test_backoff_grows_with_the_attempt_number(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify the relay passes the real attempt number to the retry policy."""
    await _insert(engine, attempts=2)
    policy = RetryPolicy(
        max_attempts=9, base_backoff=timedelta(minutes=1), max_backoff=timedelta(hours=1)
    )

    await Relay(session_factory, FailingProvider(), _config(retry_policy=policy)).poll_once()

    row = await _row(engine)
    # Third attempt: 1 min x 2 x 2. Both timestamps come from the same transaction.
    assert row.available_at - row.updated_at == timedelta(minutes=4)


async def test_last_error_is_truncated(engine: AsyncEngine, session_factory: Sessions) -> None:
    """Verify a huge provider error can't bloat the row."""
    await _insert(engine)

    await Relay(session_factory, FailingProvider("x" * 5000), _config()).poll_once()

    assert len((await _row(engine)).last_error) == 2000


async def test_message_contents_are_never_logged(
    engine: AsyncEngine, session_factory: Sessions, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify no log record, extras included, holds a payload, header, or partition key."""
    contents: dict[str, Any] = {
        "payload": b"SECRET",
        "headers": {"SECRET": "SECRET"},
        "partition_key": "SECRET",
    }
    provider = FailingProvider()

    with caplog.at_level(logging.DEBUG, logger="outbox"):
        await _insert(engine, **contents)
        await Relay(session_factory, InMemoryProvider(), _config()).poll_once()
        await _insert(engine, **contents, attempts=1)
        relay = Relay(session_factory, provider, _config())
        await relay.poll_once()
        await asyncio.sleep(0.05)
        await relay.poll_once()
        await _insert(engine, **contents, **_EXPIRED, attempts=3)
        await relay.poll_once()

    assert provider.calls == 2
    assert {record.levelno for record in caplog.records} == {
        logging.DEBUG,
        logging.WARNING,
        logging.ERROR,
    }
    assert not [r for r in caplog.records if "SECRET" in r.getMessage() + repr(vars(r))]


async def test_a_dead_letter_log_record_carries_the_exception(
    engine: AsyncEngine, session_factory: Sessions, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify handlers get the triggering exception, not just its text."""
    await _insert(engine, attempts=2)

    with caplog.at_level(logging.ERROR, logger="outbox.relay.dispatcher"):
        await Relay(session_factory, FailingProvider(), _config()).poll_once()

    (record,) = caplog.records
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], RuntimeError)


async def test_cancelling_run_forever_during_a_send_stops_it(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify cancellation isn't swallowed by the loop's error handling."""
    await _insert(engine)
    provider = HangingProvider()
    task = asyncio.create_task(Relay(session_factory, provider, _config()).run_forever())
    await asyncio.wait_for(provider.started.wait(), timeout=5)

    task.cancel()
    await asyncio.wait({task}, timeout=1)

    assert task.cancelled()
    assert (await _row(engine)).status == "claimed"


async def test_relays_get_distinct_worker_ids_by_default(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify two default relays can't pass each other's fence."""
    for _ in range(2):
        await _insert(engine, attempts=2)
        await Relay(session_factory, FailingProvider(), _config()).poll_once()

    async with engine.connect() as conn:
        workers = (await conn.scalars(select(outbox_message.c.worker_id))).all()
    assert len(set(workers)) == 2
