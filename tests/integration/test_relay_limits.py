"""Relay behavior from specs 0002, 0004, 0005, 0006, 0007, and 0009."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import event, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

import outbox.relay.dispatcher as dispatcher_module
from outbox import (
    OutboundMessage,
    OutboxError,
    PayloadTooLargeError,
    PermanentDeliveryError,
    Relay,
    RelayConfig,
    RetryPolicy,
)
from outbox.schemas import outbox_message

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("clean_outbox_table")]

Sessions = async_sessionmaker[AsyncSession]


class ScriptedProvider:
    """Runs a given function for each send, and records which ids were tried."""

    def __init__(self, behavior: Callable[[int], Awaitable[None]] | None = None) -> None:
        self.tried: list[int] = []
        self.finished: list[int] = []
        self._behavior = behavior

    async def send(self, message: OutboundMessage) -> None:
        self.tried.append(message.id)
        if self._behavior is not None:
            await self._behavior(message.id)
        self.finished.append(message.id)


def _config(**overrides: Any) -> RelayConfig:
    settings: dict[str, Any] = {
        "retry_policy": RetryPolicy(
            max_attempts=3, base_backoff=timedelta(hours=1), max_backoff=timedelta(hours=1)
        ),
        "poll_interval": timedelta(seconds=20),
        **overrides,
    }
    return RelayConfig(**settings)


def _short_lease(seconds: float, **overrides: Any) -> RelayConfig:
    return _config(
        lease_duration=timedelta(seconds=seconds),
        poll_interval=timedelta(milliseconds=50),
        **overrides,
    )


async def _insert(engine: AsyncEngine, count: int = 1, **values: Any) -> list[int]:
    async with engine.begin() as conn:
        return [
            (
                await conn.execute(
                    insert(outbox_message)
                    .values(**{"topic": "t", "payload": b"{}", **values})
                    .returning(outbox_message.c.id)
                )
            ).scalar_one()
            for _ in range(count)
        ]


async def _rows(engine: AsyncEngine) -> dict[int, Any]:
    async with engine.connect() as conn:
        return {row.id: row for row in await conn.execute(select(outbox_message))}


async def _statuses(engine: AsyncEngine) -> list[str]:
    return [row.status for _, row in sorted((await _rows(engine)).items())]


async def _wait_until(done: Callable[[], Awaitable[bool]]) -> None:
    for _ in range(250):
        if await done():
            return
        await asyncio.sleep(0.02)
    pytest.fail("the relay didn't get there within 5 seconds")


async def _sleep_forever(_: int) -> None:
    await asyncio.Event().wait()


# Spec 0004: send timeout and lease check


async def test_a_hanging_send_times_out_and_is_retried(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify one hung send can't stall the relay."""
    await _insert(engine)
    config = _config(send_timeout=timedelta(milliseconds=100))

    async with asyncio.timeout(5):
        result = await Relay(session_factory, ScriptedProvider(_sleep_forever), config).poll_once()

    (row,) = (await _rows(engine)).values()
    assert result.failed == 1
    assert (row.status, row.attempts) == ("pending", 1)
    assert row.last_error == "TimeoutError: send() did not finish within 0.1s"


async def test_a_hanging_send_ends_before_its_lease_without_a_send_timeout(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify the outcome is recorded while the relay still holds the claim."""
    await _insert(engine, attempts=2)
    provider = ScriptedProvider(_sleep_forever)

    async with asyncio.timeout(5):
        result = await Relay(session_factory, provider, _short_lease(1)).poll_once()

    assert result.dead_lettered == 1
    assert await _statuses(engine) == ["dead_letter"]


async def test_a_timeout_raised_by_the_provider_keeps_its_own_message(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a client's timeout error isn't mistaken for the relay's."""
    await _insert(engine)

    async def client_timeout(_: int) -> None:
        raise TimeoutError("client gave up")

    await Relay(session_factory, ScriptedProvider(client_timeout), _config()).poll_once()

    (row,) = (await _rows(engine)).values()
    assert row.last_error == "TimeoutError: client gave up"


async def test_messages_left_when_the_lease_runs_out_are_released_unsent(
    engine: AsyncEngine, session_factory: Sessions, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify an overrunning batch stops sending and costs the rest no attempt."""
    ids = await _insert(engine, 5, attempts=2)

    async def slow(_: int) -> None:
        await asyncio.sleep(0.3)

    provider = ScriptedProvider(slow)
    with caplog.at_level(logging.WARNING, logger="outbox.relay.dispatcher"):
        result = await Relay(session_factory, provider, _short_lease(0.6)).poll_once()

    unsent = set(ids) - set(provider.tried)
    rows = await _rows(engine)
    assert len(unsent) >= 3
    assert result.released == len(unsent)
    assert {(rows[i].status, rows[i].attempts, rows[i].worker_id) for i in unsent} == {
        ("pending", 2, None)
    }
    assert any("lease ran out" in record.getMessage() for record in caplog.records)


async def test_a_lease_too_short_to_send_anything_is_not_a_busy_loop(
    engine: AsyncEngine, session_factory: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a full batch that was released entirely doesn't skip the sleep."""
    monkeypatch.setattr(dispatcher_module, "_USABLE_LEASE", 0)
    await _insert(engine, 3)
    provider = ScriptedProvider()
    relay = Relay(session_factory, provider, _config(batch_size=3))
    polls = 0
    real_poll_once = relay.poll_once

    async def counting_poll_once() -> Any:
        nonlocal polls
        polls += 1
        return await real_poll_once()

    monkeypatch.setattr(relay, "poll_once", counting_poll_once)
    task = asyncio.create_task(relay.run_forever())
    await asyncio.sleep(0.3)
    relay.stop()
    await asyncio.wait_for(task, timeout=2)

    assert (polls, provider.tried) == (1, [])


# Spec 0005: graceful stop


async def test_stop_finishes_the_current_send_and_releases_the_rest(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a planned stop costs unsent messages nothing, even on their last attempt."""
    ids = await _insert(engine, 5, attempts=2)

    async def stop_during_first(_: int) -> None:
        relay.stop()
        relay.stop()
        await asyncio.sleep(0.05)

    provider = ScriptedProvider(stop_during_first)
    relay = Relay(session_factory, provider, _config())

    await asyncio.wait_for(relay.run_forever(), timeout=5)

    (sent,) = provider.finished
    rows = await _rows(engine)
    assert rows[sent].status == "delivered"
    for message_id in set(ids) - {sent}:
        row = rows[message_id]
        assert (row.status, row.attempts, row.lease_expiries) == ("pending", 2, 0)
        assert (row.worker_id, row.claimed_at, row.lease_expires_at) == (None, None, None)


async def test_stop_interrupts_the_idle_sleep(session_factory: Sessions) -> None:
    """Verify an idle relay doesn't wait out its poll interval."""
    relay = Relay(session_factory, ScriptedProvider(), _config())
    task = asyncio.create_task(relay.run_forever())
    await asyncio.sleep(0.2)

    relay.stop()

    await asyncio.wait_for(task, timeout=2)


async def test_a_stopped_relay_claims_nothing(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify stop() is final, whichever way the relay is driven."""
    await _insert(engine)
    provider = ScriptedProvider()
    relay = Relay(session_factory, provider, _config())
    relay.stop()

    await asyncio.wait_for(relay.run_forever(), timeout=2)
    result = await relay.poll_once()

    assert (result.claimed, provider.tried) == (0, [])
    assert await _statuses(engine) == ["pending"]


async def test_release_skips_a_row_another_relay_took_over(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify releasing is fenced like every other write."""
    await _insert(engine, 2)

    async def lose_the_other_claim(_: int) -> None:
        relay.stop()
        async with engine.begin() as conn:
            await conn.execute(update(outbox_message).values(worker_id="other"))

    provider = ScriptedProvider(lose_the_other_claim)
    relay = Relay(session_factory, provider, _config())

    await relay.poll_once()

    rows = (await _rows(engine)).values()
    assert [(row.status, row.attempts, row.worker_id) for row in rows] == [
        ("claimed", 1, "other")
    ] * 2


async def test_a_failed_release_leaves_the_rows_claimed(
    engine: AsyncEngine, session_factory: Sessions, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a database blip while stopping falls back to lease expiry."""
    await _insert(engine, 3)

    async def blip(
        session: AsyncSession, message_ids: Sequence[int], *, worker_id: str
    ) -> set[int]:
        raise RuntimeError("simulated DB blip")

    async def stop(_: int) -> None:
        relay.stop()

    monkeypatch.setattr(dispatcher_module, "release_unsent", blip)
    relay = Relay(session_factory, ScriptedProvider(stop), _config())

    result = await relay.poll_once()

    assert (result.delivered, result.failed, result.released) == (1, 2, 0)
    assert sorted(await _statuses(engine)) == ["claimed", "claimed", "delivered"]


# Spec 0006: crash isolation


async def test_a_message_that_kills_its_worker_is_dead_lettered_alone(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a crash loop costs the other messages in the batch one attempt."""
    ids = await _insert(engine, 10)
    poison = ids[4]
    config = _config(poll_interval=timedelta(milliseconds=10))

    for _ in range(20):
        crashed = asyncio.Event()

        async def crash_on_poison(message_id: int, crashed: asyncio.Event = crashed) -> None:
            if message_id == poison:
                crashed.set()
                await asyncio.Event().wait()

        relay = Relay(session_factory, ScriptedProvider(crash_on_poison), config)
        worker = asyncio.create_task(relay.run_forever())
        await asyncio.wait({asyncio.create_task(crashed.wait())}, timeout=0.5)
        # Cancelling mid-send leaves the database exactly as a killed process would.
        worker.cancel()
        await asyncio.wait({worker})
        async with engine.begin() as conn:
            await conn.execute(
                update(outbox_message)
                .where(outbox_message.c.status == "claimed")
                .values(lease_expires_at=text("now() - interval '1 second'"))
            )
        if set(await _statuses(engine)) == {"delivered", "dead_letter"}:
            break

    rows = await _rows(engine)
    assert {i for i, row in rows.items() if row.status == "dead_letter"} == {poison}
    assert all(row.attempts <= 2 for i, row in rows.items() if i != poison)


async def test_suspects_and_normal_messages_take_turns_without_sleeping(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify neither kind waits for the other to drain, or for the poll interval."""
    suspects = await _insert(engine, 3, lease_expiries=1, attempts=1)
    normal = await _insert(engine, 3)
    provider = ScriptedProvider()
    relay = Relay(session_factory, provider, _config(batch_size=1))
    task = asyncio.create_task(relay.run_forever())

    async def all_sent() -> bool:
        return len(provider.finished) == 6

    await _wait_until(all_sent)
    relay.stop()
    await asyncio.wait_for(task, timeout=2)

    assert [message_id in suspects for message_id in provider.finished] == [True, False] * 3
    assert set(provider.finished) == {*suspects, *normal}


async def test_a_recorded_failure_clears_the_suspicion(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a message that only fails goes back to normal batches."""
    await _insert(engine, lease_expiries=2, attempts=1)

    async def fail(_: int) -> None:
        raise RuntimeError("boom")

    await Relay(session_factory, ScriptedProvider(fail), _config()).poll_once()

    (row,) = (await _rows(engine)).values()
    assert (row.status, row.lease_expiries) == ("pending", 0)


# Spec 0007: permanent errors


@pytest.mark.parametrize("error", [PermanentDeliveryError("no"), PayloadTooLargeError("no")])
async def test_a_permanent_error_is_dead_lettered_on_the_first_attempt(
    engine: AsyncEngine,
    session_factory: Sessions,
    caplog: pytest.LogCaptureFixture,
    error: OutboxError,
) -> None:
    """Verify it isn't retried, and frees its partition key at once."""
    first, second = await _insert(engine, 2, partition_key="k")

    async def reject_first(message_id: int) -> None:
        if message_id == first:
            raise error

    provider = ScriptedProvider(reject_first)
    relay = Relay(session_factory, provider, _config())
    with caplog.at_level(logging.ERROR, logger="outbox.relay.dispatcher"):
        result = await relay.poll_once()
        await relay.poll_once()

    rows = await _rows(engine)
    assert result.dead_lettered == 1
    assert provider.tried == [first, second]
    assert (rows[first].status, rows[first].attempts) == ("dead_letter", 1)
    assert rows[first].last_error == f"{type(error).__name__}: no"
    assert rows[second].status == "delivered"
    assert len(caplog.records) == 1


async def test_any_other_outbox_error_is_still_retried(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify only the permanent subclass changes anything."""
    await _insert(engine)

    async def fail(_: int) -> None:
        raise OutboxError("temporary")

    await Relay(session_factory, ScriptedProvider(fail), _config()).poll_once()

    assert await _statuses(engine) == ["pending"]


# Spec 0009: batched outcomes


async def test_fast_deliveries_share_outcome_writes(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify recording 100 fast sends takes a handful of statements."""
    await _insert(engine, 100)
    writes: list[str] = []

    def record(_c: Any, _cur: Any, statement: str, *_: Any) -> None:
        if "delivered_at=now()" in statement:
            writes.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", record)
    try:
        result = await Relay(session_factory, ScriptedProvider(), _config()).poll_once()
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", record)

    assert result.delivered == 100
    assert set(await _statuses(engine)) == {"delivered"}
    assert 1 <= len(writes) <= 5


async def test_a_delivery_is_recorded_while_slower_sends_continue(
    engine: AsyncEngine, session_factory: Sessions
) -> None:
    """Verify a finished message doesn't wait for the whole batch."""
    fast, slow = await _insert(engine, 2)
    release = asyncio.Event()

    async def hold_slow(message_id: int) -> None:
        if message_id == slow:
            await release.wait()

    relay = Relay(session_factory, ScriptedProvider(hold_slow), _config(dispatch_concurrency=2))
    task = asyncio.create_task(relay.poll_once())
    started = time.monotonic()

    async def fast_is_recorded() -> bool:
        return (await _rows(engine))[fast].status == "delivered"

    await _wait_until(fast_is_recorded)
    waited = time.monotonic() - started
    assert (await _rows(engine))[slow].status == "claimed"
    release.set()
    await task

    assert waited < 1
    assert await _statuses(engine) == ["delivered", "delivered"]


async def test_a_reclaimed_message_is_skipped_by_the_batched_write(
    engine: AsyncEngine, session_factory: Sessions, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify one lost claim is logged and doesn't affect the others."""
    ids = await _insert(engine, 3)

    async def lose_first(message_id: int) -> None:
        async with engine.begin() as conn:
            await conn.execute(
                update(outbox_message)
                .where(outbox_message.c.id == ids[0])
                .values(worker_id="other")
            )

    with caplog.at_level(logging.WARNING, logger="outbox.relay.dispatcher"):
        await Relay(session_factory, ScriptedProvider(lose_first), _config()).poll_once()

    assert await _statuses(engine) == ["claimed", "delivered", "delivered"]
    (record,) = caplog.records
    assert f"id={ids[0]} outcome=delivered was fenced out" in record.getMessage()


# Spec 0002: claims that race


async def test_a_claim_that_loses_a_race_is_retried(
    engine: AsyncEngine, session_factory: Sessions, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify the relay still delivers unrelated messages after a key conflict."""
    async with engine.connect() as slow_writer, engine.connect() as rival:
        row = {"topic": "t", "payload": b"{}", "partition_key": "k"}
        await slow_writer.execute(insert(outbox_message).values(**row))
        await _insert(engine, partition_key="k")
        await rival.execute(update(outbox_message).values(status="claimed", worker_id="rival"))
        await slow_writer.commit()
        (unkeyed,) = await _insert(engine)

        provider = ScriptedProvider()
        with caplog.at_level(logging.DEBUG, logger="outbox.relay.dispatcher"):
            task = asyncio.create_task(Relay(session_factory, provider, _config()).poll_once())
            await asyncio.sleep(0.2)
            await rival.commit()
            await asyncio.wait_for(task, timeout=5)

    assert provider.finished == [unkeyed]
    assert any("lost a race" in record.getMessage() for record in caplog.records)
