"""Claim and reclaim rules from specs 0002, 0003, 0006, and 0008."""

from __future__ import annotations

import asyncio
import json
import random
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

import outbox.relay.claim as claim_module
from outbox.relay.claim import claim_batch, reclaim_expired_leases
from outbox.schemas import outbox_message

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("clean_outbox_table")]

_EXPIRED = {"status": "claimed", "lease_expires_at": text("now() - interval '1 minute'")}


async def _insert(conn: AsyncConnection, **values: Any) -> int:
    result = await conn.execute(
        insert(outbox_message)
        .values(**{"topic": "t", "payload": b"{}", **values})
        .returning(outbox_message.c.id)
    )
    return result.scalar_one()


async def _claim(conn: AsyncConnection, worker_id: str = "w1", **options: Any) -> list[int]:
    settings: dict[str, Any] = {
        "batch_size": 10,
        "lease_duration": timedelta(seconds=30),
        "worker_id": worker_id,
        **options,
    }
    return sorted(message.id for message in await claim_batch(conn, **settings))


async def _set_status(engine: AsyncEngine, message_id: int, status: str) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            update(outbox_message).where(outbox_message.c.id == message_id).values(status=status)
        )


@pytest.fixture(params=["by key", "in order"])
def claim_path(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run a test against both claim queries; no key fits under a limit of -1."""
    if request.param == "in order":
        monkeypatch.setattr(claim_module, "_MAX_SCANNED_KEYS", -1)


@pytest.mark.usefixtures("claim_path")
async def test_overlapping_same_key_writers_never_get_two_claims_at_once(
    engine: AsyncEngine,
) -> None:
    """Verify a lower id that commits late waits for the higher one in flight."""
    async with engine.connect() as slow_writer:
        first = await _insert(slow_writer, partition_key="k")
        async with engine.begin() as conn:
            second = await _insert(conn, partition_key="k")
        async with engine.begin() as conn:
            assert await _claim(conn) == [second]
        await slow_writer.commit()

    async with engine.begin() as conn:
        assert await _claim(conn, "w2") == []
    await _set_status(engine, second, "delivered")
    async with engine.begin() as conn:
        assert await _claim(conn, "w2") == [first]


@pytest.mark.usefixtures("claim_path")
async def test_a_requeued_message_waits_for_its_key_to_be_free(engine: AsyncEngine) -> None:
    """Verify requeuing a dead letter can't overlap a later same-key send."""
    async with engine.begin() as conn:
        first = await _insert(conn, partition_key="k", status="dead_letter")
        second = await _insert(conn, partition_key="k")
    async with engine.begin() as conn:
        assert await _claim(conn) == [second]
    await _set_status(engine, first, "pending")

    async with engine.begin() as conn:
        assert await _claim(conn, "w2") == []


async def test_the_database_rejects_a_second_claim_that_raced_the_first(
    engine: AsyncEngine,
) -> None:
    """Verify the unique index closes the window the claim query can't see."""
    async with engine.connect() as slow_writer, engine.connect() as first_claim:
        await _insert(slow_writer, partition_key="k")
        async with engine.begin() as conn:
            second = await _insert(conn, partition_key="k")
        assert await _claim(first_claim) == [second]
        await slow_writer.commit()

        async with engine.connect() as racing_claim:
            racing = asyncio.create_task(_claim(racing_claim, "w2"))
            await asyncio.sleep(0.1)
            assert not racing.done(), "the second claim should wait for the first to commit"
            await first_claim.commit()
            with pytest.raises(IntegrityError, match="ix_outbox_claimed_key"):
                await racing


async def test_reclaim_leaves_other_topics_alone(engine: AsyncEngine) -> None:
    """Verify a relay can't apply its max_attempts to a topic it doesn't serve."""
    async with engine.begin() as conn:
        fresh = await _insert(conn, **_EXPIRED, topic="theirs", attempts=1)
        spent = await _insert(conn, **_EXPIRED, topic="theirs", attempts=9)
        mine = await _insert(conn, **_EXPIRED, topic="mine", attempts=1)

        first = await reclaim_expired_leases(conn, max_attempts=1, topics=["mine"])
        second = await reclaim_expired_leases(conn, max_attempts=5, topics=["theirs"])

    assert [(row.id, row.dead_lettered) for row in first] == [(mine, True)]
    assert {row.id: row.dead_lettered for row in second} == {fresh: False, spent: True}


async def test_reclaim_rejects_an_empty_topics_list(engine: AsyncEngine) -> None:
    """Verify an empty list is an error, never "all topics"."""
    async with engine.connect() as conn:
        with pytest.raises(ValueError, match="topics"):
            await reclaim_expired_leases(conn, max_attempts=1, topics=[])


@pytest.mark.usefixtures("claim_path")
async def test_suspects_are_claimed_only_on_request(engine: AsyncEngine) -> None:
    """Verify a row whose lease expired is never claimed together with others."""
    async with engine.begin() as conn:
        suspect = await _insert(conn, **_EXPIRED, attempts=1)
        normal = await _insert(conn)
        await reclaim_expired_leases(conn, max_attempts=5)

    async with engine.begin() as conn:
        assert await _claim(conn) == [normal]
        assert await _claim(conn, suspects=True) == [suspect]


@pytest.mark.usefixtures("claim_path")
async def test_a_keyed_suspect_still_blocks_its_key(engine: AsyncEngine) -> None:
    """Verify setting a suspect aside doesn't let later same-key messages pass it."""
    async with engine.begin() as conn:
        suspect = await _insert(conn, partition_key="k", lease_expiries=1)
        await _insert(conn, partition_key="k")

    async with engine.begin() as conn:
        assert await _claim(conn) == []
        assert await _claim(conn, suspects=True) == [suspect]


@pytest.mark.parametrize("seed", range(8))
@pytest.mark.parametrize("topics", [None, ["a"], ["a", "b"]])
async def test_both_claim_queries_select_the_same_rows(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, seed: int, topics: list[str] | None
) -> None:
    """Verify the two paths agree on random backlogs, including which rows come first."""
    rng = random.Random(seed)
    rows: list[dict[str, Any]] = []
    claimed_keys: set[str] = set()
    for _ in range(120):
        key = rng.choice([None, *(f"k{n}" for n in range(12))])
        status = rng.choice(["pending"] * 6 + ["claimed", "delivered", "dead_letter"])
        if status == "claimed" and key is not None:
            if key in claimed_keys:
                status = "delivered"
            claimed_keys.add(key)
        rows.append(
            {
                "topic": rng.choice("abc"),
                "payload": b"{}",
                "partition_key": key,
                "status": status,
                "lease_expiries": rng.choice([0, 0, 0, 1]),
                "age": rng.randint(-20, 60),
            }
        )
    async with engine.begin() as conn:
        for row in rows:
            age = row.pop("age")
            await _insert(conn, **row, available_at=text(f"now() - interval '{age} minutes'"))

    selected: list[list[int]] = []
    for limit in (1000, -1):
        monkeypatch.setattr(claim_module, "_MAX_SCANNED_KEYS", limit)
        async with engine.connect() as conn:
            selected.append(await _claim(conn, topics=topics, batch_size=15))
            await conn.rollback()

    assert selected[0]
    assert selected[0] == selected[1]


async def test_too_many_keys_fall_back_to_the_other_query(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify nothing is skipped on either side of the key limit."""
    monkeypatch.setattr(claim_module, "_MAX_SCANNED_KEYS", 3)
    async with engine.begin() as conn:
        ids = [await _insert(conn, partition_key=f"k{n}") for n in range(3)]
    async with engine.connect() as conn:
        assert await _claim(conn) == ids
        await conn.rollback()

    async with engine.begin() as conn:
        ids.append(await _insert(conn, partition_key="k3"))
        ids.append(await _insert(conn))
    async with engine.begin() as conn:
        assert await _claim(conn) == ids


async def test_concurrent_claimers_get_full_batches(engine: AsyncEngine) -> None:
    """Verify a claimer moves past rows another one holds instead of coming up short."""
    async with engine.begin() as conn:
        await conn.execute(
            insert(outbox_message),
            [{"topic": "t", "payload": b"{}", "partition_key": None} for _ in range(100)],
        )

    async with engine.connect() as first, engine.connect() as second:
        a = await _claim(first, "w1")
        b = await _claim(second, "w2")
        await first.rollback()
        await second.rollback()

    assert len(a) == len(b) == 10
    assert not set(a) & set(b)


async def test_a_deep_blocked_key_is_not_walked_by_the_claim(engine: AsyncEngine) -> None:
    """Verify the plan reads a bounded number of rows behind a blocked key."""
    async with engine.connect() as conn:
        await conn.execute(
            text(
                "INSERT INTO outbox_message (topic, payload, partition_key, available_at) "
                "SELECT 't', '{}', 'k', now() + CASE g WHEN 1 THEN interval '1 hour' "
                "ELSE interval '-1 hour' END FROM generate_series(1, 20000) g"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO outbox_message (topic, payload) "
                "SELECT 't', '{}' FROM generate_series(1, 200)"
            )
        )
        await conn.execute(text("ANALYZE outbox_message"))
        sql = claim_module._CLAIM_BY_KEY.format(topic_clause="")  # pyright: ignore[reportPrivateUsage]
        plan = await conn.scalar(
            text("EXPLAIN (ANALYZE, FORMAT JSON) " + sql),
            {"max_keys": 1000, "batch_size": 100, "lease_seconds": 30, "worker_id": "w1"},
        )
        await conn.rollback()

    def rows_read(node: dict[str, Any]) -> float:
        own = (node["Actual Rows"] + node.get("Rows Removed by Filter", 0)) * node["Actual Loops"]
        return max([own, *(rows_read(child) for child in node.get("Plans", []))])

    parsed: Any = json.loads(plan) if isinstance(plan, str) else plan
    assert rows_read(parsed[0]["Plan"]) < 1000


async def test_expired_rows_are_marked_and_dead_letters_are_not(engine: AsyncEngine) -> None:
    """Verify only rows that will be sent again count another expiry."""
    async with engine.begin() as conn:
        again = await _insert(conn, **_EXPIRED, attempts=1)
        spent = await _insert(conn, **_EXPIRED, attempts=5)
        await reclaim_expired_leases(conn, max_attempts=5)
        rows = await conn.execute(select(outbox_message.c.id, outbox_message.c.lease_expiries))

    assert {row.id: row.lease_expiries for row in rows} == {again: 1, spent: 0}
