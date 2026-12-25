"""Claiming logic for polling pending outbox messages."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from sqlalchemy import Row, Text, bindparam, case, func, select, text, true, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from outbox.schemas import MessageStatus, outbox_message
from outbox.types import ClaimedMessage, ReclaimedMessage

# Above this many distinct unresolved partition keys, looking up each key's first
# row costs more than walking the pending rows in order (see spec 0008).
_MAX_SCANNED_KEYS = 1000

CLAIMED_KEY_INDEX = "ix_outbox_claimed_key"

# The filters every claim applies to a candidate row. The second half skips a key
# that already has a claim in flight; ix_outbox_claimed_key backs it up when two
# claims race.
_CLAIMABLE = """o.status = 'pending' AND o.available_at <= now(){topic_clause}
      AND (
          o.partition_key IS NULL
          OR NOT EXISTS (
              SELECT 1 FROM outbox_message inflight
              WHERE inflight.partition_key = o.partition_key
                AND inflight.status = 'claimed'
          )
      )"""

# The make_interval(secs => :lease_seconds) expression below is mirrored by the
# seconds_interval helper in relay._sql: keep the two in sync when editing.
# The array makes Postgres look the rows up by primary key. A join lets it scan the
# whole table instead.
_CLAIM_UPDATE = """UPDATE outbox_message o
SET status = 'claimed',
    claimed_at = now(),
    lease_expires_at = now() + make_interval(secs => :lease_seconds),
    worker_id = :worker_id,
    attempts = o.attempts + 1,
    updated_at = now()
WHERE o.id = ANY(ARRAY(SELECT id FROM claimed))
RETURNING o.id, o.topic, o.payload, o.content_type, o.headers, o.partition_key, o.attempts"""

# Walks pending rows oldest first and checks each keyed one for an earlier
# unresolved row. Fast unless many blocked rows come before the claimable ones.
_CLAIM_IN_ORDER = (
    """
WITH claimed AS (
    SELECT o.id FROM outbox_message o
    WHERE """
    + _CLAIMABLE
    + """
      AND o.lease_expiries {suspect_clause}
      AND (
          o.partition_key IS NULL
          OR NOT EXISTS (
              SELECT 1 FROM outbox_message blocker
              WHERE blocker.partition_key = o.partition_key
                AND blocker.id < o.id
                AND blocker.status IN ('pending', 'claimed')
          )
      )
    ORDER BY o.available_at, o.id
    FOR UPDATE SKIP LOCKED
    LIMIT :batch_size
)
"""
    + _CLAIM_UPDATE
)

# Jumps from key to key and reads only each key's first unresolved row, so rows
# blocked behind it cost nothing. Selects the same rows as _CLAIM_IN_ORDER. Gives
# up (key_count over the limit, no rows claimed) when there are too many keys.
# Each branch locks its own rows before its LIMIT applies, so that concurrent
# claimers move on to other rows instead of coming up short.
_CLAIM_BY_KEY = (
    """
WITH RECURSIVE walk AS (
    (
        SELECT partition_key, id FROM outbox_message
        WHERE status IN ('pending', 'claimed') AND partition_key IS NOT NULL
        ORDER BY partition_key, id
        LIMIT 1
    )
    UNION ALL
    SELECT following.partition_key, following.id
    FROM walk CROSS JOIN LATERAL (
        SELECT partition_key, id FROM outbox_message
        WHERE status IN ('pending', 'claimed') AND partition_key IS NOT NULL
          AND partition_key > walk.partition_key
        ORDER BY partition_key, id
        LIMIT 1
    ) following
),
heads AS (SELECT id FROM walk LIMIT :max_keys + 1),
keys AS (SELECT count(*) AS key_count FROM heads),
unkeyed AS (
    SELECT o.id, o.available_at FROM outbox_message o
    WHERE o.status = 'pending' AND o.available_at <= now(){topic_clause}
      AND o.partition_key IS NULL
      AND o.lease_expiries = 0
      AND (SELECT key_count FROM keys) <= :max_keys
    ORDER BY o.available_at, o.id
    FOR UPDATE SKIP LOCKED
    LIMIT :batch_size
),
keyed AS (
    SELECT o.id, o.available_at FROM outbox_message o
    WHERE o.id = ANY(ARRAY(SELECT id FROM heads))
      AND """
    + _CLAIMABLE
    + """
      AND o.lease_expiries = 0
      AND (SELECT key_count FROM keys) <= :max_keys
    ORDER BY o.available_at, o.id
    FOR UPDATE SKIP LOCKED
    LIMIT :batch_size
),
claimed AS (
    SELECT id FROM (SELECT * FROM unkeyed UNION ALL SELECT * FROM keyed) candidates
    ORDER BY available_at, id
    LIMIT :batch_size
),
updated AS (
"""
    + _CLAIM_UPDATE
    + """
)
SELECT keys.key_count, updated.* FROM keys LEFT JOIN updated ON true
"""
)


def _reclaim_stmt(max_attempts: int, topics: list[str] | None):
    """Build an UPDATE statement to reclaim expired leases.

    Rows with expired leases are either returned to pending (if they haven't
    reached max_attempts) or dead-lettered (if they have). Dead-lettered rows
    keep their worker_id to record which worker held the final claim.

    Rows another transaction has locked are skipped and picked up by a later
    pass, so one stalled transaction can't block every relay's poll cycle, and
    concurrent reclaims can't deadlock on each other.

    Args:
        max_attempts (int): the maximum number of attempts from the retry policy
        topics (list[str] | None): topics to reclaim; None reclaims all

    Returns:
        Update: a SQLAlchemy update statement for reclaiming expired leases
    """
    expired = (
        select(outbox_message.c.id)
        .where(
            outbox_message.c.status == MessageStatus.CLAIMED.value,
            outbox_message.c.lease_expires_at < func.now(),
            # Applies to both outcomes: returning another relay's rows to pending
            # would let a crashing message escape that relay's max_attempts.
            true() if topics is None else outbox_message.c.topic.in_(topics),
        )
        .with_for_update(skip_locked=True)
        .cte("expired")
    )
    exhausted = outbox_message.c.attempts >= max_attempts
    return (
        update(outbox_message)
        .where(outbox_message.c.id == expired.c.id)
        .values(
            status=case(
                (exhausted, MessageStatus.DEAD_LETTER.value),
                else_=MessageStatus.PENDING.value,
            ),
            # The worker may have died on this row, so the relay sends it alone
            # next time. A slow batch sets this too, which costs only speed.
            lease_expiries=outbox_message.c.lease_expiries + case((exhausted, 0), else_=1),
            claimed_at=None,
            lease_expires_at=None,
            # A dead-lettered row keeps its worker_id: it identifies the worker
            # that held the final, fatal claim (crashed or lost its lease).
            worker_id=case(
                (exhausted, outbox_message.c.worker_id),
                else_=None,
            ),
            last_error=case(
                (
                    exhausted,
                    "lease expired after "
                    + func.cast(outbox_message.c.attempts, Text)
                    + " attempts",
                ),
                else_=outbox_message.c.last_error,
            ),
            updated_at=func.now(),
        )
        .returning(
            outbox_message.c.id,
            outbox_message.c.topic,
            outbox_message.c.attempts,
            outbox_message.c.status,
        )
    )


def _reject_empty_topics(topics: list[str] | None) -> None:
    """Refuse an empty topics list, which must never mean "all".

    Args:
        topics (list[str] | None): the topics filter to check

    Raises:
        ValueError: if topics is an empty list
    """
    if topics is not None and not topics:
        raise ValueError("topics must be None (all topics) or a non-empty list")


def _claim_stmt(sql: str, topics: list[str] | None):
    """Turn claim SQL into a statement with typed result columns.

    Args:
        sql (str): one of the claim queries, already formatted
        topics (list[str] | None): the topics filter, if the SQL has one

    Returns:
        TextualSelect: the statement, ready to execute
    """
    stmt = text(sql)
    if topics:
        stmt = stmt.bindparams(bindparam("topics", expanding=True))
    # Matched by name, so the leading key_count column of one query is fine.
    return stmt.columns(
        id=outbox_message.c.id.type,
        topic=outbox_message.c.topic.type,
        payload=outbox_message.c.payload.type,
        content_type=outbox_message.c.content_type.type,
        headers=outbox_message.c.headers.type,
        partition_key=outbox_message.c.partition_key.type,
        attempts=outbox_message.c.attempts.type,
    )


def _claimed_message(row: Row[Any]) -> ClaimedMessage:
    """Convert a claim query row.

    Args:
        row (Row[Any]): a row with the claim queries' RETURNING columns

    Returns:
        ClaimedMessage: the claimed message
    """
    return ClaimedMessage(
        id=row.id,
        topic=row.topic,
        payload=row.payload,
        content_type=row.content_type,
        headers=row.headers,
        partition_key=row.partition_key,
        attempts=row.attempts,
    )


async def claim_batch(
    conn: AsyncConnection | AsyncSession,
    *,
    batch_size: int,
    lease_duration: timedelta,
    worker_id: str,
    topics: list[str] | None = None,
    suspects: bool = False,
) -> list[ClaimedMessage]:
    """Claim a batch of pending messages with SKIP LOCKED.

    Safe under any number of concurrent callers: concurrent claimers partition
    the pending set rather than double-claiming or blocking on each other.
    Selection prefers the oldest available_at (id as tiebreaker), so retries
    re-enter in scheduled order rather than jumping the queue — but the order
    of the returned list is not guaranteed, and no delivery-ordering guarantee
    is implied across different (or absent) partition keys.

    Rows whose lease expired before are never mixed with others, because one of
    them may be killing its worker. They are claimed only with suspects=True.

    A row with a non-null partition_key is only claimable if no earlier row
    (lower id) sharing that key is still unresolved (status 'pending' or
    'claimed'); 'delivered' and 'dead_letter' are terminal and stop blocking.
    This makes same-key rows claimable in id order among committed pending
    rows. A key with a claim in flight is skipped whatever the ids, and
    ix_outbox_claimed_key enforces that when claims race: the loser fails with a
    unique violation, or a deadlock error, and should be retried. Claim order
    matches enqueue order for the common case of non-overlapping same-key
    writers, though id is assigned at insert time rather than commit time, so
    genuinely concurrent same-key
    transactions can commit out of id order (see docs/delivering.md for the
    precise guarantee). The trade-off: a stuck or slow-retrying keyed message
    head-of-line-blocks every later message sharing its key until it
    resolves. Rows with a null partition_key are unaffected: the predicate
    is a no-op for them.

    Args:
        conn (AsyncConnection | AsyncSession): database connection/session to
            execute through
        batch_size (int): maximum number of messages to claim
        lease_duration (timedelta): duration to hold the claim (lease)
        worker_id (str): unique ID of this worker for claim ownership
        topics (list[str] | None): topics to claim; None claims all; empty
            list raises ValueError
        suspects (bool): claim only rows whose lease expired before, instead of
            only rows whose lease never did

    Returns:
        list[ClaimedMessage]: claimed messages with updated attempt counts

    Raises:
        ValueError: if topics is an empty list
    """
    _reject_empty_topics(topics)
    topic_clause = " AND o.topic IN :topics" if topics else ""
    params: dict[str, object] = {
        "batch_size": batch_size,
        "lease_seconds": lease_duration.total_seconds(),
        "worker_id": worker_id,
    }
    if topics:
        params["topics"] = topics

    if not suspects:
        stmt = _claim_stmt(_CLAIM_BY_KEY.format(topic_clause=topic_clause), topics)
        rows = (await conn.execute(stmt, {**params, "max_keys": _MAX_SCANNED_KEYS})).all()
        if rows[0].key_count <= _MAX_SCANNED_KEYS:
            # A claim of nothing still returns one row, holding only the count.
            return [_claimed_message(row) for row in rows if row.id is not None]

    suspect_clause = "> 0" if suspects else "= 0"
    stmt = _claim_stmt(
        _CLAIM_IN_ORDER.format(topic_clause=topic_clause, suspect_clause=suspect_clause), topics
    )
    return [_claimed_message(row) for row in await conn.execute(stmt, params)]


async def reclaim_expired_leases(
    conn: AsyncConnection | AsyncSession,
    *,
    max_attempts: int,
    topics: list[str] | None = None,
) -> list[ReclaimedMessage]:
    """Return claimed-but-abandoned rows to pending or dead-letter them.

    A row whose lease expired but which has already reached `max_attempts` is
    dead-lettered instead of recycled — this is the poison-message crash-loop
    guard: since `attempts` is now incremented at claim time (see `claim_batch`),
    a worker process dying mid-send still counts as an attempt, so a row can't
    loop claimed/expired forever without ever being dead-lettered.

    Args:
        conn (AsyncConnection | AsyncSession): database connection/session to
            execute through
        max_attempts (int): the maximum number of attempts from the retry policy
        topics (list[str] | None): topics to reclaim, normally the ones this
            relay claims; None reclaims all; empty list raises ValueError

    Returns:
        list[ReclaimedMessage]: the rows reclaimed, in no guaranteed order

    Raises:
        ValueError: if topics is an empty list
    """
    _reject_empty_topics(topics)
    result = await conn.execute(_reclaim_stmt(max_attempts, topics))
    return [
        ReclaimedMessage(
            id=row.id,
            topic=row.topic,
            attempts=row.attempts,
            dead_lettered=row.status == MessageStatus.DEAD_LETTER.value,
        )
        for row in result
    ]
