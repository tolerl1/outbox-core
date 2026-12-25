"""Relay for polling, claiming, and dispatching outbox messages."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from datetime import timedelta
from typing import Literal

from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from outbox.config import RelayConfig
from outbox.errors import PermanentDeliveryError
from outbox.providers.protocol import MessageProvider
from outbox.relay._delivered import DeliveredBuffer
from outbox.relay.claim import CLAIMED_KEY_INDEX, claim_batch, reclaim_expired_leases
from outbox.relay.outcomes import (
    mark_dead_letter,
    mark_delivered,
    mark_delivered_batch,
    release_unsent,
    schedule_retry,
)
from outbox.types import ClaimedMessage, OutboundMessage, ReclaimedMessage, RelayCycleResult

logger = logging.getLogger(__name__)

Outcome = Literal["delivered", "failed", "dead_lettered", "released"]

_CLAIM_RETRIES = 3

# Sends must end this far into the lease, which leaves time to record the outcome
# before another relay may reclaim the row.
_USABLE_LEASE = 0.9


def _lost_claim_race(error: DBAPIError) -> bool:
    """Check whether a claim failed only because another one got a key first.

    Args:
        error (DBAPIError): the error the claim raised

    Returns:
        bool: True for a conflict on the one-claim-per-key index, or a deadlock
            between two claims waiting on each other's keys
    """
    sqlstate = getattr(error.orig, "sqlstate", None)
    return sqlstate == "40P01" or (sqlstate == "23505" and CLAIMED_KEY_INDEX in str(error.orig))


class Relay:
    """Poll, claim, and dispatch outbox rows to a MessageProvider.

    Manages the full delivery lifecycle: polling for pending messages, claiming
    them with leases, dispatching to a provider, and handling outcomes (deliver,
    retry, dead-letter). Owns retry/backoff/dead-lettering logic.

    Purging delivered rows is not this class's responsibility; see the README
    for the recommended purge query.

    Emits stdlib logging records under this module's logger name: claims and
    deliveries at DEBUG, retries and reclaimed leases at WARNING, dead-letters
    at ERROR (with the triggering exception, unless an expired lease caused
    it). Wire to a metrics/tracing stack via a handler or logging→OTel bridge.

    Attributes:
        _session_factory (async_sessionmaker[AsyncSession]): factory for
            creating database sessions
        _provider (MessageProvider): the transport provider
        _config (RelayConfig): relay configuration
        _worker_id (str): unique ID for this worker (auto-generated if None)
    """

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        provider: MessageProvider,
        config: RelayConfig,
        worker_id: str | None = None,
    ) -> None:
        """Initialize a relay.

        Args:
            session_factory (async_sessionmaker[AsyncSession]): factory for
                creating database sessions
            provider (MessageProvider): the message provider to deliver to
            config (RelayConfig): relay configuration
            worker_id (str | None): unique worker ID; must be distinct across
                concurrent Relay instances. Auto-generated if None using a random hex suffix.
        """
        self._session_factory = session_factory
        self._provider = provider
        self._config = config
        self._worker_id = worker_id or f"relay-{uuid.uuid4().hex[:12]}"
        self._stopping = asyncio.Event()
        # Whether the last cycle may have made more messages claimable at once.
        # Read by run_forever().
        self._poll_again = False
        # Suspects (rows whose lease expired before) and normal batches take
        # turns, so that neither can hold up the other.
        self._suspects_first = True

    def stop(self) -> None:
        """Ask the relay to stop, for good, without costing any message an attempt.

        Sends in progress finish and are recorded. Claimed messages that weren't
        sent yet go back to pending with their attempt given back. run_forever()
        then returns. Safe to call more than once, and from a signal handler
        installed with loop.add_signal_handler(); not safe from another thread.
        """
        self._stopping.set()

    async def poll_once(self) -> RelayCycleResult:
        """Run one poll, claim, and dispatch cycle.

        Reclaims expired leases, claims a batch of pending messages, and
        dispatches them concurrently to the provider, handling outcomes
        (deliver, retry, dead-letter) for each one. A message whose lease expired
        before is claimed and sent alone, since it may have killed its worker.
        Does nothing once stop() was called.

        Returns:
            RelayCycleResult: counts and timing for the cycle
        """
        start = time.monotonic()
        self._poll_again = False
        counts: dict[Outcome, int] = {
            "delivered": 0,
            "failed": 0,
            "dead_lettered": 0,
            "released": 0,
        }
        claimed: list[ClaimedMessage] = []

        if not self._stopping.is_set():
            async with self._session_factory() as session, session.begin():
                reclaimed = await reclaim_expired_leases(
                    session,
                    max_attempts=self._config.retry_policy.max_attempts,
                    topics=self._config.topics,
                )
            self._log_reclaimed(reclaimed)

            suspects_first = self._suspects_first
            suspects = suspects_first
            claimed, lease_start = await self._claim(suspects=suspects)
            if not claimed:
                suspects = not suspects
                claimed, lease_start = await self._claim(suspects=suspects)
            sent_suspect = suspects and bool(claimed)
            self._suspects_first = not sent_suspect

            if claimed:
                logger.debug(
                    "claimed %d outbox message(s)",
                    len(claimed),
                    extra={"outbox_claimed": len(claimed), "outbox_worker_id": self._worker_id},
                )
                await self._dispatch(claimed, lease_start, counts)
                # Suspects go one per cycle, so don't sleep between them, or after
                # the normal batch that took its turn in between. Require that
                # something was sent: a lease too short to send anything must not
                # become a busy loop.
                if counts["released"] < len(claimed) and (sent_suspect or not suspects_first):
                    self._poll_again = True

        return RelayCycleResult(
            claimed=len(claimed),
            delivered=counts["delivered"],
            failed=counts["failed"],
            dead_lettered=counts["dead_lettered"],
            duration=timedelta(seconds=time.monotonic() - start),
            released=counts["released"],
        )

    async def _claim(self, *, suspects: bool) -> tuple[list[ClaimedMessage], float]:
        """Claim the next messages, retrying if another claim got a key first.

        Args:
            suspects (bool): claim one message whose lease expired before,
                instead of a normal batch

        Returns:
            tuple[list[ClaimedMessage], float]: the claimed messages, and a
                time.monotonic() value from just before their lease began
        """
        for retries_left in range(_CLAIM_RETRIES, -1, -1):
            lease_start = time.monotonic()
            try:
                async with self._session_factory() as session, session.begin():
                    claimed = await claim_batch(
                        session,
                        batch_size=1 if suspects else self._config.batch_size,
                        lease_duration=self._config.lease_duration,
                        worker_id=self._worker_id,
                        topics=self._config.topics,
                        suspects=suspects,
                    )
                return claimed, lease_start
            except DBAPIError as error:
                if not _lost_claim_race(error):
                    raise
                logger.debug(
                    "claim lost a race for a partition key, %d retries left",
                    retries_left,
                    extra={"outbox_worker_id": self._worker_id},
                )
        return [], time.monotonic()

    async def _dispatch(
        self, claimed: list[ClaimedMessage], lease_start: float, counts: dict[Outcome, int]
    ) -> None:
        """Send a claimed batch and record every outcome before returning.

        Args:
            claimed (list[ClaimedMessage]): the messages to send
            lease_start (float): time.monotonic() value from just before the claim
            counts (dict[Outcome, int]): outcome counters to update
        """
        lease_seconds = self._config.lease_duration.total_seconds()
        deadline = lease_start + lease_seconds * _USABLE_LEASE
        semaphore = asyncio.Semaphore(self._config.dispatch_concurrency)
        unsent: list[ClaimedMessage] = []

        async def _record(messages: list[ClaimedMessage]) -> None:
            for message, recorded in await self._record_delivered(messages):
                counts["delivered" if recorded else "failed"] += 1
                # The key's next message may be claimable now.
                if recorded and message.partition_key is not None:
                    self._poll_again = True

        delivered = DeliveredBuffer(_record)

        async def _run(message: ClaimedMessage) -> None:
            async with semaphore:
                remaining = deadline - time.monotonic()
                if self._stopping.is_set() or remaining <= 0:
                    unsent.append(message)
                    return
                # Contain per-message failures: `_send` already handles provider
                # errors, so anything reaching here is an outcome *write* failing
                # (a DB blip). Letting it propagate would cancel sibling sends
                # mid-flight via the TaskGroup and abandon the rest of the batch.
                # Instead, count the message as failed and let its lease expiry
                # redeliver it.
                try:
                    failure = await self._send(message, remaining)
                except Exception:
                    self._log_outcome_write_failed(message.id)
                    failure = "failed"
            if failure is None:
                delivered.add(message)
            else:
                counts[failure] += 1

        async with asyncio.TaskGroup() as writer:
            writer.create_task(delivered.run())
            try:
                async with asyncio.TaskGroup() as sends:
                    for message in claimed:
                        sends.create_task(_run(message))
            finally:
                delivered.close()

        if unsent:
            released = await self._release([message.id for message in unsent])
            counts["released" if released else "failed"] += len(unsent)

    async def run_forever(self) -> None:
        """Run poll_once() in a loop until stop() is called.

        Catches exceptions from poll_once() and sleeps before retrying. Skips
        sleep when a full batch is claimed (backlog still being drained) or
        when a keyed message was delivered (its key's next message may now be
        claimable), and while messages whose lease expired before are being sent
        one at a time. A failed keyed message doesn't skip the sleep, so a stuck
        key can't turn this into a busy loop.
        """
        while not self._stopping.is_set():
            poll_again_now = False
            try:
                result = await self.poll_once()
                # A full batch means more is waiting, unless none of it could be sent.
                full_batch = result.claimed >= self._config.batch_size
                poll_again_now = self._poll_again or (
                    full_batch and result.released < result.claimed
                )
            except Exception:
                logger.error(
                    "outbox relay poll cycle failed, will retry after the poll interval",
                    exc_info=True,
                    extra={"outbox_worker_id": self._worker_id},
                )
            if not poll_again_now:
                await self._sleep(self._config.poll_interval)

    async def _sleep(self, duration: timedelta) -> None:
        """Sleep for a duration, or until stop() is called.

        Args:
            duration (timedelta): how long to sleep
        """
        try:
            async with asyncio.timeout(duration.total_seconds()):
                await self._stopping.wait()
        except TimeoutError:
            pass

    async def _send(
        self, message: ClaimedMessage, remaining: float
    ) -> Literal["failed", "dead_lettered"] | None:
        """Send one message, and record the outcome if it failed.

        Args:
            message (ClaimedMessage): the claimed message to send
            remaining (float): seconds left in which the send must finish

        Returns:
            Literal["failed", "dead_lettered"] | None: None if it was sent and
                still has to be recorded as delivered
        """
        outbound = OutboundMessage(
            id=message.id,
            topic=message.topic,
            payload=message.payload,
            content_type=message.content_type,
            headers=message.headers,
            partition_key=message.partition_key,
        )
        limit = remaining
        if self._config.send_timeout is not None:
            limit = min(limit, self._config.send_timeout.total_seconds())

        timeout = asyncio.timeout(limit)
        try:
            try:
                async with timeout:
                    await self._provider.send(outbound)
            except TimeoutError:
                if timeout.expired():
                    raise TimeoutError(f"send() did not finish within {limit:.1f}s") from None
                raise
        except Exception as error:
            # attempts is incremented by the claim query itself, so the RETURNING
            # value is already the count for this attempt: no +1 here.
            return await self._handle_failure(message.id, message.attempts, error)
        return None

    async def _record_delivered(
        self, messages: list[ClaimedMessage]
    ) -> list[tuple[ClaimedMessage, bool]]:
        """Record delivered messages together, or one by one if that fails.

        Args:
            messages (list[ClaimedMessage]): messages the provider accepted

        Returns:
            list[tuple[ClaimedMessage, bool]]: each message, and whether its
                write went through (a fenced-out write counts as through)
        """
        applied: set[int] = set()
        failed: set[int] = set()
        try:
            async with self._session_factory() as session, session.begin():
                applied = await mark_delivered_batch(
                    session, [message.id for message in messages], worker_id=self._worker_id
                )
        except Exception:
            # Retry each on its own, so one bad write can't fail the others.
            for message in messages:
                try:
                    async with self._session_factory() as session, session.begin():
                        if await mark_delivered(session, message.id, worker_id=self._worker_id):
                            applied.add(message.id)
                except Exception:
                    self._log_outcome_write_failed(message.id)
                    failed.add(message.id)

        for message in messages:
            if message.id in failed:
                continue
            if message.id not in applied:
                self._log_fenced_out(message.id, "delivered")
            logger.debug(
                "delivered outbox message id=%s topic=%s attempt=%d",
                message.id,
                message.topic,
                message.attempts,
                extra={"outbox_message_id": message.id, "outbox_attempt": message.attempts},
            )
        return [(message, message.id not in failed) for message in messages]

    async def _release(self, message_ids: list[int]) -> bool:
        """Return messages that were claimed but never sent to pending.

        Args:
            message_ids (list[int]): IDs of the unsent messages

        Returns:
            bool: False if the write failed, which leaves the rows claimed until
                their lease expires
        """
        extra = {"outbox_unsent": len(message_ids), "outbox_worker_id": self._worker_id}
        try:
            async with self._session_factory() as session, session.begin():
                await release_unsent(session, message_ids, worker_id=self._worker_id)
        except Exception:
            logger.error(
                "could not release %d unsent outbox message(s); they stay claimed until "
                "their lease expires",
                len(message_ids),
                exc_info=True,
                extra=extra,
            )
            return False
        if self._stopping.is_set():
            logger.info(
                "relay stopping: returned %d unsent outbox message(s) to pending",
                len(message_ids),
                extra=extra,
            )
        else:
            logger.warning(
                "lease ran out before %d outbox message(s) were sent; returned them to "
                "pending. Lower batch_size, or raise lease_duration or "
                "dispatch_concurrency",
                len(message_ids),
                extra=extra,
            )
        return True

    async def _handle_failure(
        self, message_id: int, attempt: int, error: Exception
    ) -> Literal["failed", "dead_lettered"]:  # subset of Outcome
        """Handle a provider send failure by scheduling retry or dead-lettering.

        A PermanentDeliveryError is dead-lettered whatever the attempt number.

        Args:
            message_id (int): ID of the failed message
            attempt (int): the attempt number that failed
            error (Exception): the exception from the provider

        Returns:
            Literal["failed", "dead_lettered"]: outcome key
        """
        if isinstance(
            error, PermanentDeliveryError
        ) or self._config.retry_policy.should_dead_letter(attempts=attempt):
            async with self._session_factory() as session, session.begin():
                applied = await mark_dead_letter(
                    session, message_id, error=error, worker_id=self._worker_id
                )
            if not applied:
                self._log_fenced_out(message_id, "dead_lettered")
            logger.error(
                "dead-lettered outbox message id=%s after %d attempt(s): %s",
                message_id,
                attempt,
                error,
                extra={"outbox_message_id": message_id, "outbox_attempt": attempt},
                exc_info=error,
            )
            return "dead_lettered"

        backoff = self._config.retry_policy.next_backoff(attempt)
        async with self._session_factory() as session, session.begin():
            applied = await schedule_retry(
                session, message_id, backoff=backoff, error=error, worker_id=self._worker_id
            )
        if not applied:
            self._log_fenced_out(message_id, "retried")
        logger.warning(
            "outbox message id=%s failed on attempt %d, retrying in %.1fs: %s",
            message_id,
            attempt,
            backoff.total_seconds(),
            error,
            extra={"outbox_message_id": message_id, "outbox_attempt": attempt},
        )
        return "failed"

    def _log_outcome_write_failed(self, message_id: int) -> None:
        """Log the exception being handled as a failed outcome write.

        Args:
            message_id (int): ID of the message whose outcome wasn't recorded
        """
        logger.error(
            "outcome write failed for outbox message id=%s; the row stays "
            "claimed and will be redelivered after its lease expires",
            message_id,
            exc_info=True,
            extra={"outbox_message_id": message_id, "outbox_worker_id": self._worker_id},
        )

    def _log_reclaimed(self, reclaimed: list[ReclaimedMessage]) -> None:
        """Log each row whose expired lease was reclaimed.

        Args:
            reclaimed (list[ReclaimedMessage]): rows the reclaim pass moved
        """
        for message in reclaimed:
            extra = {
                "outbox_message_id": message.id,
                "outbox_attempt": message.attempts,
                "outbox_worker_id": self._worker_id,
            }
            if message.dead_lettered:
                logger.error(
                    "dead-lettered outbox message id=%s topic=%s: lease expired after "
                    "%d attempt(s)",
                    message.id,
                    message.topic,
                    message.attempts,
                    extra=extra,
                )
            else:
                logger.warning(
                    "outbox message id=%s topic=%s returned to pending: lease expired on "
                    "attempt %d",
                    message.id,
                    message.topic,
                    message.attempts,
                    extra=extra,
                )

    def _log_fenced_out(self, message_id: int, outcome: str) -> None:
        """Log that an outcome update was fenced out by lease reclamation.

        The row's outcome UPDATE didn't apply because this worker no longer
        held the claim — another worker reclaimed the expired lease and
        already handled it. Local outcome counters still count this message
        as `outcome` (what this worker observed); the persisted row state
        reflects what the other worker did.

        Args:
            message_id (int): ID of the fenced-out message
            outcome (str): the outcome this worker computed
        """
        logger.warning(
            "outbox message id=%s outcome=%s was fenced out — lease was reclaimed "
            "and handled by another worker",
            message_id,
            outcome,
            extra={"outbox_message_id": message_id, "outbox_worker_id": self._worker_id},
        )
