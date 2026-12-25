"""Collects delivered messages so they can be recorded in batches."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from outbox.types import ClaimedMessage

_FLUSH_SIZE = 50
_FLUSH_DELAY_SECONDS = 0.1


class DeliveredBuffer:
    """Hand delivered messages to a writer in groups.

    run() is the only caller of the writer, so writes never overlap. It writes
    when 50 messages are waiting, when the oldest has waited 100 ms, and when the
    buffer is closed.

    Attributes:
        _write (Callable[[list[ClaimedMessage]], Awaitable[None]]): records one
            group; must handle its own errors
        _waiting (list[ClaimedMessage]): delivered but not yet recorded
        _closed (bool): True once no more messages will be added
        _changed (asyncio.Event): set when run() may have something to do
    """

    def __init__(self, write: Callable[[list[ClaimedMessage]], Awaitable[None]]) -> None:
        """Initialize an empty buffer.

        Args:
            write (Callable[[list[ClaimedMessage]], Awaitable[None]]): records
                one group of delivered messages
        """
        self._write = write
        self._waiting: list[ClaimedMessage] = []
        self._closed = False
        self._changed = asyncio.Event()

    def add(self, message: ClaimedMessage) -> None:
        """Queue a delivered message to be recorded.

        Args:
            message (ClaimedMessage): the message that was just sent
        """
        self._waiting.append(message)
        if len(self._waiting) in (1, _FLUSH_SIZE):
            self._changed.set()

    def close(self) -> None:
        """Make run() record what is waiting and return."""
        self._closed = True
        self._changed.set()

    async def run(self) -> None:
        """Record messages until the buffer is closed and empty."""
        while True:
            await self._changed.wait()
            self._changed.clear()
            if self._waiting and not self._closed and len(self._waiting) < _FLUSH_SIZE:
                try:
                    async with asyncio.timeout(_FLUSH_DELAY_SECONDS):
                        await self._changed.wait()
                except TimeoutError:
                    pass
            while self._waiting:
                group, self._waiting = self._waiting, []
                await self._write(group)
            if self._closed:
                return
