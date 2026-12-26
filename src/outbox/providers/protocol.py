"""Protocol for message delivery providers."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from outbox.types import OutboundMessage


@runtime_checkable
class MessageProvider(Protocol):
    """Deliver messages to a transport of the consumer's choice.

    Implementations send a single message to their underlying transport.
    The Relay owns retry/backoff/dead-lettering logic, so send() must be a
    single attempt that raises on failure — do not implement retry loops or
    swallow transport exceptions in the provider. The Relay cancels a send that
    outlives its time limit, so don't swallow CancelledError either.
    """

    async def send(self, message: OutboundMessage) -> None:
        """Send a message to the transport.

        Args:
            message (OutboundMessage): the message to deliver

        Raises:
            outbox.errors.PayloadTooLargeError: if the payload exceeds what
                the transport can carry
            outbox.errors.PermanentDeliveryError: if sending the same message
                again can't succeed; the Relay dead-letters it at once
            Exception: any other transport-specific failure; the Relay will retry
                or dead-letter based on its retry policy
        """
        ...
