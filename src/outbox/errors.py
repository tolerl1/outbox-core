"""Exceptions raised by the outbox library."""


class OutboxError(Exception):
    """Base class for all errors raised by this library."""


class PermanentDeliveryError(OutboxError):
    """Raised by a provider when sending the same message again can't succeed.

    The relay dead-letters the message at once instead of retrying it. Don't
    raise it for anything that can recover by itself, such as network or
    authentication errors.
    """


class PayloadTooLargeError(PermanentDeliveryError):
    """Raised when a payload exceeds the transport's size limit."""
