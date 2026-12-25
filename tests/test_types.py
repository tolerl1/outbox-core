import pytest

from outbox.types import OutboxMessage


def test_outbox_message_defaults_are_independent_per_instance() -> None:
    """Verify that modifying one OutboxMessage's headers doesn't affect another."""
    a = OutboxMessage(topic="orders.created", payload=b"{}")
    b = OutboxMessage(topic="orders.created", payload=b"{}")

    a.headers["x-request-id"] = "abc"

    assert b.headers == {}
    assert a.partition_key is None


def test_outbox_message_is_slotted() -> None:
    """Verify that OutboxMessage uses slots to prevent arbitrary attribute assignment."""
    message = OutboxMessage(topic="t", payload=b"{}")

    assert not hasattr(message, "__dict__")


def test_outbox_message_rejects_empty_topic() -> None:
    """Verify that an empty topic raises ValueError at construction time."""
    with pytest.raises(ValueError, match="topic"):
        OutboxMessage(topic="", payload=b"{}")


def test_outbox_message_rejects_whitespace_only_topic() -> None:
    """Verify that a whitespace-only topic raises ValueError at construction time."""
    with pytest.raises(ValueError, match="topic"):
        OutboxMessage(topic="   ", payload=b"{}")


@pytest.mark.parametrize("payload", ["a string", bytearray(b"{}"), 42, None, ["a", "list"]])
def test_outbox_message_rejects_a_payload_that_is_neither_bytes_nor_dict(payload: object) -> None:
    """Verify that a payload of the wrong type fails at construction, not at the driver."""
    with pytest.raises(TypeError, match="payload"):
        OutboxMessage(topic="t", payload=payload)  # type: ignore[arg-type]


@pytest.mark.parametrize("payload", [b"raw", {"order_id": 1}])
def test_outbox_message_accepts_bytes_and_dict_payloads(payload: bytes | dict[str, object]) -> None:
    """Verify that the two documented payload types are accepted."""
    assert OutboxMessage(topic="t", payload=payload).payload == payload
