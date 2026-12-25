from outbox.relay.outcomes import _format_error  # pyright: ignore[reportPrivateUsage]


def test_error_text_keeps_the_exception_type_and_message() -> None:
    """Verify the stored form is `Type: message`."""
    assert _format_error(RuntimeError("broker unreachable")) == "RuntimeError: broker unreachable"


def test_error_text_drops_nul_bytes_postgres_text_cannot_store() -> None:
    """Verify NUL bytes are removed, since they would make the outcome write fail."""
    assert _format_error(RuntimeError("bad\x00frame")) == "RuntimeError: badframe"


def test_error_text_is_truncated() -> None:
    """Verify a very long message is cut to the column budget."""
    assert len(_format_error(RuntimeError("x" * 10_000))) == 2000
