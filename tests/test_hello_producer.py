"""Phase 1 tests. Mostly here so pytest is set up; real logic tests come in Phase 2."""

from datetime import datetime

from producers.hello_producer import build_hello_message


def test_message_has_required_fields():
    message = build_hello_message(1)
    assert set(message.keys()) == {"message_id", "text", "sent_at"}


def test_each_message_gets_a_unique_id():
    first = build_hello_message(1)
    second = build_hello_message(2)
    assert first["message_id"] != second["message_id"]


def test_sent_at_is_a_timezone_aware_timestamp():
    message = build_hello_message(1)
    parsed = datetime.fromisoformat(message["sent_at"])
    # tzinfo is None for "naive" times, which are ambiguous. We require UTC.
    assert parsed.tzinfo is not None
