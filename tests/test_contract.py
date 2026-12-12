import json
from datetime import UTC

import pytest

from finledger.contract import parse_event
from finledger.synthetic import demo_events, event, write_events


def test_contract_preserves_integer_amount_and_normalizes_timezone():
    payload = event("event-1", "booking", "pay-1", 1001)
    payload["occurred_at"] = "2025-01-01T03:00:00+03:00"
    parsed = parse_event(json.dumps(payload).encode())
    assert type(parsed.amount_minor) is int
    assert parsed.amount_minor == 1001
    assert parsed.occurred_at.tzinfo == UTC
    assert parsed.occurred_at.hour == 0


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"amount_minor": 0}, "invalid_amount_minor"),
        ({"amount_minor": 1000.0}, "invalid_amount_minor"),
        ({"amount_minor": True}, "invalid_amount_minor"),
        ({"amount_minor": 10**12 + 1}, "invalid_amount_minor"),
        ({"currency": "JPY"}, "unsupported_currency"),
        ({"occurred_at": "2025-01-01T12:00:00"}, "invalid_timestamp"),
        ({"event_id": "a/b"}, "invalid_event_id"),
        ({"kind": "refund"}, "invalid_kind"),
    ],
)
def test_invalid_inputs(overrides, reason):
    body = event("e1", "booking", "p1", 25) | overrides
    with pytest.raises(ValueError, match=f"^{reason}$"):
        parse_event(json.dumps(body).encode())


def test_duplicate_json_keys_are_rejected():
    with pytest.raises(ValueError, match="duplicate_json_field"):
        parse_event(b'{"amount_minor":1,"amount_minor":2}')


def test_fixture_bytes_are_deterministic(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"
    assert write_events(first, demo_events()) == 15
    write_events(second, demo_events())
    assert first.read_bytes() == second.read_bytes()
