"""Validate immutable payment and settlement movements."""

import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime

CURRENCIES = {"USD", "EUR", "GBP"}
MAX_AMOUNT_MINOR = 1_000_000_000_000
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}")


@dataclass(frozen=True)
class Event:
    event_id: str
    kind: str
    movement_id: str
    payment_ref: str
    currency: str
    amount_minor: int
    occurred_at: datetime

    @property
    def movement(self) -> tuple:
        return (
            self.kind,
            self.movement_id,
            self.payment_ref,
            self.currency,
            self.amount_minor,
            self.occurred_at,
        )


def unique_fields(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError("duplicate_json_field")
        result[name] = value
    return result


def timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            raise ValueError
        return parsed.astimezone(UTC)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("invalid_timestamp") from error


def parse_event(raw: bytes) -> Event:
    try:
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields)
    except (UnicodeError, json.JSONDecodeError, RecursionError) as error:
        raise ValueError("invalid_json") from error
    if not isinstance(body, dict) or body.keys() != Event.__dataclass_fields__.keys():
        raise ValueError("invalid_fields")
    if body["kind"] not in ("booking", "settlement"):
        raise ValueError("invalid_kind")
    for field in ("event_id", "movement_id", "payment_ref"):
        if not isinstance(body[field], str) or not IDENTIFIER.fullmatch(body[field]):
            raise ValueError(f"invalid_{field}")
    if not isinstance(body["currency"], str) or body["currency"] not in CURRENCIES:
        raise ValueError("unsupported_currency")
    amount = body["amount_minor"]
    if type(amount) is not int or not 1 <= amount <= MAX_AMOUNT_MINOR:
        raise ValueError("invalid_amount_minor")
    body["occurred_at"] = timestamp(body["occurred_at"])
    return Event(**body)
