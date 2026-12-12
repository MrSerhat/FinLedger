"""Deterministic fixtures for reconciliation and small benchmarks."""

import json
import random
from pathlib import Path


def event(event_id, kind, payment, amount, currency="USD", *, movement=None, day=4):
    return {
        "event_id": event_id,
        "kind": kind,
        "movement_id": movement or event_id,
        "payment_ref": payment,
        "currency": currency,
        "amount_minor": amount,
        "occurred_at": f"2025-01-{day:02d}T12:00:00Z",
    }


def demo_events(part="all"):
    partial = event("s-part-1", "settlement", "pay-split", 600, day=2)
    initial = [
        partial,
        event("b-split", "booking", "pay-split", 1000, day=1),
        partial,
        {**partial, "event_id": "s-part-1-relayed"},
        event("b-pending", "booking", "pay-pending", 5000, "EUR"),
        event("b-short", "booking", "pay-short", 1200, "GBP"),
        event("s-short", "settlement", "pay-short", 1100, "GBP", day=5),
        event("s-orphan", "settlement", "pay-orphan", 1850),
        event("b-over", "booking", "pay-over", 1000, "EUR"),
        event("s-over", "settlement", "pay-over", 1050, "EUR", day=5),
        event("b-currency", "booking", "pay-currency", 1000),
        event("s-currency", "settlement", "pay-currency", 1350, "EUR", day=5),
    ]
    late = [
        event("s-part-2", "settlement", "pay-split", 400, day=3),
        {**partial, "amount_minor": 601},
        event("s-invalid", "settlement", "pay-split", 0, day=3),
    ]
    if part in ("all", "initial"):
        yield from initial
    if part in ("all", "late"):
        yield from late


def volume_events(orders, seed):
    randomizer = random.Random(seed)
    for index in range(orders):
        payment = f"bench-{index:08}"
        amount = randomizer.randrange(100, 100001)
        currency = randomizer.choice(("USD", "EUR", "GBP"))
        booking = event(f"b-{payment}", "booking", payment, amount, currency, day=1)
        settlement = event(f"s-{payment}", "settlement", payment, amount, currency, day=2)
        if index % 7 == 0:
            yield settlement
            yield booking
        else:
            yield booking
            yield settlement
        if index % 23 == 0:
            yield settlement


def write_events(path: Path, events) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for body in events:
            output.write(json.dumps(body, separators=(",", ":")) + "\n")
            count += 1
    return count
