import os
from concurrent.futures import ThreadPoolExecutor

import pytest

from finledger.store import audit, connect, initialize, load, reconcile, scratch_database
from finledger.stream import store_message
from finledger.synthetic import event, write_events


@pytest.fixture
def database():
    if not (dsn := os.getenv("FINLEDGER_TEST_DSN")):
        pytest.skip("FINLEDGER_TEST_DSN is required for PostgreSQL tests")
    with scratch_database(dsn) as sandbox:
        initialize(sandbox)
        yield sandbox


def fixture(tmp_path, name, *data):
    path = tmp_path / name
    write_events(path, data)
    return path


def test_transport_receipt_uses_topic_identity_and_verifies_payload(database):
    original = b'{"event_id":"booking-test","kind":"booking","movement_id":"booking-test","payment_ref":"test-payment","currency":"USD","amount_minor":500,"occurred_at":"2025-01-01T12:00:00Z"}'
    first_topic = ("test-id-one", "settlements", 0, 0)
    second_topic = ("test-id-two", "settlements", 0, 0)
    assert store_message(database, *first_topic, original) == ("accepted", False)
    assert store_message(database, *first_topic, original) == ("accepted", True)
    with pytest.raises(ValueError, match="payload differs"):
        store_message(database, *first_topic, original.replace(b"500", b"501"))
    assert store_message(database, *second_topic, original) == ("duplicate", False)
    with connect(database) as connection:
        assert connection.execute("SELECT count(*) FROM finledger.kafka_receipts").fetchone() == (
            2,
        )
        assert connection.execute("SELECT count(*) FROM finledger.movements").fetchone() == (1,)


def test_tombstone_and_empty_message_are_distinct(database):
    coord = ("test-id-three", "settlements", 1, 7)
    assert store_message(database, *coord, None) == ("invalid", False)
    assert store_message(database, *coord, None) == ("invalid", True)
    with pytest.raises(ValueError, match="payload differs"):
        store_message(database, *coord, b"")
    with connect(database) as connection:
        assert connection.execute("SELECT reason FROM finledger.deliveries").fetchone() == (
            "kafka_tombstone",
        )


def test_alias_is_deduplicated_and_cannot_be_reused(database, tmp_path):
    original = event("delivery-first", "settlement", "payment-1", 400, movement="movement-1")
    first = fixture(tmp_path, "original.jsonl", original)
    other = fixture(
        tmp_path,
        "transport-copy.jsonl",
        original | {"event_id": "delivery-alias"},
        original | {"event_id": "delivery-new", "amount_minor": 401},
    )
    disputed = fixture(
        tmp_path,
        "conflict.jsonl",
        original | {"event_id": "delivery-alias", "movement_id": "other"},
    )
    assert load(database, first)["accepted"] == 1
    second = load(database, other)
    assert (second["duplicate"], second["conflict"]) == (1, 1)
    assert [item["reason"] for item in audit(database, second["batch_sha256"])["deliveries"]] == [
        "movement_replay",
        "movement_identity_conflict",
    ]
    third = load(database, disputed)
    assert (
        audit(database, third["batch_sha256"])["deliveries"][0]["reason"]
        == "event_identity_conflict"
    )
    assert reconcile(database)[0]["settlement_totals"] == {"USD": 400}


def test_second_booking_is_audited_without_changing_expected_amount(database, tmp_path):
    booked = event("booking-original", "booking", "payment-1", 400)
    disputed = event("booking-different", "booking", "payment-1", 500)
    result = load(database, fixture(tmp_path, "bookings.jsonl", booked, disputed))
    assert result["accepted"] == result["conflict"] == 1
    assert (
        audit(database, result["batch_sha256"])["deliveries"][1]["reason"]
        == "booking_already_exists"
    )
    assert reconcile(database)[0]["expected_minor"] == 400


def test_transaction_rollback_clears_batches_audit_and_movements(database, tmp_path):
    path = fixture(tmp_path, "batch.jsonl", event("booking-1", "booking", "payment-1", 400))
    with pytest.raises(RuntimeError, match="Injected failure"):
        load(database, path, inject_failure=True)
    with connect(database) as connection:
        counts = connection.execute(
            """
            SELECT (SELECT count(*) FROM finledger.batches),
                   (SELECT count(*) FROM finledger.deliveries),
                   (SELECT count(*) FROM finledger.event_keys),
                   (SELECT count(*) FROM finledger.movements)
            """
        ).fetchone()
    assert counts == (0, 0, 0, 0)
    assert load(database, path)["accepted"] == 1


def test_concurrent_identical_deliveries_only_commit_once(database, tmp_path):
    path = fixture(tmp_path, "batch.jsonl", event("booking-1", "booking", "payment-1", 400))
    with ThreadPoolExecutor(max_workers=2) as workers:
        reports = list(workers.map(lambda _: load(database, path), range(2)))
    assert sorted(result["replayed"] for result in reports) == [False, True]
    assert reports[0]["batch_sha256"] == reports[1]["batch_sha256"]
    assert len(audit(database, reports[0]["batch_sha256"])["deliveries"]) == 1
    assert len(reconcile(database)) == 1


def test_reconciliation_sums_minor_units_exactly(database, tmp_path):
    path = fixture(
        tmp_path,
        "batch.jsonl",
        event("booking-1", "booking", "payment-1", 10**12),
        event("settle-1", "settlement", "payment-1", 10**12 - 1),
        event("settle-2", "settlement", "payment-1", 1),
    )
    load(database, path)
    report = reconcile(database)[0]
    assert report["status"] == "matched"
    assert report["settled_in_expected_minor"] == 10**12
    assert report["variance_minor"] == 0
