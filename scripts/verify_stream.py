"""Verify FinLedger recovery across a real Kafka and PostgreSQL commit boundary."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from finledger.store import (
    MAX_LINE_BYTES,
    connect,
    initialize,
    local_dsn,
    reconcile,
    scratch_database,
)  # noqa: E402
from finledger.stream import consume, store_message, topic_identity  # noqa: E402
from finledger.synthetic import demo_events  # noqa: E402

PROJECT = Path(__file__).resolve().parents[1]


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def status(dsn):
    with connect(dsn) as connection:
        return {
            "receipts": connection.execute(
                "SELECT count(*) FROM finledger.kafka_receipts"
            ).fetchone()[0],
            "movements": connection.execute("SELECT count(*) FROM finledger.movements").fetchone()[
                0
            ],
            "deliveries": dict(
                connection.execute(
                    "SELECT outcome, count(*) FROM finledger.deliveries GROUP BY outcome"
                ).fetchall()
            ),
        }


def failure(operation, message):
    try:
        operation()
    except RuntimeError as error:
        require(str(error) == message, f"Unexpected failure: {error}")
    else:
        raise RuntimeError("Failure injection did not raise")


def publish(producer, topic, items):
    metadata = []

    def delivered(error, message):
        if error:
            metadata.append(error.name())
        else:
            metadata.append((message.partition(), message.offset()))

    for body in items:
        key = body["payment_ref"].encode() if isinstance(body, dict) else b"invalid"
        partition = hashlib.sha256(key).digest()[0] % 2
        raw = json.dumps(body).encode() if isinstance(body, dict) else body
        producer.produce(topic, key=key, value=raw, partition=partition, on_delivery=delivered)
    require(producer.flush(15) == 0, "The producer did not flush")
    require(
        len(metadata) == len(items) and all(isinstance(item, tuple) for item in metadata),
        "An input was not acknowledged",
    )
    return metadata


def group_offsets(bootstrap, group, topic):
    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False}
    )
    try:
        results = consumer.committed(
            [TopicPartition(topic, 0), TopicPartition(topic, 1)], timeout=12
        )
        return {item.partition: item.offset for item in results}
    finally:
        consumer.close()


def verify(dsn, bootstrap):
    topic = "finledger-e2e-" + uuid4().hex
    group = topic + "-reader"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    admin.create_topics(
        [NewTopic(topic, num_partitions=2, replication_factor=1)], request_timeout=15
    )[topic].result(timeout=18)
    try:
        with scratch_database(dsn) as database:
            return verify_topic(database, bootstrap, topic, group, producer)
    finally:
        admin.delete_topics([topic], request_timeout=15)[topic].result(timeout=18)


def verify_topic(database, bootstrap, topic, group, producer):
    def cli(reader, count):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "finledger",
                "consume",
                "--bootstrap",
                bootstrap,
                "--topic",
                topic,
                "--group",
                reader,
                "--max-messages",
                str(count),
                "--idle-seconds",
                "8",
            ],
            cwd=PROJECT,
            env={**os.environ, "FINLEDGER_DSN": database},
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        require(result.returncode == 0, result.stderr.strip())
        return json.loads(result.stdout)

    initialize(database)
    initial = list(demo_events("initial"))
    first = initial[0]
    ((partition, offset),) = publish(producer, topic, [first])
    topic_id = topic_identity(bootstrap, topic)
    before_commit = "Injected streaming failure before PostgreSQL commit"
    failure(
        lambda: store_message(
            database,
            topic_id,
            topic,
            partition,
            offset,
            json.dumps(first).encode(),
            inject_failure=True,
        ),
        before_commit,
    )
    require(
        status(database)["receipts"] == 0 and status(database)["movements"] == 0,
        "Pre-commit failure leaked state",
    )

    interrupted = "Injected interruption after PostgreSQL commit"

    def interrupt(_message):
        raise RuntimeError(interrupted)

    failure(
        lambda: consume(database, bootstrap, topic, group, maximum=1, after_store=interrupt),
        interrupted,
    )
    require(
        status(database)["receipts"] == 1 and status(database)["movements"] == 1,
        "Receipt was not durable",
    )
    require(
        group_offsets(bootstrap, group, topic)[partition] < 0, "Offset moved before acknowledgement"
    )

    replay = cli(group, 1)
    require(replay["replayed"] == 1 and replay["accepted"] == 0, "Restart duplicated the movement")
    require(
        group_offsets(bootstrap, group, topic)[partition] == offset + 1,
        "Restart did not commit the offset",
    )
    positions = [(partition, offset), *publish(producer, topic, initial[1:])]
    base = cli(group, len(initial) - 1)
    require(base["accepted"] == 9 and base["duplicate"] == 2, "Initial stream counters differ")
    partial = next(row for row in reconcile(database) if row["payment_ref"] == "pay-split")
    require(partial["variance_minor"] == -400, "Expected partial settlement variance")

    late = [*demo_events("late"), None, b"{", b"x" * (MAX_LINE_BYTES + 1)]
    positions += publish(producer, topic, late)
    applied = cli(group, len(late))
    require(
        [applied[key] for key in ("accepted", "conflict", "invalid")] == [1, 1, 4],
        "Late stream counters differ",
    )
    final_rows = reconcile(database)
    split = next(row for row in final_rows if row["payment_ref"] == "pay-split")
    require(
        split["variance_minor"] == 0 and split["settlement_totals"] == {"USD": 1000},
        "Late stream balance did not reconcile",
    )
    expected_offsets = {
        part: max(offset for seen, offset in positions if seen == part) + 1
        for part in {p for p, _ in positions}
    }
    require(
        len(expected_offsets) == 2 and group_offsets(bootstrap, group, topic) == expected_offsets,
        "Kafka offsets do not cover both partitions",
    )
    stored = status(database)
    require(
        stored
        == {
            "receipts": 18,
            "movements": 11,
            "deliveries": {"accepted": 11, "duplicate": 2, "conflict": 1, "invalid": 4},
        },
        "Audit counters differ",
    )
    require(cli(group, 1)["processed"] == 0, "Same-group resume reread a committed record")
    replay_all = cli(group + "-rewind", len(positions))
    require(
        replay_all["replayed"] == 18
        and status(database) == stored
        and reconcile(database) == final_rows,
        "Full replay changed the ledger",
    )
    with connect(database) as connection:
        version = connection.execute("SHOW server_version").fetchone()[0]
    return {
        "scope": "single local Kafka broker with two partitions and a disposable PostgreSQL database",
        "postgresql": version,
        "produced": len(positions),
        "next_offsets": expected_offsets,
        "initial_variance_minor": partial["variance_minor"],
        "final_variance_minor": split["variance_minor"],
        "pre_commit_rollback_verified": True,
        "post_commit_interruption_verified": True,
        "same_group_resume_verified": True,
        "full_replay_verified": True,
        **stored,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap", default=os.getenv("FINLEDGER_KAFKA_BOOTSTRAP", "127.0.0.1:55435")
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = json.dumps(verify(local_dsn(), args.bootstrap), indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(result, encoding="utf-8")
    print(result, end="")


if __name__ == "__main__":
    main()
