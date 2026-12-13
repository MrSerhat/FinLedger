"""Reconcile Kafka deliveries with a durable PostgreSQL receipt before acknowledging."""

import hashlib
import json
import re
from collections import Counter
from time import monotonic

from confluent_kafka import Consumer, KafkaException, TopicCollection
from confluent_kafka.admin import AdminClient

from finledger.store import LOCK_KEY, MAX_LINE_BYTES, append_delivery, connect


def store_message(dsn, topic_id, topic, partition, offset, value, *, inject_failure=False):
    key = (topic_id, partition, offset)
    checksum = hashlib.sha256(b"finledger-kafka-v1\0" + json.dumps(key).encode()).hexdigest()
    payload = hashlib.sha256()
    payload.update(b"\x00" if value is None else b"\x01")
    raw = b"" if value is None else value
    payload.update(raw)
    fingerprint = payload.hexdigest()
    with connect(dsn) as connection:
        connection.execute("SET LOCAL statement_timeout = '30s'")
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
        previous = connection.execute(
            """
            SELECT r.payload_sha256, d.outcome FROM finledger.kafka_receipts AS r
            JOIN finledger.deliveries AS d USING (batch_sha256)
            WHERE r.topic_id=%s AND r.partition_id=%s AND r.record_offset=%s
            """,
            key,
        ).fetchone()
        if previous:
            if previous[0] != fingerprint:
                raise ValueError("Kafka receipt payload differs from the recorded delivery")
            return previous[1], True
        connection.execute(
            "INSERT INTO finledger.batches(sha256,bytes) VALUES (%s,%s)", (checksum, len(raw))
        )
        reason = None
        if value is None:
            reason = "kafka_tombstone"
        elif len(raw) > MAX_LINE_BYTES:
            reason = "record_too_large"
        outcome = append_delivery(connection, checksum, 1, raw, invalid_reason=reason)
        connection.execute(
            """
            INSERT INTO finledger.kafka_receipts
                (topic_id, topic, partition_id, record_offset, payload_sha256, batch_sha256)
            VALUES (%s,%s,%s,%s,%s,%s)
            """,
            (topic_id, topic, partition, offset, fingerprint, checksum),
        )
        if inject_failure:
            raise RuntimeError("Injected streaming failure before PostgreSQL commit")
    return outcome, False


def topic_identity(bootstrap, topic):
    client = AdminClient({"bootstrap.servers": bootstrap, "socket.timeout.ms": 10000})
    description = client.describe_topics(TopicCollection([topic]), request_timeout=12)[topic]
    topic_id = description.result(timeout=15).topic_id
    if topic_id is None or not (
        topic_id.get_most_significant_bits() or topic_id.get_least_significant_bits()
    ):
        raise ValueError("The broker did not supply a Kafka topic ID")
    return str(topic_id)


def consume(dsn, bootstrap, topic, group, *, maximum=100, idle_seconds=8, after_store=None):
    match = re.fullmatch(r"(?:127\.0\.0\.1|localhost):([0-9]{1,5})", bootstrap)
    if match is None or not 1 <= int(match[1]) <= 65535:
        raise ValueError("Kafka bootstrap must be a loopback host and port")
    if not 1 <= maximum <= 10000 or not 1 <= idle_seconds <= 120:
        raise ValueError("Choose 1 to 10000 messages and 1 to 120 idle seconds")
    if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", name) for name in (topic, group)):
        raise ValueError("Invalid topic or consumer group name")
    counts = Counter()
    positions = {}
    try:
        topic_id = topic_identity(bootstrap, topic)
        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": group,
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "allow.auto.create.topics": False,
                "auto.offset.reset": "earliest",
                "isolation.level": "read_committed",
            }
        )
        try:
            consumer.subscribe([topic])
            deadline = monotonic() + idle_seconds
            for _ in range(maximum):
                while (remaining := deadline - monotonic()) > 0:
                    message = consumer.poll(min(remaining, 1))
                    if message is not None:
                        break
                else:
                    break
                if message.error():
                    raise KafkaException(message.error())
                partition, offset = message.partition(), message.offset()
                outcome, replayed = store_message(
                    dsn, topic_id, message.topic(), partition, offset, message.value()
                )
                if after_store is not None:
                    after_store(message)
                committed = consumer.commit(message=message, asynchronous=False)
                if (
                    len(committed) != 1
                    or committed[0].error is not None
                    or committed[0].offset != offset + 1
                ):
                    raise RuntimeError("Kafka did not acknowledge the next offset")
                counts["replayed" if replayed else outcome] += 1
                positions[partition] = offset + 1
                deadline = monotonic() + idle_seconds
        finally:
            consumer.close()
    except KafkaException as error:
        raise RuntimeError(f"Kafka operation failed: {error.args[0].name()}") from error
    return {
        "topic": topic,
        "topic_id": topic_id,
        "processed": counts.total(),
        **{
            name: counts[name]
            for name in ("accepted", "duplicate", "conflict", "invalid", "replayed")
        },
        "next_offsets": positions,
    }
