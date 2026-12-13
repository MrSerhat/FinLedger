"""Atomic import, delivery audit and point-in-time reconciliation in PostgreSQL."""

import hashlib
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from finledger.contract import Event, parse_event

HERE = Path(__file__).parent
LOCK_KEY = 6_034_108_201
MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_LINE_BYTES = 16 * 1024
MOVEMENT_COLUMNS = "m.kind, m.movement_id, m.payment_ref, m.currency, m.amount_minor, m.occurred_at"


def connect(dsn, **kwargs):
    return psycopg.connect(dsn, connect_timeout=8, **kwargs)


def local_dsn():
    if dsn := os.getenv("FINLEDGER_DSN"):
        return dsn
    path = HERE.parent / ".env"
    if path.is_file():
        settings = {
            key: value
            for line in path.read_text(encoding="utf-8-sig").splitlines()
            if line.strip() and not line.lstrip().startswith("#") and "=" in line
            for key, value in [line.split("=", 1)]
        }
        if password := settings.get("FINLEDGER_POSTGRES_PASSWORD"):
            return make_conninfo(
                host="127.0.0.1",
                port=settings.get("FINLEDGER_POSTGRES_PORT", "55433"),
                dbname="finledger",
                user="finledger",
                password=password,
            )
    raise ValueError("Set FINLEDGER_DSN or configure the FinLedger .env file")


def initialize(dsn):
    with connect(dsn) as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
        connection.execute((HERE / "schema.sql").read_text(encoding="utf-8"))


def classify(connection, event: Event, digest, line):
    linked = connection.execute(
        f"""
        SELECT {MOVEMENT_COLUMNS}
        FROM finledger.event_keys AS e
        JOIN finledger.movements AS m USING (kind, movement_id)
        WHERE e.event_id = %s
        """,
        (event.event_id,),
    ).fetchone()
    if linked is not None:
        return (
            ("duplicate", "event_replay")
            if linked == event.movement
            else ("conflict", "event_identity_conflict")
        )
    existing = connection.execute(
        f"SELECT {MOVEMENT_COLUMNS} FROM finledger.movements AS m WHERE kind=%s AND movement_id=%s",
        (event.kind, event.movement_id),
    ).fetchone()
    if existing is not None and existing != event.movement:
        return "conflict", "movement_identity_conflict"
    if existing is None:
        inserted = connection.execute(
            """
            INSERT INTO finledger.movements
                (kind,movement_id,payment_ref,currency,amount_minor,occurred_at,
                 first_batch_sha256,first_line)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT DO NOTHING RETURNING 1
            """,
            (*event.movement, digest, line),
        ).fetchone()
        if inserted is None:
            return "conflict", "booking_already_exists"
    connection.execute(
        "INSERT INTO finledger.event_keys(event_id,kind,movement_id) VALUES (%s,%s,%s)",
        (event.event_id, event.kind, event.movement_id),
    )
    return ("accepted", "new_movement") if existing is None else ("duplicate", "movement_replay")


def batch_result(connection, digest, replayed):
    outcomes = dict(
        connection.execute(
            "SELECT outcome, count(*) FROM finledger.deliveries WHERE batch_sha256=%s GROUP BY outcome",
            (digest,),
        ).fetchall()
    )
    return {
        "batch_sha256": digest,
        "replayed": replayed,
        **{
            outcome: outcomes.get(outcome, 0)
            for outcome in ("accepted", "duplicate", "conflict", "invalid")
        },
    }


def append_delivery(connection, checksum, line, raw, *, invalid_reason=None):
    event_id, outcome, reason = None, "invalid", invalid_reason
    if reason is None:
        try:
            event = parse_event(raw)
        except ValueError as error:
            reason = str(error)
        else:
            event_id = event.event_id
            outcome, reason = classify(connection, event, checksum, line)
    connection.execute(
        """
        INSERT INTO finledger.deliveries
            (batch_sha256,line_number,body_sha256,event_id,outcome,reason)
        VALUES (%s,%s,%s,%s,%s,%s)
        """,
        (checksum, line, hashlib.sha256(raw).hexdigest(), event_id, outcome, reason),
    )
    return outcome


def load(dsn, path: Path, *, inject_failure=False) -> dict:
    with path.open("rb") as source, tempfile.TemporaryFile("w+b") as snapshot:
        digest = hashlib.sha256()
        size = 0
        while chunk := source.read(128 * 1024):
            size += len(chunk)
            if size > MAX_FILE_BYTES:
                raise ValueError(f"Source exceeds the {MAX_FILE_BYTES:,}-byte batch limit")
            digest.update(chunk)
            snapshot.write(chunk)
        checksum = digest.hexdigest()
        snapshot.seek(0)
        with connect(dsn) as connection:
            connection.execute("SET LOCAL statement_timeout = '120s'")
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
            inserted = connection.execute(
                "INSERT INTO finledger.batches(sha256,bytes) VALUES (%s,%s) "
                "ON CONFLICT DO NOTHING RETURNING 1",
                (checksum, size),
            ).fetchone()
            if not inserted:
                return batch_result(connection, checksum, True)
            for line, raw in enumerate(iter(lambda: snapshot.readline(MAX_LINE_BYTES + 1), b""), 1):
                if len(raw) > MAX_LINE_BYTES:
                    raise ValueError(
                        f"Line {line} exceeds the {MAX_LINE_BYTES:,}-byte record limit"
                    )
                raw = raw.rstrip(b"\r\n")
                if not raw.strip():
                    continue
                append_delivery(connection, checksum, line, raw)
            if inject_failure:
                raise RuntimeError("Injected failure before commit")
            return batch_result(connection, checksum, False)


def reconcile(dsn, *, as_of=None, recorded_through=None):
    with connect(dsn, row_factory=dict_row) as connection:
        connection.read_only = True
        records = connection.execute(
            (HERE / "reconcile.sql").read_text(encoding="utf-8"),
            {"as_of": as_of, "recorded_through": recorded_through},
        ).fetchall()
    for record in records:
        for field in ("settled_in_expected_minor", "variance_minor"):
            if record[field] is not None:
                record[field] = int(record[field])
    return records


def audit(dsn, checksum, limit=50):
    with connect(dsn, row_factory=dict_row) as connection:
        connection.read_only = True
        batch = connection.execute(
            "SELECT * FROM finledger.batches WHERE sha256=%s", (checksum,)
        ).fetchone()
        if batch is None:
            raise ValueError("Batch SHA-256 was not found")
        batch["deliveries"] = connection.execute(
            """
            SELECT line_number,body_sha256,event_id,outcome,reason
            FROM finledger.deliveries WHERE batch_sha256=%s ORDER BY line_number LIMIT %s
            """,
            (checksum, limit),
        ).fetchall()
        return batch


@contextmanager
def scratch_database(dsn):
    name = "finledger_test_" + uuid4().hex
    with connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            yield make_conninfo(dsn, dbname=name)
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))
