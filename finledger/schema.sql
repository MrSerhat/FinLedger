CREATE SCHEMA IF NOT EXISTS finledger;

CREATE TABLE IF NOT EXISTS finledger.batches (
    sha256 text PRIMARY KEY CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    bytes bigint NOT NULL CHECK (bytes >= 0),
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp()
);

CREATE TABLE IF NOT EXISTS finledger.movements (
    kind text NOT NULL CHECK (kind IN ('booking', 'settlement')),
    movement_id text NOT NULL,
    payment_ref text NOT NULL,
    currency text NOT NULL CHECK (currency IN ('USD', 'EUR', 'GBP')),
    amount_minor bigint NOT NULL CHECK (amount_minor BETWEEN 1 AND 1000000000000),
    occurred_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    first_batch_sha256 text NOT NULL REFERENCES finledger.batches (sha256),
    first_line bigint NOT NULL CHECK (first_line > 0),
    PRIMARY KEY (kind, movement_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_booking_per_payment
    ON finledger.movements (payment_ref) WHERE kind = 'booking';

CREATE INDEX IF NOT EXISTS movements_by_payment
    ON finledger.movements (payment_ref, occurred_at);

CREATE TABLE IF NOT EXISTS finledger.event_keys (
    event_id text PRIMARY KEY,
    kind text NOT NULL,
    movement_id text NOT NULL,
    FOREIGN KEY (kind, movement_id) REFERENCES finledger.movements (kind, movement_id)
);

CREATE TABLE IF NOT EXISTS finledger.deliveries (
    batch_sha256 text NOT NULL REFERENCES finledger.batches (sha256),
    line_number bigint NOT NULL CHECK (line_number > 0),
    body_sha256 text NOT NULL CHECK (body_sha256 ~ '^[0-9a-f]{64}$'),
    event_id text,
    outcome text NOT NULL CHECK (outcome IN ('accepted', 'duplicate', 'conflict', 'invalid')),
    reason text NOT NULL,
    PRIMARY KEY (batch_sha256, line_number)
);

CREATE TABLE IF NOT EXISTS finledger.kafka_receipts (
    topic_id text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    record_offset bigint NOT NULL CHECK (record_offset >= 0),
    payload_sha256 text NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    batch_sha256 text UNIQUE NOT NULL REFERENCES finledger.batches (sha256),
    PRIMARY KEY (topic_id, partition_id, record_offset)
);
