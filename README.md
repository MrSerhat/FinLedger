# FinLedger

[![CI](https://github.com/MrSerhat/FinLedger/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MrSerhat/FinLedger/actions/workflows/ci.yml)

FinLedger reconciles booked payments against settlement movements in PostgreSQL. Operators can
review partial, late, duplicate, unmatched and different-currency settlements with an audit trail.

## Review the project

- [Architecture and reconciliation rules](ARCHITECTURE.md)
- [End-to-end result](evidence/first-run.json). Two synthetic JSONL batches produced 11 canonical
  movements and six payment outcomes. A late USD settlement moved the sample variance from
  −400 minor units to zero. File replay preserved balances and audit rows.
- [PostgreSQL tests](tests/test_postgres.py) cover concurrent replay, transaction rollback and
  exact integer amounts. [Local benchmark](evidence/benchmark.json) records three runs using
  1,000 synthetic bookings.
- [Streaming recovery evidence](evidence/stream-first-run.json) covers Kafka offsets, a
  PostgreSQL commit interruption, restart, rewind and late settlement.

| Sample payment | Booked minor units | Settled minor units | Result |
| --- | --- | --- | --- |
| Split payment | USD 1,000 | USD 600 + 400 | Matched after the late settlement |
| Partial payment | GBP 1,200 | GBP 1,100 | Underpaid by 100 minor units |
| Currency mismatch | USD 1,000 | EUR 1,350 | Flagged for review |

The table shows minor units. JSONL and Kafka deliveries share the contract and canonical
PostgreSQL ledger with exact integer amounts for USD, EUR and GBP.

## Start the local pipeline

Use the Python version in `.python-version`, uv 0.13.9 and Docker Compose. Copy
`.env.example` to `.env` and set a long local `FINLEDGER_POSTGRES_PASSWORD`. The database
binds to loopback port 55433 and uses a FinLedger-only named volume. Set `FINLEDGER_DSN` when
connecting to a different local test database.

```sh
uv sync --locked
docker compose --profile postgres up -d --wait
uv run --locked python -m finledger init
uv run --locked python -m finledger generate data/initial.jsonl --part initial
uv run --locked python -m finledger generate data/late.jsonl --part late
uv run --locked python -m finledger load data/initial.jsonl
uv run --locked python -m finledger reconcile
uv run --locked python -m finledger load data/late.jsonl
uv run --locked python -m finledger reconcile
```

Pass the returned batch SHA-256 to `uv run --locked python -m finledger audit SHA256` to inspect
delivery outcomes and reasons. Reloading a byte-identical file returns the original counters
with `replayed: true`. A new file containing the same notices records their duplicate deliveries
without changing balances. The audit stores record fingerprints and reason codes.

Use `reconcile --as-of 2025-01-02T23:59:59Z` for an event-time cutoff. Use
`--recorded-through TIMESTAMP` to limit the report to movements whose ingestion transaction
timestamp is at or before that time. Both cutoffs are inclusive. A late settlement can update a
later report while an earlier ingestion-time cutoff preserves the prior result.

## Test and measure

```sh
uv run --locked python -m pytest -q
uv run --locked python scripts/verify_e2e.py
uv run --locked python -m finledger benchmark --orders 1000 --repeats 3
docker compose --profile postgres stop
```

Set `FINLEDGER_TEST_DSN` to the local dedicated Compose database to include PostgreSQL tests
in pytest. These tests, the verification script and the benchmark create isolated scratch
databases, then drop them. The end-to-end script checks partial, late, duplicate, conflicting
and currency-mismatched records, the audit trail and both view cutoffs. See the
[first-run evidence](evidence/first-run.json) and [architecture](ARCHITECTURE.md).

## Consume Kafka deliveries

Start the opt-in broker and database with `docker compose --profile postgres --profile streaming up -d --wait`.
Run `uv run --locked python scripts/verify_stream.py` to create an isolated topic and database,
publish the synthetic event sequence and verify each recovery boundary. The verifier removes
the scratch topic and database. Stop the development services with
`docker compose --profile postgres --profile streaming stop`.

For an existing local topic, initialize the PostgreSQL schema with `uv run --locked python -m finledger init`.
This command also adds the receipt table to an existing batch database. Publish one contract
event per Kafka message, preferably with its payment reference as key. Then run:

```sh
uv run --locked python -m finledger consume --topic settlement-events --group finledger-local --max-messages 100 --idle-seconds 8
uv run --locked python -m finledger reconcile
```

The broker is loopback-only and defaults to `127.0.0.1:55435`. For a custom Compose port,
set `FINLEDGER_KAFKA_BOOTSTRAP` or pass `--bootstrap`. Reuse the group to resume its acknowledged
offsets. The bounded command exits on the message limit or an idle timeout. Inspect
`finledger.kafka_receipts` for receipt coordinates and `batch_sha256`, then use `audit` to
read the individual delivery outcome. Malformed, oversized and tombstone messages have reason
codes and never change balances.
