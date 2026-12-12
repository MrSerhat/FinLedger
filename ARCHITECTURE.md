# FinLedger architecture

## Requirements

An operator needs to identify booked payments with missing, partial, excessive, unmatched or
different-currency settlements. The operator must trace imported notices to a batch, inspect
conflicts and rerun reconciliations after late arrivals. A committed import makes its movements
and audit rows visible together. A repeated delivery must preserve the previously accepted balance.

## Flow

```mermaid
flowchart LR
    A[Synthetic booking and settlement JSONL] --> B[Validated file snapshot and SHA-256]
    B --> C[PostgreSQL import transaction]
    C --> D[Canonical movements and event identities]
    C --> E[Delivery outcomes and fingerprints]
    D --> F[SQL reconciliation with time cutoffs]
    F --> G[Per-payment status and exact amounts]
    E --> H[Batch audit]
```

```mermaid
erDiagram
    BATCH ||--o{ DELIVERY : records
    BATCH ||--o{ MOVEMENT : first_accepts
    MOVEMENT ||--|{ EVENT_KEY : identified_by
```

| Relation | Grain | Rule |
| --- | --- | --- |
| `finledger.batches` | One row per source file digest | A byte-identical replay returns prior results. |
| `finledger.movements` | One row per movement ID inside each event kind | A payment can have one booking and multiple distinct settlements. |
| `finledger.event_keys` | One row per accepted delivery identity | A new transport ID for the same movement can alias its existing canonical row. |
| `finledger.deliveries` | One row per nonblank source line per batch | Retain the fingerprint, outcome, reason and valid event identity. |

A duplicate transport or movement ID with changed contents receives a conflict outcome. Repeated
notices for one settlement and two distinct settlements are distinguishable. Reconciliation sums
canonical settlements by payment reference and currency before comparing to the booking. Mixed
currency payments carry a currency-mismatch status and a null variance. A settlement can arrive
before its booking. The report can bound effective time and recorded transaction time independently.

## Decisions

| Choice | Alternatives and consequence |
| --- | --- |
| Start with JSONL batch ingestion into PostgreSQL | A broker would add lower-latency delivery and require an atomic offset strategy. Stable business and transport identities let a later adapter use the same core. |
| Store integer minor units and use PostgreSQL exact aggregation | Floating-point input is rejected. Fixed supported currencies simplify minor units and rule out implicit exchange. |
| Serialize imports with a transaction advisory lock and enforce constraints | Higher throughput could use partition-specific coordination. One writer boundary preserves conflict and alias classification for the local workload. |
| Quarantine individual contract errors in the delivery audit | A rejected individual event does not change canonical balances. An interrupted transaction or oversized source rolls back the complete provisional batch. |

[PostgreSQL numeric types](https://www.postgresql.org/docs/16/datatype-numeric.html) ·
[PostgreSQL explicit locking](https://www.postgresql.org/docs/16/explicit-locking.html)

## Capacity, security and failure

The first slice supports files up to 32 MiB and lines up to 16 KiB. The local host has a separate
loopback-only PostgreSQL service. Use synthetic identifiers in committed evidence and keep
credentials and raw data in ignored local files. A production deployment needs separate
identities, retention policy, encryption, and measured throughput and recovery objectives.

Each commit includes batch metadata, all canonical movements, transport identities and delivery
outcomes. The test suite injects a pre-commit failure, verifies empty state and retries the
original file. It also sends the same batch concurrently from two transactions. The local
measurement uses a scratch database and records load, reconciliation and replay separately.

The design covers positive bookings and settlement movements in USD, EUR and GBP. Streaming,
integration with external finance feeds, automated exchange-rate application and refund workflows
are outside the first slice.
