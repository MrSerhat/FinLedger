"""Run the FinLedger reconciliation pipeline."""

import argparse
import json
import os
import sys
from pathlib import Path

from finledger.contract import timestamp
from finledger.synthetic import demo_events, write_events


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="Write the deterministic synthetic scenario")
    generate.add_argument("path", type=Path)
    generate.add_argument("--part", choices=("all", "initial", "late"), default="all")
    commands.add_parser("init", help="Initialize the PostgreSQL schema")
    load = commands.add_parser("load", help="Atomically import a JSONL batch")
    load.add_argument("path", type=Path)
    stream = commands.add_parser("consume", help="Apply a bounded set of local Kafka messages")
    stream.add_argument("--topic", required=True)
    stream.add_argument("--group", required=True)
    stream.add_argument(
        "--bootstrap", default=os.getenv("FINLEDGER_KAFKA_BOOTSTRAP", "127.0.0.1:55435")
    )
    stream.add_argument("--max-messages", type=int, default=100)
    stream.add_argument("--idle-seconds", type=int, default=8)
    report = commands.add_parser("reconcile", help="Report settlement status per payment")
    report.add_argument("--as-of", type=timestamp, help="Event-time cutoff with a time zone")
    report.add_argument(
        "--recorded-through", type=timestamp, help="Ingestion-time cutoff with a time zone"
    )
    audit = commands.add_parser("audit", help="Inspect outcomes and reasons for an imported batch")
    audit.add_argument("sha256")
    audit.add_argument("--limit", type=int, default=50)
    bench = commands.add_parser("benchmark", help="Measure a disposable local PostgreSQL pipeline")
    bench.add_argument("--orders", type=int, default=1000)
    bench.add_argument("--repeats", type=int, default=3)
    bench.add_argument("--seed", type=int, default=74)
    bench.add_argument("--output", type=Path, default=Path("artifacts/benchmark.json"))
    return parser.parse_args()


def main():
    args = parse_args()
    if args.command == "generate":
        try:
            result = {
                "records": write_events(args.path, demo_events(args.part)),
                "file": str(args.path),
            }
        except OSError as error:
            print(f"Error: {error}", file=sys.stderr)
            return 1
        print(json.dumps(result))
        return 0

    import psycopg

    from finledger.benchmark import benchmark
    from finledger.store import audit, initialize, load, local_dsn, reconcile

    try:
        dsn = local_dsn()
        match args.command:
            case "init":
                initialize(dsn)
                result = {"schema": "finledger", "initialized": True}
            case "load":
                result = load(dsn, args.path)
            case "consume":
                from finledger.stream import consume

                result = consume(
                    dsn,
                    args.bootstrap,
                    args.topic,
                    args.group,
                    maximum=args.max_messages,
                    idle_seconds=args.idle_seconds,
                )
            case "reconcile":
                result = reconcile(dsn, as_of=args.as_of, recorded_through=args.recorded_through)
            case "audit":
                if not 1 <= args.limit <= 1000:
                    raise ValueError("Choose an audit limit from 1 through 1000")
                result = audit(dsn, args.sha256, args.limit)
            case "benchmark":
                result = benchmark(dsn, args.orders, args.repeats, args.seed)
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, default=str, indent=2))
    except psycopg.Error as error:
        print(
            f"PostgreSQL error: {type(error).__name__} ({error.sqlstate or 'connection'})",
            file=sys.stderr,
        )
        return 1
    except (OSError, RuntimeError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
