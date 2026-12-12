"""Measure real PostgreSQL imports and reconciliation in disposable databases."""

import platform
import statistics
import tempfile
import time
from pathlib import Path

from finledger.store import connect, initialize, load, reconcile, scratch_database
from finledger.synthetic import volume_events, write_events


def benchmark(dsn, orders, repeats, seed):
    if not 1 <= orders <= 20000 or not 1 <= repeats <= 10:
        raise ValueError("Choose 1–20,000 orders and 1–10 repetitions")
    runs = {"load": [], "reconcile": [], "replay": []}
    with tempfile.TemporaryDirectory(prefix="finledger-bench-") as directory:
        path = Path(directory) / "orders.jsonl"
        records = write_events(path, volume_events(orders, seed))
        with connect(dsn) as connection:
            postgres_version = connection.execute("SHOW server_version").fetchone()[0]
        for _ in range(repeats):
            with scratch_database(dsn) as database:
                initialize(database)
                started = time.perf_counter()
                result = load(database, path)
                runs["load"].append(time.perf_counter() - started)
                started = time.perf_counter()
                report = reconcile(database)
                runs["reconcile"].append(time.perf_counter() - started)
                started = time.perf_counter()
                replay = load(database, path)
                runs["replay"].append(time.perf_counter() - started)
                if (
                    len(report) != orders
                    or any(row["status"] != "matched" for row in report)
                    or result["accepted"] != orders * 2
                    or replay != {**result, "replayed": True}
                ):
                    raise RuntimeError("Benchmark correctness check failed")
    return {
        "scope": "Local PostgreSQL file import, report and identical-file replay; setup excluded",
        "platform": platform.platform(),
        "postgres_version": postgres_version,
        "seed": seed,
        "orders": orders,
        "records": records,
        "batch": result,
        "seconds": {
            name: {
                "runs": [round(t, 6) for t in samples],
                "median": round(statistics.median(samples), 6),
            }
            for name, samples in runs.items()
        },
    }
