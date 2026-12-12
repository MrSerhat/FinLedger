"""Verify the actual CLI against a disposable PostgreSQL database."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from finledger.store import connect, local_dsn, scratch_database  # noqa: E402

PROJECT = Path(__file__).resolve().parents[1]


def require(condition, label):
    if not condition:
        raise RuntimeError(label)


def verify(dsn):
    with (
        scratch_database(dsn) as database,
        tempfile.TemporaryDirectory(prefix="finledger-e2e-") as folder,
    ):

        def cli(*args):
            result = subprocess.run(
                [sys.executable, "-m", "finledger", *map(str, args)],
                cwd=PROJECT,
                env={**os.environ, "FINLEDGER_DSN": database},
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            if result.returncode:
                raise RuntimeError(f"FinLedger {args[0]} failed: {result.stderr.strip()}")
            return json.loads(result.stdout)

        with connect(database) as connection:
            server = connection.execute("SHOW server_version").fetchone()[0]
        initial_path, late_path = Path(folder) / "initial.jsonl", Path(folder) / "late.jsonl"
        cli("init")
        cli("generate", initial_path, "--part", "initial")
        cli("generate", late_path, "--part", "late")

        first = cli("load", initial_path)
        require(
            [first[key] for key in ("accepted", "duplicate", "conflict", "invalid")]
            == [10, 2, 0, 0],
            "Initial audit counts did not reconcile",
        )
        before = {row["payment_ref"]: row for row in cli("reconcile")}
        original = cli("audit", first["batch_sha256"])
        require(before["pay-split"]["variance_minor"] == -400, "Partial settlement was lost")

        second = cli("load", late_path)
        require(
            [second[key] for key in ("accepted", "duplicate", "conflict", "invalid")]
            == [1, 0, 1, 1],
            "Late batch did not isolate the conflicting and malformed events",
        )
        after = cli("reconcile")
        status = dict(Counter(row["status"] for row in after))
        expected = {
            "matched",
            "underpaid",
            "overpaid",
            "pending",
            "currency_mismatch",
            "unmatched_settlement",
        }
        require(status == dict.fromkeys(expected, 1), "Unexpected reconciliation statuses")
        split = next(row for row in after if row["payment_ref"] == "pay-split")
        require(
            split["settlement_totals"] == {"USD": 1000} and split["variance_minor"] == 0,
            "Exact cents did not reconcile",
        )
        mismatch = next(row for row in after if row["status"] == "currency_mismatch")
        require(
            mismatch["expected_currency"] == "USD"
            and mismatch["settlement_totals"] == {"EUR": 1350}
            and mismatch["variance_minor"] is None,
            "Currencies were mixed",
        )

        recorded = cli("reconcile", "--recorded-through", original["recorded_at"])
        require(
            recorded == list(before.values()), "Recorded-through query changed historical knowledge"
        )
        effective = cli("reconcile", "--as-of", "2025-01-02T23:59:59Z")
        require(
            len(effective) == 1 and effective[0]["variance_minor"] == -400,
            "Event-time query included a future settlement",
        )

        require(
            cli("load", initial_path) == {**first, "replayed": True},
            "Initial replay was not idempotent",
        )
        require(
            cli("load", late_path) == {**second, "replayed": True}, "Late replay was not idempotent"
        )
        require(cli("reconcile") == after, "Replay altered reconciliation")
        require(cli("audit", first["batch_sha256"]) == original, "Replay altered audit rows")
        late_audit = cli("audit", second["batch_sha256"])
        require(
            [row["reason"] for row in late_audit["deliveries"]]
            == ["new_movement", "event_identity_conflict", "invalid_amount_minor"],
            "Late audit reasons are incomplete",
        )

        return {
            "scope": "Synthetic financial reconciliation via the FinLedger CLI in an isolated local database",
            "postgres_version": server,
            "initial_batch": first,
            "late_batch": second,
            "canonical_movements": first["accepted"] + second["accepted"],
            "status_counts": status,
            "split_before": before["pay-split"]["variance_minor"],
            "split_after": split["variance_minor"],
            "recorded_cutoff_verified": True,
            "event_time_cutoff_verified": True,
            "replay_preserved_audit_and_results": True,
            "late_audit_reasons": [row["reason"] for row in late_audit["deliveries"]],
            "payments": after,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=PROJECT / "artifacts" / "first-run.json")
    args = parser.parse_args()
    report = verify(local_dsn())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(
        f"PASS: {len(report['payments'])} payments, {report['canonical_movements']} movements, "
        f"verified audit and replay. Evidence: {args.output}"
    )


if __name__ == "__main__":
    main()
