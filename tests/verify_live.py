"""Verify sustained intake and persisted results against a running demo database."""

import argparse
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path


def snapshot(database: Path):
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db, db:
        db.execute("BEGIN")
        raw, latest = db.execute(
            "SELECT count(*), max(observed_at) FROM telemetry"
        ).fetchone()
        processed, excursions, anomalies = db.execute(
            "SELECT count(*), coalesce(sum(excursion), 0), coalesce(sum(anomaly), 0) FROM analysis"
        ).fetchone()
    return raw, processed, excursions, anomalies, latest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    before = snapshot(args.db)
    if before[0] == 0 or before[1] == 0:
        raise SystemExit("Open the dashboard and wait for both consumers to start.")
    print(f"At start: {before[0]} raw rows, {before[1]} processed rows", flush=True)
    for minute in range(1, 6):
        time.sleep(60)
        current = snapshot(args.db)
        latest = datetime.fromisoformat(current[4])
        age = (datetime.now(timezone.utc) - latest).total_seconds()
        if current[0] <= before[0] or current[1] <= before[1] or age > 5:
            raise SystemExit(f"Both consumers must be growing at minute {minute}: {current}")
        print(
            f"{minute} min: {current[0]} raw, {current[1]} processed, "
            f"{current[2]} excursions, {current[3]} anomalies, latest {age:.2f}s old",
            flush=True,
        )
        before = current
    if not current[2] or not current[3]:
        raise SystemExit("Expected both excursion and anomaly outputs.")
