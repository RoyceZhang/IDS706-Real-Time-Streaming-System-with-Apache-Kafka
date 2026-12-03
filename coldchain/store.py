"""SQLite tables shared by the two Kafka consumers and the dashboard."""

import sqlite3
from contextlib import closing
from dataclasses import astuple
from pathlib import Path

from .events import Reading
from .model import EXCURSION_C, Baseline, score_reading

SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS telemetry (
    event_id TEXT PRIMARY KEY,
    observed_at TEXT NOT NULL,
    sensor_id TEXT NOT NULL,
    zone TEXT NOT NULL,
    temperature_c REAL NOT NULL,
    humidity_pct REAL NOT NULL,
    door_open INTEGER NOT NULL CHECK (door_open IN (0, 1)),
    compressor_on INTEGER NOT NULL CHECK (compressor_on IN (0, 1))
);
CREATE INDEX IF NOT EXISTS telemetry_time ON telemetry(observed_at);

CREATE TABLE IF NOT EXISTS analysis (
    event_id TEXT PRIMARY KEY,
    observed_at TEXT NOT NULL,
    sensor_id TEXT NOT NULL,
    zone TEXT NOT NULL,
    temperature_c REAL NOT NULL,
    excursion INTEGER NOT NULL CHECK (excursion IN (0, 1)),
    baseline_c REAL,
    warming_score REAL,
    anomaly INTEGER NOT NULL CHECK (anomaly IN (0, 1))
);
CREATE INDEX IF NOT EXISTS analysis_time ON analysis(observed_at);

CREATE TABLE IF NOT EXISTS sensor_baseline (
    sensor_id TEXT PRIMARY KEY,
    samples INTEGER NOT NULL,
    mean REAL NOT NULL,
    variance REAL NOT NULL
);
"""


def connect(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path, timeout=10)


def initialize(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(connect(path)) as db:
        db.executescript(SCHEMA)


def save_reading(db: sqlite3.Connection, event: Reading) -> None:
    with db:
        db.execute(
            "INSERT INTO telemetry VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(event_id) DO NOTHING",
            astuple(event),
        )


def analyze_reading(db: sqlite3.Connection, event: Reading) -> None:
    # The write lock protects the read-update sequence across consumer rebalances.
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM analysis WHERE event_id = ?", (event.event_id,)).fetchone():
            return
        row = db.execute(
            "SELECT samples, mean, variance FROM sensor_baseline WHERE sensor_id = ?",
            (event.sensor_id,),
        ).fetchone()
        previous = Baseline(*row) if row else None
        score, anomaly, next_state = score_reading(event.temperature_c, previous)
        db.execute(
            "INSERT INTO analysis VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                event.event_id, event.observed_at, event.sensor_id, event.zone,
                event.temperature_c, event.temperature_c > EXCURSION_C,
                previous.mean if previous else None, score, anomaly,
            ),
        )
        db.execute(
            """
            INSERT INTO sensor_baseline VALUES (?, ?, ?, ?)
            ON CONFLICT(sensor_id) DO UPDATE SET
                samples=excluded.samples, mean=excluded.mean, variance=excluded.variance
            """,
            (event.sensor_id, *astuple(next_state)),
        )
