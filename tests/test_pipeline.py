import json
import tempfile
import unittest
from contextlib import closing
from dataclasses import asdict, replace
from pathlib import Path

from coldchain.events import ColdRooms, Reading, ZONES
from coldchain.model import WARMUP
from coldchain.store import analyze_reading, connect, initialize, save_reading


class PipelineTest(unittest.TestCase):
    def test_generator_schema_and_temperature_bursts(self):
        source = ColdRooms()
        readings = [reading for _ in range(90) for reading in source.next_batch()]
        self.assertEqual(len(readings), len({r.event_id for r in readings}))
        self.assertEqual(set(ZONES), {r.sensor_id for r in readings})
        self.assertTrue(any(r.door_open and r.temperature_c > 5 for r in readings))
        for reading in readings:
            self.assertEqual(
                Reading.decode(reading.sensor_id.encode(), json.dumps(asdict(reading)).encode()),
                reading,
            )
        with self.assertRaises(ValueError):
            Reading.decode(b"other-sensor", json.dumps(asdict(readings[0])).encode())

    def test_replay_and_sequential_state_after_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stream.sqlite3"
            initialize(path)
            first, second, *_ = ColdRooms().next_batch()
            with closing(connect(path)) as db:
                for i in range(WARMUP):
                    event = replace(first, event_id=f"warmup-{i}", temperature_c=3.0)
                    save_reading(db, event)
                    analyze_reading(db, event)
                    save_reading(db, event)
                    analyze_reading(db, event)

            with closing(connect(path)) as db:
                spike = replace(first, event_id="spike", temperature_c=6.5)
                analyze_reading(db, spike)
                analyze_reading(db, spike)
                analyze_reading(db, second)
                self.assertEqual((WARMUP,), db.execute("SELECT count(*) FROM telemetry").fetchone())
                self.assertEqual(
                    (1, 3.0, 1),
                    db.execute(
                        "SELECT excursion, baseline_c, anomaly FROM analysis WHERE event_id='spike'"
                    ).fetchone(),
                )
                self.assertEqual(
                    (WARMUP, 3.0),
                    db.execute(
                        "SELECT samples, mean FROM sensor_baseline WHERE sensor_id=?",
                        (first.sensor_id,),
                    ).fetchone(),
                )
                self.assertEqual(
                    (None, 0),
                    db.execute(
                        "SELECT warming_score, anomaly FROM analysis WHERE event_id=?",
                        (second.event_id,),
                    ).fetchone(),
                )
