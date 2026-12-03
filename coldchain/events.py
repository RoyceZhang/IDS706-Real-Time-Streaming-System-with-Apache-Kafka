"""Telemetry schema and reproducible cold-room simulation."""

import json
import math
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

ZONES = {
    "DOCK-01": ("Receiving", 3.9, 1.6),
    "HOLD-01": ("Storage A", 2.9, 0.8),
    "HOLD-02": ("Storage B", 3.3, 1.1),
    "PACK-01": ("Dispatch", 3.7, 1.4),
}


@dataclass(frozen=True)
class Reading:
    event_id: str
    observed_at: str
    sensor_id: str
    zone: str
    temperature_c: float
    humidity_pct: float
    door_open: bool
    compressor_on: bool

    @classmethod
    def decode(cls, key: bytes, payload: bytes) -> "Reading":
        event = cls(**json.loads(payload))
        if not all(
            isinstance(value, str) and value
            for value in (event.event_id, event.observed_at, event.sensor_id, event.zone)
        ):
            raise ValueError("missing event identity, timestamp, or category")
        observed = datetime.fromisoformat(event.observed_at)
        if observed.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("expected a UTC timestamp")
        if key != event.sensor_id.encode():
            raise ValueError("message key does not match sensor_id")
        if not all(
            type(value) in (int, float) and math.isfinite(value)
            for value in (event.temperature_c, event.humidity_pct)
        ):
            raise ValueError("expected finite numeric telemetry")
        if not 0 <= event.humidity_pct <= 100:
            raise ValueError("humidity outside 0–100%")
        if type(event.door_open) is not bool or type(event.compressor_on) is not bool:
            raise ValueError("expected Boolean door and compressor states")
        return event


class ColdRooms:
    """Four rooms with correlated readings, compressor cycles, and warm-air bursts."""

    def __init__(self, seed: int = 706):
        self.random = random.Random(seed)
        self.tick = 0
        self.temperatures = {sensor: spec[1] for sensor, spec in ZONES.items()}

    def next_batch(self) -> list[Reading]:
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        readings = []
        for index, (sensor, (zone, setpoint, heat_gain)) in enumerate(ZONES.items()):
            door_open = (self.tick + 13 * index) % (61 + 7 * index) in range(20, 25)
            compressor_on = (self.tick + 3 * index) % 18 < 10 and not door_open
            target = setpoint + 2.9 * heat_gain * door_open - 0.35 * compressor_on
            previous = self.temperatures[sensor]
            temperature = previous + 0.28 * (target - previous) + self.random.gauss(0, 0.09)
            self.temperatures[sensor] = temperature
            humidity = 68 + 3 * index + 5 * door_open + self.random.gauss(0, 1.1)
            readings.append(
                Reading(
                    str(uuid4()), now, sensor, zone, round(temperature, 2),
                    round(humidity, 1), door_open, compressor_on,
                )
            )
        self.tick += 1
        return readings
