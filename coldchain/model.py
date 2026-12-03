"""Online one-sided anomaly score based on past readings per sensor."""

from dataclasses import dataclass
from math import sqrt

EXCURSION_C = 5.0
ALPHA = 0.18
WARMUP = 8
SCORE_LIMIT = 3.0
MIN_RISE_C = 1.5
SCALE_FLOOR_C = 0.45


@dataclass(frozen=True)
class Baseline:
    samples: int
    mean: float
    variance: float


def score_reading(
    temperature: float, previous: Baseline | None,
) -> tuple[float | None, bool, Baseline]:
    """Score against the pre-event baseline, then learn from ordinary readings."""
    if previous is None:
        return None, False, Baseline(1, temperature, 0.0)

    difference = temperature - previous.mean
    score = None
    if previous.samples >= WARMUP:
        score = difference / max(sqrt(previous.variance), SCALE_FLOOR_C)
        if score >= SCORE_LIMIT and difference >= MIN_RISE_C:
            return score, True, previous

    baseline = Baseline(
        previous.samples + 1,
        previous.mean + ALPHA * difference,
        (1 - ALPHA) * (previous.variance + ALPHA * difference**2),
    )
    return score, False, baseline
