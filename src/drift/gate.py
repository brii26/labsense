"""Retrain gate: retrain only on drift and after the gap; promote only on a clear F1 gain."""

from datetime import datetime, timedelta

from src.drift.detector import DriftResult
from src.training.promote import canary_f1
from src.training.registry import promote, stages


def should_retrain(
    drift_result: DriftResult,
    last_retrain_ts: datetime | None,
    now_ts: datetime,
    cooldown_hours: float = 4.0,
) -> tuple[bool, str]:
    """Retrain when the check says drift and the last retrain is at least `cooldown_hours` back.

    The times are data times (the end of the checked readings), not the wall clock.
    """
    if not drift_result.is_drifted:
        share = drift_result.drift_share
        return False, f"no retrain: drift share {share:.2f} is not above the threshold"
    if last_retrain_ts is not None and now_ts - last_retrain_ts < timedelta(hours=cooldown_hours):
        return False, f"no retrain: the last one was less than {cooldown_hours} hours ago"
    return True, f"retrain: drift share {drift_result.drift_share:.2f} is above the threshold"


def evaluate_and_promote(challenger_version: int, min_f1_delta: float = 0.02) -> tuple[bool, str]:
    """Promote the challenger only when its canary F1 beats production by `min_f1_delta`."""
    current = stages()["production"]
    challenger = canary_f1(challenger_version)
    if current is None:
        promote(challenger_version)
        return True, f"version {challenger_version} promoted: nothing was in production"
    bar = canary_f1(current) + min_f1_delta
    if challenger < bar:
        return False, (
            f"version {challenger_version} refused: canary F1 {challenger:.4f} is below "
            f"{bar:.4f} (production {bar - min_f1_delta:.4f} + {min_f1_delta})"
        )
    promote(challenger_version)
    return True, f"version {challenger_version} promoted: canary F1 {challenger:.4f} >= {bar:.4f}"
