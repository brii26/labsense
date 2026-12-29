"""Retrain gate: retrain only on drift and after the gap; promote only on a clear F1 gain."""

from datetime import datetime, timedelta

from src.drift.detector import DriftResult
from src.training.promote import MIN_CANARY_F1, MIN_CANARY_RECALL, canary_f1, canary_recall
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


def evaluate_and_promote(
    challenger_version: int,
    min_f1_delta: float = 0.02,
    min_f1: float = MIN_CANARY_F1,
    min_recall: float = MIN_CANARY_RECALL,
) -> tuple[bool, str]:
    """Promote the challenger only when it clears safety floors and beats production by delta."""
    challenger = canary_f1(challenger_version)
    recall = canary_recall(challenger_version)
    if challenger < min_f1 or recall < min_recall:
        return False, (
            f"version {challenger_version} refused: canary F1 {challenger:.4f} (min {min_f1:.2f}) "
            f"or recall {recall:.4f} (min {min_recall:.2f}) below safety floor"
        )
    current = stages()["production"]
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
