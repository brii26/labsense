"""Feature drift: 24 hours of window features against the training reference, with Evidently."""

import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from evidently import Report
from evidently.presets import DataDriftPreset
from prometheus_client import CollectorRegistry, Gauge

from src.metrics_push import push
from src.training.train import FEATURES

DRIFT_REGISTRY = CollectorRegistry()
DRIFT_SHARE = Gauge(
    "labsense_drift_share",
    "Share of features that drifted in the last check",
    registry=DRIFT_REGISTRY,
)
DRIFTED_FEATURES = Gauge(
    "labsense_drift_drifted_features",
    "Number of features that drifted in the last check",
    registry=DRIFT_REGISTRY,
)
USABLE_FEATURES = Gauge(
    "labsense_drift_usable_features",
    "Number of usable features evaluated in the last check",
    registry=DRIFT_REGISTRY,
)
CURRENT_ROWS = Gauge(
    "labsense_drift_current_rows",
    "Number of current window rows evaluated in the last drift check",
    registry=DRIFT_REGISTRY,
)


@dataclass
class DriftResult:
    drift_share: float
    is_drifted: bool
    psi: dict[str, float]
    ks_p: dict[str, float]
    drifted: list[str]
    ks_drifted: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    reference_rows: int = 0
    current_rows: int = 0
    thresholds: dict[str, float] = field(default_factory=dict)


def _per_column(snapshot) -> dict[str, float]:
    """Evidently's per-column drift value: the PSI, or the KS p-value."""
    return {
        m["config"]["column"]: float(m["value"])
        for m in snapshot.dict()["metrics"]
        if "column" in m["config"]
    }


def check_feature_drift(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    psi_threshold: float = 0.2,
    ks_alpha: float = 0.05,
    drift_share_threshold: float = 0.3,
    report_dir: Path | None = None,
) -> DriftResult:
    """A feature drifts when its PSI is above `psi_threshold`; the KS p-value is reported beside it.

    KS does not decide: with thousands of windows its p-value is near 0 for every feature.
    The check as a whole drifts when the share of drifted features is above the threshold.
    A feature with fewer than two values on either side is skipped and named in `skipped`.
    """
    usable = [
        f for f in FEATURES if reference_df[f].notna().sum() > 1 and current_df[f].notna().sum() > 1
    ]
    skipped = [f for f in FEATURES if f not in usable]
    if not usable:
        raise ValueError("no feature has data on both sides")
    psi_run = Report([DataDriftPreset(columns=usable, method="psi", threshold=psi_threshold)])
    ks_run = Report([DataDriftPreset(columns=usable, method="ks", threshold=ks_alpha)])
    psi_snap = psi_run.run(current_df[usable], reference_df[usable])
    ks_snap = ks_run.run(current_df[usable], reference_df[usable])
    psi, ks_p = _per_column(psi_snap), _per_column(ks_snap)
    drifted = [f for f in usable if psi[f] > psi_threshold]
    ks_drifted = [f for f in usable if ks_p[f] < ks_alpha]
    share = len(drifted) / len(usable)
    result = DriftResult(
        drift_share=share,
        is_drifted=share > drift_share_threshold,
        psi=psi,
        ks_p=ks_p,
        drifted=drifted,
        ks_drifted=ks_drifted,
        skipped=skipped,
        reference_rows=len(reference_df),
        current_rows=len(current_df),
        thresholds={
            "psi": psi_threshold,
            "ks_alpha": ks_alpha,
            "drift_share": drift_share_threshold,
        },
    )
    DRIFTED_FEATURES.set(len(drifted))
    USABLE_FEATURES.set(len(usable))
    CURRENT_ROWS.set(len(current_df))
    DRIFT_SHARE.set(share)
    push("drift-check", registry=DRIFT_REGISTRY)
    if report_dir is not None:
        save_report(result, report_dir)
    return result


def save_report(result: DriftResult, report_dir: Path) -> Path:
    """One JSON file per run: the share, the per-feature PSI and KS p-value, and the thresholds."""
    report_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = report_dir / f"drift-{stamp}.json"
    path.write_text(json.dumps(asdict(result), indent=2, sort_keys=True) + "\n")
    return path
