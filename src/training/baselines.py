"""Comparison baselines (rule-based and Isolation Forest) evaluated alongside XGBoost."""

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score, precision_score, recall_score

from src.training.train import MODEL_FEATURES
from src.training.tune import FIRST, fit


class RuleBaseline:
    """Simple threshold baseline: flags a window when |temp_diff_nb - median| > z * robust_sigma."""

    def __init__(self, z_threshold: float = 3.0):
        self.z_threshold = z_threshold
        self.median_ = 0.0
        self.sigma_ = 1.0

    def fit(self, table: pd.DataFrame) -> "RuleBaseline":
        clean = table[table["label"] == 0] if "label" in table.columns else table
        vals = clean["temp_diff_nb"].dropna()
        if vals.empty:
            return self
        self.median_ = float(vals.median())
        mad = float((vals - self.median_).abs().median())
        std = float(vals.std()) if len(vals) > 1 else 0.0
        self.sigma_ = max(1.4826 * mad, std, 1e-6)
        return self

    def predict(self, table: pd.DataFrame) -> np.ndarray:
        diff = (table["temp_diff_nb"] - self.median_).abs().fillna(0.0)
        return (diff > self.z_threshold * self.sigma_).to_numpy(dtype=int)


class IsolationForestBaseline:
    """Unsupervised anomaly baseline over `MODEL_FEATURES`."""

    def __init__(self, contamination: float = 0.05, random_state: int = 0):
        self.contamination = contamination
        self.random_state = random_state
        self.medians_: pd.Series | None = None
        self.model_ = IsolationForest(
            contamination=contamination, random_state=random_state, n_estimators=100
        )

    def _matrix(self, table: pd.DataFrame) -> pd.DataFrame:
        x = table[MODEL_FEATURES].apply(pd.to_numeric, errors="coerce")
        return x.fillna(self.medians_).fillna(0.0)

    def fit(self, table: pd.DataFrame) -> "IsolationForestBaseline":
        x = table[MODEL_FEATURES].apply(pd.to_numeric, errors="coerce")
        self.medians_ = x.median().fillna(0.0)
        self.model_.fit(self._matrix(table))
        return self

    def predict(self, table: pd.DataFrame) -> np.ndarray:
        return (self.model_.predict(self._matrix(table)) == -1).astype(int)


def evaluate_predictions(y_true: pd.Series | np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    y = np.asarray(y_true, dtype=int)
    p = np.asarray(y_pred, dtype=int)
    return {
        "f1": round(float(f1_score(y, p, zero_division=0)), 4),
        "precision": round(float(precision_score(y, p, zero_division=0)), 4),
        "recall": round(float(recall_score(y, p, zero_division=0)), 4),
        "flag_rate": round(float(p.mean()) if len(p) else 0.0, 4),
    }


def compare_models(
    train: pd.DataFrame,
    evaluation: pd.DataFrame,
    xgb_params: dict | None = None,
) -> list[dict]:
    """Fit and compare rule-based, Isolation Forest, and XGBoost on identical splits."""
    params = xgb_params or FIRST
    rule = RuleBaseline().fit(train)
    iso = IsolationForestBaseline(
        contamination=max(0.01, min(0.25, float(train["label"].mean()) or 0.05))
    ).fit(train)
    xgb = fit(train, params)
    xgb_pred = (
        xgb.predict_proba(evaluation[MODEL_FEATURES])[:, 1] >= params["threshold"]
    ).astype(int)
    return [
        {"model": "rule_baseline"}
        | evaluate_predictions(evaluation["label"], rule.predict(evaluation)),
        {"model": "isolation_forest"}
        | evaluate_predictions(evaluation["label"], iso.predict(evaluation)),
        {"model": "xgboost"} | evaluate_predictions(evaluation["label"], xgb_pred),
    ]
