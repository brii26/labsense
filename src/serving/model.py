"""Load the production model from the registry and score window features with it."""

import mlflow
import mlflow.xgboost
import pandas as pd
from mlflow import MlflowClient
from xgboost import XGBClassifier

from src.training.registry import NAME


def load_sensor_baselines(version: int) -> dict[int, float]:
    """Load training-fitted per-sensor baselines logged with a model version, or {} if absent."""
    client = MlflowClient()
    run_id = client.get_model_version(NAME, str(version)).run_id
    try:
        raw = mlflow.artifacts.load_dict(f"runs:/{run_id}/sensor_baselines.json")
    except Exception:
        return {}
    return {int(k): float(v) for k, v in raw.items()}


def load_production() -> tuple[XGBClassifier, int, float]:
    """The model behind the `production` alias, its registry version and its decision threshold."""
    client = MlflowClient()
    version = client.get_model_version_by_alias(NAME, "production")
    model = mlflow.xgboost.load_model(f"models:/{NAME}/{version.version}")
    threshold = float(client.get_run(version.run_id).data.params["threshold"])
    return model, int(version.version), threshold


def score(model: XGBClassifier, threshold: float, windows: list[dict]) -> list[dict]:
    """One answer per window: the sensor, a fault_score between 0 and 1, and is_fault."""
    table = pd.DataFrame(windows).reindex(columns=list(model.feature_names_in_))
    table = table.apply(pd.to_numeric, errors="coerce").astype(float)
    probability = model.predict_proba(table)[:, 1]
    return [
        {"moteid": w.get("moteid"), "fault_score": float(p), "is_fault": bool(p >= threshold)}
        for w, p in zip(windows, probability, strict=True)
    ]
