"""The prediction service: scores 5-minute window features with the production model."""

import os
from pathlib import Path

import bentoml

from src.serving.model import load_production, score
from src.training.track import use_store


@bentoml.service(name="labsense_detector")
class Detector:
    def __init__(self) -> None:
        use_store(Path(os.environ.get("LABSENSE_MLFLOW_STORE", "data/mlflow")))
        self.model, self.version, self.threshold = load_production()

    @bentoml.api
    def info(self) -> dict:
        """Which registry version is serving, and at what decision threshold."""
        return {"model_version": self.version, "threshold": self.threshold}

    @bentoml.api
    def predict(self, windows: list[dict]) -> list[dict]:
        """Window features per sensor in, fault_score and is_fault per sensor out."""
        return score(self.model, self.threshold, windows)
