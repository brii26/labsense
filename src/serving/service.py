"""The prediction service: scores 5-minute window features with the production model."""

import os
from pathlib import Path

import bentoml
from prometheus_client import Counter

from src.serving.model import load_production, score
from src.training.track import use_store

FAULTS = Counter("labsense_sensor_faults", "Windows flagged as a fault, per sensor", ["moteid"])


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
        answers = score(self.model, self.threshold, windows)
        for a in answers:
            if a["is_fault"]:
                FAULTS.labels(moteid=str(a["moteid"])).inc()
        return answers
