"""The prediction service: scores 5-minute window features with the production model."""

import os
from pathlib import Path

import bentoml
from bentoml.metrics import Counter, Gauge

from src.serving.model import load_production, load_sensor_baselines, score
from src.training.track import use_store

# bentoml.metrics metrics are served on /metrics by the BentoML metrics endpoint.
WINDOWS = Counter("labsense_windows_scored", "Windows scored by /predict")
FAULTS = Counter("labsense_sensor_faults", "Windows flagged as a fault, per sensor", ["moteid"])
FAULT_SCORE = Gauge(
    "labsense_sensor_fault_score", "Latest predicted fault score per sensor", ["moteid"]
)


# 0.2 s is the latency SLO bound; the default buckets jump from 0.1 to 0.25.
LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1.0, 2.5, 5.0, 10.0, float("inf"))


@bentoml.service(name="labsense_detector", metrics={"duration": {"buckets": LATENCY_BUCKETS}})
class Detector:
    def __init__(self) -> None:
        self._store = Path(os.environ.get("LABSENSE_MLFLOW_STORE", "data/mlflow"))
        self._load()

    def _load(self) -> None:
        use_store(self._store)
        self.model, self.version, self.threshold = load_production()
        self.baselines = load_sensor_baselines(self.version)

    @bentoml.api
    def health(self) -> dict:
        """Readiness check reporting the active production model version."""
        return {"status": "ok", "model_version": self.version, "threshold": self.threshold}

    @bentoml.api
    def info(self) -> dict:
        """Which registry version is serving, its decision threshold, and sensor baselines."""
        return {
            "model_version": self.version,
            "threshold": self.threshold,
            "sensor_baselines": {str(k): v for k, v in self.baselines.items()},
        }

    @bentoml.api(route="/reload-model")
    def reload_model(self) -> dict:
        """Reload the current `production` model from MLflow without restarting the service."""
        self._load()
        return {"reloaded": True, "model_version": self.version, "threshold": self.threshold}

    @bentoml.api
    def predict(self, windows: list[dict], probe: bool = False) -> list[dict]:
        """Window features per sensor in, fault_score and is_fault per sensor out.

        A canary probe sends only faulty windows, so with probe=True the answers are not counted
        in the flag rate, fault score gauge, or faults per sensor.
        """
        answers = score(self.model, self.threshold, windows)
        if not probe:
            WINDOWS.inc(len(answers))
            for a in answers:
                mote = str(a["moteid"])
                FAULT_SCORE.labels(moteid=mote).set(a["fault_score"])
                if a["is_fault"]:
                    FAULTS.labels(moteid=mote).inc()
        return answers
