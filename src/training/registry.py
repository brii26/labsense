"""Model registry: every logged model gets a version, and a stage that says what it may do.

MLflow 3 deprecates registry stages, so the three stages are aliases of one model name:
`candidate` (new, not serving), `production` (serving) and `archived` (replaced, kept).
An alias points at one version at a time; old versions stay registered.
"""

import argparse
from pathlib import Path

import mlflow
from mlflow import MlflowClient

from src.training.track import EXPERIMENT, use_store

NAME = "labsense-detector"
STAGES = ("candidate", "production", "archived")


def register(run_id: str) -> int:
    """Register the model of a run as a new version and make it the candidate."""
    version = int(mlflow.register_model(f"runs:/{run_id}/model", NAME).version)
    MlflowClient().set_registered_model_alias(NAME, "candidate", str(version))
    return version


def stages() -> dict[str, int | None]:
    """The version each stage points at, None where a stage is empty."""
    client = MlflowClient()
    model = client.get_registered_model(NAME)
    return {s: (int(model.aliases[s]) if s in model.aliases else None) for s in STAGES}


def promote(version: int) -> None:
    """Make a version the production model; the one it replaces becomes archived."""
    client = MlflowClient()
    current = stages()
    if current["production"] is not None and current["production"] != version:
        client.set_registered_model_alias(NAME, "archived", str(current["production"]))
    client.set_registered_model_alias(NAME, "production", str(version))
    if current["candidate"] == version:
        client.delete_registered_model_alias(NAME, "candidate")


def show() -> None:
    client = MlflowClient()
    now = stages()
    print(f"registered model {NAME}")
    for v in sorted(client.search_model_versions(f"name='{NAME}'"), key=lambda v: int(v.version)):
        stage = next((s for s in STAGES if now[s] == int(v.version)), "no stage")
        run = client.get_run(v.run_id)
        f1 = run.data.metrics.get("f1_canary")
        print(f"  version {v.version}: {stage:10s} run {run.info.run_name}, canary F1 {f1:.4f}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--store", type=Path, default=Path("data/mlflow"))
    p.add_argument("--show", action="store_true")
    p.add_argument("--demo", action="store_true", help="walk three versions through the stages")
    a = p.parse_args()
    use_store(a.store)
    if a.demo:
        found = mlflow.search_runs(
            experiment_names=[EXPERIMENT], output_format="list", order_by=["start_time ASC"]
        )
        runs = {r.info.run_name: r.info.run_id for r in found}
        promote(register(runs["first"]))  # the first model serves
        promote(register(runs["tuned"]))  # the tuned model replaces it; the first is archived
        register(runs["first"])  # a new candidate waits
    show()


if __name__ == "__main__":
    main()
