"""Log training runs to MLflow: hyperparameters, features, data versions and F1 per run."""

import argparse
import json
import os
from pathlib import Path

import mlflow
import mlflow.xgboost
from sklearn.metrics import precision_score, recall_score

from src.features.windows import fit_sensor_baselines, nearest, read_locations
from src.training.labels import read_lines
from src.training.train import MODEL_FEATURES, clean_window_table, data_version, window_table
from src.training.tune import FIRST, f1_at, fit

EXPERIMENT = "labsense-anomaly"
SEEDS = {"train": 7, "validation": 13, "canary": 11}


def default_store() -> Path | str:
    """Resolve MLflow store from env (explicit store path, remote URI, or local folder)."""
    return (
        os.environ.get("LABSENSE_MLFLOW_STORE")
        or os.environ.get("MLFLOW_TRACKING_URI")
        or Path("data/mlflow")
    )


def use_store(root: Path | str | None = None) -> None:
    """Configure MLflow against a remote tracking URI (`http://...`) or a local SQLite folder."""
    target = default_store() if root is None else root
    target_str = str(target)
    if target_str.startswith(("http://", "https://", "sqlite:", "postgresql")):
        mlflow.set_tracking_uri(target_str)
        if mlflow.get_experiment_by_name(EXPERIMENT) is None:
            mlflow.create_experiment(EXPERIMENT)
        mlflow.set_experiment(EXPERIMENT)
        return
    folder = Path(target_str)
    folder.mkdir(parents=True, exist_ok=True)
    mlflow.set_tracking_uri(f"sqlite:///{(folder / 'mlflow.db').resolve()}")
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        artifacts = (folder / "artifacts").resolve().as_uri()
        mlflow.create_experiment(EXPERIMENT, artifact_location=artifacts)
    mlflow.set_experiment(EXPERIMENT)


def log_run(
    name: str,
    params: dict,
    tables: dict,
    versions: dict,
    sensor_baselines: dict[int, float] | None = None,
) -> str:
    """One training run: fit on train, score every split at the run's own threshold."""
    with mlflow.start_run(run_name=name) as run:
        mlflow.log_params(params)
        mlflow.log_param("features", ",".join(MODEL_FEATURES))
        for split, version in versions.items():
            mlflow.log_param(f"data_version_{split}", version)
        if sensor_baselines:
            mlflow.log_dict(
                {str(k): v for k, v in sorted(sensor_baselines.items())},
                "sensor_baselines.json",
            )
        model = fit(tables["train"], params)
        for split, table in tables.items():
            predicted = model.predict_proba(table[MODEL_FEATURES])[:, 1] >= params["threshold"]
            mlflow.log_metric(f"f1_{split}", f1_at(model, table, params["threshold"]))
            mlflow.log_metric(
                f"precision_{split}", precision_score(table["label"], predicted, zero_division=0)
            )
            mlflow.log_metric(
                f"recall_{split}", recall_score(table["label"], predicted, zero_division=0)
            )
        mlflow.xgboost.log_model(model, name="model")
        return run.info.run_id


def show() -> None:
    """Print each run back from the store, as its page would show it."""
    for run in mlflow.search_runs(experiment_names=[EXPERIMENT], output_format="list"):
        print(f"run {run.info.run_name} ({run.info.run_id[:8]})")
        for key in sorted(run.data.params):
            print(f"  param  {key} = {run.data.params[key]}")
        for key in sorted(run.data.metrics):
            print(f"  metric {key} = {run.data.metrics[key]:.4f}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--best", type=Path, default=Path("data/models/optuna.summary.json"))
    p.add_argument("--store", default=None, help="MLflow tracking URI or local folder")
    p.add_argument("--rows", type=int, default=100_000)
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--show", action="store_true", help="only print the runs already logged")
    a = p.parse_args()
    use_store(a.store)
    if a.show:
        show()
        return
    near = nearest(read_locations(a.locations))
    lines = {name: read_lines(a.splits / f"{name}.txt", a.rows) for name in SEEDS}
    baselines = fit_sensor_baselines(clean_window_table(lines["train"], near))
    tables = {
        n: window_table(lines[n], SEEDS[n], a.faults, near, sensor_baselines=baselines)
        for n in SEEDS
    }
    versions = {n: data_version(lines[n]) for n in SEEDS}
    tuned = json.loads(a.best.read_text())["best_params"]
    for name, params in (("first", FIRST), ("tuned", tuned)):
        run_id = log_run(name, params, tables, versions, sensor_baselines=baselines)
        print(f"logged run {name}: {run_id}")


if __name__ == "__main__":
    main()
