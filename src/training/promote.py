"""Promotion gate: a candidate serves only if its canary F1 is at least the production model's."""

import argparse
from pathlib import Path

from mlflow import MlflowClient

from src.features.windows import nearest, read_locations
from src.training.labels import read_lines
from src.training.registry import NAME, promote, register, show, stages
from src.training.track import SEEDS, log_run, use_store
from src.training.train import data_version, window_table
from src.training.tune import FIRST

WEAK = FIRST | {"n_estimators": 5, "max_depth": 1, "learning_rate": 0.05, "threshold": 0.95}
MIN_CANARY_F1 = 0.50
MIN_CANARY_RECALL = 0.80


def canary_f1(version: int) -> float:
    """The canary F1 that the run behind a registered version logged."""
    client = MlflowClient()
    run = client.get_run(client.get_model_version(NAME, str(version)).run_id)
    return run.data.metrics["f1_canary"]


def canary_recall(version: int) -> float:
    """The canary recall that the run behind a registered version logged."""
    client = MlflowClient()
    run = client.get_run(client.get_model_version(NAME, str(version)).run_id)
    return run.data.metrics.get("recall_canary", 0.0)


def promote_if_better(
    version: int,
    min_f1: float = MIN_CANARY_F1,
    min_recall: float = MIN_CANARY_RECALL,
) -> tuple[bool, str]:
    """Promote `version` only if it meets floor guards and does not regress below production."""
    challenger = canary_f1(version)
    recall = canary_recall(version)
    if challenger < min_f1 or recall < min_recall:
        return False, (
            f"version {version} refused: canary F1 {challenger:.4f} (min {min_f1:.2f}) or "
            f"recall {recall:.4f} (min {min_recall:.2f}) below safety floor"
        )
    current = stages()["production"]
    if current is None:
        promote(version)
        return True, f"version {version} promoted: nothing was in production"
    bar = canary_f1(current)
    if challenger < bar:
        return False, (
            f"version {version} refused: canary F1 {challenger:.4f} is below the production "
            f"F1 {bar:.4f}; it stays candidate and production stays version {current}"
        )
    promote(version)
    return True, f"version {version} promoted: canary F1 {challenger:.4f} >= {bar:.4f}"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--store", default=None, help="MLflow tracking URI or local folder")
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--rows", type=int, default=100_000)
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--weak-demo", action="store_true", help="log a weak model and try to promote")
    a = p.parse_args()
    use_store(a.store)
    if a.weak_demo:
        near = nearest(read_locations(a.locations))
        lines = {n: read_lines(a.splits / f"{n}.txt", a.rows) for n in SEEDS}
        tables = {n: window_table(lines[n], SEEDS[n], a.faults, near) for n in SEEDS}
        versions = {n: data_version(lines[n]) for n in SEEDS}
        version = register(log_run("weak", WEAK, tables, versions))
        print(f"weak challenger registered as version {version}")
        print(promote_if_better(version)[1])
    show()
    print("stages:", stages())


if __name__ == "__main__":
    main()
