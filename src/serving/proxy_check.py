"""Check the quality proxy against F1 on windows whose faults are known from the injection.

One run is a (model version, scenario seed) pair. F1 and the flag rate come from holdout windows
labelled by the injected faults (the truth); the proxy is the canary probe recall on canary windows
with other injected faults, scored the way the service scores them. The output is one row per run.
"""

import argparse
from pathlib import Path

import mlflow
import mlflow.xgboost
import pandas as pd
from mlflow import MlflowClient
from sklearn.metrics import f1_score, precision_score, recall_score

from src.alert_receiver.detect import records
from src.features.windows import nearest, read_locations
from src.serving.model import score
from src.training.labels import read_lines
from src.training.registry import NAME
from src.training.track import use_store
from src.training.train import window_table


def flags(model, threshold: float, table: pd.DataFrame) -> pd.Series:
    """is_fault per window, scored with the same function as the service."""
    return pd.Series([a["is_fault"] for a in score(model, threshold, records(table))])


def load_version(version: int):
    """A registered model version and the decision threshold of the run behind it."""
    run_id = MlflowClient().get_model_version(NAME, str(version)).run_id
    threshold = float(MlflowClient().get_run(run_id).data.params["threshold"])
    return mlflow.xgboost.load_model(f"models:/{NAME}/{version}"), threshold


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--holdout", type=Path, default=Path("data/splits/holdout.txt"))
    p.add_argument("--canary", type=Path, default=Path("data/splits/canary.txt"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--store", type=Path, default=Path("data/mlflow"))
    p.add_argument("--rows", type=int, default=20_000)
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--seeds", type=int, default=5)
    p.add_argument("--versions", default="1,2,4", help="registry versions, comma separated")
    p.add_argument("--out", type=Path, default=Path("docs/test_results/proxy-vs-f1.csv"))
    a = p.parse_args()
    use_store(a.store)
    near = nearest(read_locations(a.locations))
    holdout_lines, canary_lines = read_lines(a.holdout, a.rows), read_lines(a.canary, a.rows)
    models = {v: load_version(int(v)) for v in a.versions.split(",")}
    rows = []
    for seed in range(a.seeds):
        truth = window_table(holdout_lines, 100 + seed, a.faults, near)
        canary = window_table(canary_lines, 200 + seed, a.faults, near)
        canary = canary[canary["label"] == 1]
        for version, (model, threshold) in models.items():
            predicted = flags(model, threshold, truth)
            rows.append(
                {
                    "version": int(version),
                    "seed": seed,
                    "f1": f1_score(truth["label"], predicted),
                    "precision": precision_score(truth["label"], predicted, zero_division=0),
                    "recall": recall_score(truth["label"], predicted),
                    "flag_rate": predicted.mean(),
                    "probe_recall": flags(model, threshold, canary).mean(),
                }
            )
            print(rows[-1], flush=True)
    table = pd.DataFrame(rows).round(4)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    table.to_csv(a.out, index=False)
    print(table.to_string(index=False))
    for proxy in ("probe_recall", "flag_rate"):
        print(f"correlation of {proxy} with F1 over {len(table)} runs:")
        print(f"  pearson {table[proxy].corr(table['f1']):.3f}")
        print(f"  spearman {table[proxy].corr(table['f1'], method='spearman'):.3f}")


if __name__ == "__main__":
    main()
