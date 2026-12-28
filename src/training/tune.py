"""Tune the XGBoost model with Optuna: search on the validation split, confirm once on canary."""

import argparse
import json
from pathlib import Path

import optuna
import pandas as pd
from sklearn.metrics import f1_score
from xgboost import XGBClassifier

from src.features.windows import nearest, read_locations
from src.training.labels import read_lines
from src.training.train import MODEL_FEATURES, window_table

FIRST = {  # the first model of the training step, so the comparison is like for like
    "n_estimators": 200,
    "max_depth": 4,
    "learning_rate": 0.1,
    "subsample": 1.0,
    "colsample_bytree": 1.0,
    "min_child_weight": 1.0,
    "weight_factor": 1.0,
    "threshold": 0.5,
}


def fit(train: pd.DataFrame, p: dict) -> XGBClassifier:
    positives = int(train["label"].sum())
    model = XGBClassifier(
        n_estimators=p["n_estimators"],
        max_depth=p["max_depth"],
        learning_rate=p["learning_rate"],
        subsample=p["subsample"],
        colsample_bytree=p["colsample_bytree"],
        min_child_weight=p["min_child_weight"],
        scale_pos_weight=p["weight_factor"] * (len(train) - positives) / max(positives, 1),
        n_jobs=2,
        random_state=0,
    )
    return model.fit(train[MODEL_FEATURES], train["label"])


def f1_at(model: XGBClassifier, table: pd.DataFrame, threshold: float) -> float:
    predicted = model.predict_proba(table[MODEL_FEATURES])[:, 1] >= threshold
    return float(f1_score(table["label"], predicted))


def suggest(trial: optuna.Trial) -> dict:
    return {
        "n_estimators": trial.suggest_int("n_estimators", 50, 400),
        "max_depth": trial.suggest_int("max_depth", 2, 8),
        "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.3, log=True),
        "subsample": trial.suggest_float("subsample", 0.5, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.5, 1.0),
        "min_child_weight": trial.suggest_float("min_child_weight", 1.0, 10.0),
        "weight_factor": trial.suggest_float("weight_factor", 0.05, 2.0, log=True),
        "threshold": trial.suggest_float("threshold", 0.1, 0.95),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--rows", type=int, default=100_000, help="rows read from each split")
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--trials", type=int, default=30)
    p.add_argument("--out", type=Path, default=Path("data/models/optuna"))
    a = p.parse_args()
    near = nearest(read_locations(a.locations))
    seeds = {"train": 7, "validation": 13, "canary": 11}  # train and canary as in the first model
    tables = {
        name: window_table(read_lines(a.splits / f"{name}.txt", a.rows), seed, a.faults, near)
        for name, seed in seeds.items()
    }
    train, valid, canary = tables["train"], tables["validation"], tables["canary"]

    first_valid = f1_at(fit(train, FIRST), valid, FIRST["threshold"])
    optuna.logging.set_verbosity(optuna.logging.WARNING)

    def objective(trial: optuna.Trial) -> float:
        params = suggest(trial)
        return f1_at(fit(train, params), valid, params["threshold"])

    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=0))
    study.optimize(objective, n_trials=a.trials)
    best = study.best_params
    first_canary = f1_at(fit(train, FIRST), canary, FIRST["threshold"])
    best_canary = f1_at(fit(train, best), canary, best["threshold"])

    a.out.parent.mkdir(parents=True, exist_ok=True)
    study.trials_dataframe().to_csv(a.out.with_suffix(".trials.csv"), index=False)
    summary = {
        "trials": len(study.trials),
        "first_model": {
            "validation_f1": round(first_valid, 4),
            "canary_f1": round(first_canary, 4),
        },
        "best_params": best,
        "best": {"validation_f1": round(study.best_value, 4), "canary_f1": round(best_canary, 4)},
    }
    a.out.with_suffix(".summary.json").write_text(json.dumps(summary, indent=2))
    print(f"{len(study.trials)} trials; tuned on {len(valid)} validation windows")
    print(f"first model: validation F1 {first_valid:.4f}, canary F1 {first_canary:.4f}")
    print(f"best trial {study.best_trial.number}: validation F1 {study.best_value:.4f}, "
          f"canary F1 {best_canary:.4f}")
    print(f"best params: {json.dumps({k: round(v, 4) for k, v in best.items()})}")


if __name__ == "__main__":
    main()
