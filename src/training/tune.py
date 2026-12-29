"""Tune the XGBoost model with Optuna: search on the validation split, confirm once on canary."""

import argparse
import json
from pathlib import Path

import numpy as np
import optuna
import pandas as pd
from sklearn.metrics import f1_score, precision_recall_curve, precision_score, recall_score
from xgboost import XGBClassifier

from src.features.windows import fit_sensor_baselines, nearest, read_locations
from src.training.labels import read_lines
from src.training.train import MODEL_FEATURES, clean_window_table, window_table

MIN_RECALL = 0.80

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
    return float(f1_score(table["label"], predicted, zero_division=0))


def choose_threshold(
    y_true: pd.Series | np.ndarray,
    probabilities: np.ndarray,
    min_recall: float = MIN_RECALL,
) -> tuple[float, float, float]:
    """Select decision threshold maximizing F1 subject to recall >= `min_recall`.

    Prevents Optuna from collapsing recall with extreme thresholds (such as 0.92). Falls back
    to max F1 across all thresholds only when no threshold can reach `min_recall`.
    """
    y = np.asarray(y_true, dtype=int)
    probs = np.asarray(probabilities, dtype=float)
    if y.sum() == 0:
        return 0.5, 0.0, 0.0
    precisions, recalls, thresholds = precision_recall_curve(y, probs)
    candidates: list[tuple[float, float, float]] = []
    for p, r, thr in zip(precisions[:-1], recalls[:-1], thresholds, strict=True):
        denom = p + r
        f1 = (2.0 * p * r / denom) if denom > 0 else 0.0
        candidates.append((float(thr), float(f1), float(r)))
    if not candidates:
        return 0.5, 0.0, 0.0
    eligible = [c for c in candidates if c[2] >= min_recall]
    pool = eligible if eligible else candidates
    best_thr, best_f1, best_rec = max(pool, key=lambda c: (c[1], c[2], -c[0]))
    return round(float(np.clip(best_thr, 0.05, 0.90)), 4), best_f1, best_rec


def suggest(trial: optuna.Trial) -> dict:
    return {
        "n_estimators": trial.suggest_int("n_estimators", 50, 400),
        "max_depth": trial.suggest_int("max_depth", 2, 8),
        "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.3, log=True),
        "subsample": trial.suggest_float("subsample", 0.5, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.5, 1.0),
        "min_child_weight": trial.suggest_float("min_child_weight", 1.0, 10.0),
        "weight_factor": trial.suggest_float("weight_factor", 0.2, 2.5, log=True),
    }


def tune_model(
    train: pd.DataFrame,
    valid: pd.DataFrame,
    n_trials: int = 30,
    min_recall: float = MIN_RECALL,
    seed: int = 0,
) -> tuple[dict, float, optuna.Study]:
    """Run Optuna HPO on `train`/`valid` with recall-constrained threshold calibration."""
    optuna.logging.set_verbosity(optuna.logging.WARNING)

    def objective(trial: optuna.Trial) -> float:
        params = suggest(trial)
        model = fit(train, params)
        probs = model.predict_proba(valid[MODEL_FEATURES])[:, 1]
        thr, f1, rec = choose_threshold(valid["label"], probs, min_recall=min_recall)
        trial.set_user_attr("threshold", thr)
        trial.set_user_attr("recall", rec)
        if rec < min_recall and min_recall > 0:
            return f1 * (rec / min_recall)
        return f1

    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=seed))
    study.optimize(objective, n_trials=n_trials)
    best = dict(study.best_params)
    best["threshold"] = float(study.best_trial.user_attrs["threshold"])
    return best, float(study.best_value), study


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--rows", type=int, default=100_000, help="rows read from each split")
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--trials", type=int, default=30)
    p.add_argument("--min-recall", type=float, default=MIN_RECALL)
    p.add_argument("--out", type=Path, default=Path("data/models/optuna"))
    a = p.parse_args()
    near = nearest(read_locations(a.locations))
    seeds = {"train": 7, "validation": 13, "canary": 11}
    raw_lines = {name: read_lines(a.splits / f"{name}.txt", a.rows) for name in seeds}
    baselines = fit_sensor_baselines(clean_window_table(raw_lines["train"], near))
    tables = {
        name: window_table(raw_lines[name], seed, a.faults, near, sensor_baselines=baselines)
        for name, seed in seeds.items()
    }
    train, valid, canary = tables["train"], tables["validation"], tables["canary"]

    first_model = fit(train, FIRST)
    first_valid = f1_at(first_model, valid, FIRST["threshold"])
    first_canary = f1_at(first_model, canary, FIRST["threshold"])

    best, best_valid, study = tune_model(train, valid, n_trials=a.trials, min_recall=a.min_recall)
    best_model = fit(train, best)
    best_preds = best_model.predict_proba(canary[MODEL_FEATURES])[:, 1] >= best["threshold"]
    best_canary = float(f1_score(canary["label"], best_preds, zero_division=0))
    best_canary_prec = float(precision_score(canary["label"], best_preds, zero_division=0))
    best_canary_rec = float(recall_score(canary["label"], best_preds, zero_division=0))

    a.out.parent.mkdir(parents=True, exist_ok=True)
    study.trials_dataframe().to_csv(a.out.with_suffix(".trials.csv"), index=False)
    summary = {
        "trials": len(study.trials),
        "min_recall": a.min_recall,
        "first_model": {
            "validation_f1": round(first_valid, 4),
            "canary_f1": round(first_canary, 4),
        },
        "best_params": best,
        "best": {
            "validation_f1": round(best_valid, 4),
            "canary_f1": round(best_canary, 4),
            "canary_precision": round(best_canary_prec, 4),
            "canary_recall": round(best_canary_rec, 4),
        },
    }
    a.out.with_suffix(".summary.json").write_text(json.dumps(summary, indent=2))
    print(f"{len(study.trials)} trials; tuned on {len(valid)} validation windows")
    print(f"first model: validation F1 {first_valid:.4f}, canary F1 {first_canary:.4f}")
    print(
        f"best trial {study.best_trial.number}: validation F1 {best_valid:.4f}, "
        f"canary F1 {best_canary:.4f} (precision {best_canary_prec:.4f}, "
        f"recall {best_canary_rec:.4f}, threshold {best['threshold']:.4f})"
    )


if __name__ == "__main__":
    main()
