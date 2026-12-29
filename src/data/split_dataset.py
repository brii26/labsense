"""Chronological dataset splitting, fault labelling, and deterministic artifact hashing."""

import argparse
import hashlib
import json
import random
import shutil
from datetime import timedelta
from pathlib import Path

import pandas as pd
import yaml

FIELDS = 8
FAULT_MODES = ("offset", "spike", "drift", "stuck")


def load_split_config(config_path: str | Path) -> dict:
    """Load split ranges from YAML and reject empty or overlapping date windows."""
    cfg = yaml.safe_load(Path(config_path).read_text(encoding="utf-8"))
    splits = cfg.get("splits") or {}
    if not splits:
        raise ValueError("config must define a non-empty 'splits' mapping")
    ordered: list[tuple[str, str, str]] = []
    for name, bounds in splits.items():
        start, end = str(bounds["start"]), str(bounds["end"])
        if start > end:
            raise ValueError(f"split '{name}' has start {start} after end {end}")
        ordered.append((start, end, name))
    ordered.sort()
    for (s1, e1, n1), (s2, _e2, n2) in zip(ordered, ordered[1:], strict=False):
        if s2 <= e1:
            raise ValueError(f"splits '{n1}' ({s1}..{e1}) and '{n2}' ({s2}..) overlap")
    return cfg


def artifact_hash(path: str | Path, length: int = 12) -> str:
    """Deterministic SHA-256 content hash of a dataset or artifact file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()[:length]


def manifest_hashes(paths: dict[str, Path]) -> dict[str, str]:
    """Map split name -> short content hash for MLflow data version tagging."""
    return {name: artifact_hash(p) for name, p in sorted(paths.items())}


def split_by_time(
    input_path: str | Path,
    output_dir: str | Path,
    config_path: str | Path = "configs/data_split.yaml",
    mote_locs_path: str | Path | None = None,
) -> dict[str, Path]:
    """Split raw Intel Lab rows chronologically with zero overlap and write a version manifest."""
    cfg = load_split_config(config_path)
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    ranges = [
        (name, str(bounds["start"]), str(bounds["end"]))
        for name, bounds in cfg["splits"].items()
    ]
    paths = {name: out / f"{name}.txt" for name, _, _ in ranges}
    counts = {name: 0 for name, _, _ in ranges}
    handles = {name: open(path, "w", encoding="utf-8") for name, path in paths.items()}
    try:
        with open(input_path, encoding="utf-8") as src:
            for line in src:
                fields = line.split()
                if len(fields) != FIELDS:
                    continue
                day = fields[0]
                for name, start, end in ranges:
                    if start <= day <= end:
                        handles[name].write(line.rstrip("\n") + "\n")
                        counts[name] += 1
                        break
    finally:
        for h in handles.values():
            h.close()

    if mote_locs_path is not None:
        loc_src = Path(mote_locs_path)
        loc_dst = out.parent / "mote_locs.txt"
        if loc_src.exists() and loc_src.resolve() != loc_dst.resolve():
            shutil.copy2(loc_src, loc_dst)

    manifest = {
        "config": str(config_path),
        "splits": {
            name: {"file": path.name, "rows": counts[name], "sha256": artifact_hash(path)}
            for name, path in paths.items()
        },
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return paths


def generate_synthetic_faults(
    df: pd.DataFrame,
    seed: int,
    count: int = 10,
    max_temperature: float = 60.0,
    min_voltage: float = 2.4,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Inject seeded synthetic faults (offset, spike, drift, stuck) and mark natural faults."""
    out = df.copy().reset_index(drop=True)
    times = pd.to_datetime(out["timestamp"], format="mixed")
    natural = (out["temperature"] > max_temperature) | (out["voltage"] < min_voltage)
    out["natural_fault"] = natural.astype(bool)
    out["synthetic_fault"] = False
    out["fault_type"] = ""
    out["fault_type"] = out["fault_type"].where(~natural, "natural")

    truth_rows: list[dict] = []
    if not out.empty and count > 0:
        rng = random.Random(seed)
        sensors = sorted(int(s) for s in out["moteid"].dropna().unique())
        t_min, t_max = times.min(), times.max()
        span_sec = max((t_max - t_min).total_seconds(), 60.0)
        for i in range(count):
            mode = FAULT_MODES[i % len(FAULT_MODES)]
            sensor = rng.choice(sensors)
            start = t_min + timedelta(seconds=rng.uniform(0, span_sec * 0.85))
            dur = rng.choice([20, 40, 60]) if mode != "spike" else 5
            end = start + timedelta(minutes=dur)
            mask = (out["moteid"] == sensor) & (times >= start) & (times < end)
            hit_idx = out.index[mask]
            if len(hit_idx) == 0:
                continue
            sign = rng.choice([-1, 1])
            if mode == "offset":
                delta = round(sign * rng.uniform(3.0, 8.0), 2)
                out.loc[hit_idx, "temperature"] += delta
            elif mode == "spike":
                delta = round(sign * rng.uniform(8.0, 15.0), 2)
                out.loc[hit_idx, "temperature"] += delta
            elif mode == "drift":
                hours = (times.loc[hit_idx] - start).dt.total_seconds() / 3600.0
                out.loc[hit_idx, "temperature"] += (hours * 2.0).clip(upper=6.0)
            else:  # stuck
                first_temp = float(out.loc[hit_idx[0], "temperature"])
                out.loc[hit_idx, "temperature"] = first_temp
            out.loc[hit_idx, "synthetic_fault"] = True
            out.loc[hit_idx, "fault_type"] = mode
            truth_rows.append(
                {
                    "fault_id": f"S{i + 1:03d}",
                    "moteid": sensor,
                    "fault_type": mode,
                    "start": start.isoformat(),
                    "end": end.isoformat(),
                    "rows_affected": int(len(hit_idx)),
                    "seed": seed,
                }
            )

    out["is_fault"] = out["natural_fault"] | out["synthetic_fault"]
    truth = pd.DataFrame(
        truth_rows,
        columns=["fault_id", "moteid", "fault_type", "start", "end", "rows_affected", "seed"],
    )
    return out, truth


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, default=Path("data/raw/data_shared.txt"))
    p.add_argument("--output", type=Path, default=Path("data/splits"))
    p.add_argument("--config", type=Path, default=Path("configs/data_split.yaml"))
    p.add_argument("--mote-locs", type=Path, default=Path("data/raw/mote_locs.txt"))
    a = p.parse_args()
    paths = split_by_time(a.input, a.output, a.config, a.mote_locs)
    hashes = manifest_hashes(paths)
    for name, path in paths.items():
        print(f"{name:12s} {path}  sha256={hashes[name]}")


if __name__ == "__main__":
    main()
