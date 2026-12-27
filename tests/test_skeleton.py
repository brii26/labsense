from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

COMPONENTS = [
    "data",
    "streamer",
    "ingestion",
    "quality",
    "features",
    "training",
    "serving",
    "drift",
    "alert_receiver",
]

BASE_DIRS = [
    "airflow/dags",
    "configs/scenarios",
    "data/splits",
    "docs/adr",
    "docs/test_results",
    "feast_repo",
    "infra/kafka",
    "infra/monitoring",
    "infra/postgres",
    "tests/e2e",
]


def test_component_packages_exist() -> None:
    for name in COMPONENTS:
        assert (ROOT / "src" / name / "__init__.py").is_file(), name


def test_base_directories_exist() -> None:
    for rel in BASE_DIRS:
        assert (ROOT / rel).is_dir(), rel
