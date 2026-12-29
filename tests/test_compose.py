"""Validate Docker Compose stack wiring and Docker-network monitoring configs."""

import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


class ComposeStackTest(unittest.TestCase):
    def test_docker_compose_defines_full_clean_state_stack(self):
        cfg = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
        services = cfg["services"]
        expected = {
            "postgres",
            "kafka",
            "kafka-init",
            "alertmanager",
            "pushgateway",
            "prometheus",
            "grafana",
            "mlflow",
            "airflow",
            "consumer",
            "alert-receiver",
            "serving",
            "live-scorer",
            "streamer",
        }
        self.assertTrue(expected <= set(services), f"missing: {expected - set(services)}")
        for name in (
            "postgres",
            "kafka",
            "alertmanager",
            "pushgateway",
            "prometheus",
            "grafana",
            "mlflow",
            "airflow",
        ):
            self.assertIn("healthcheck", services[name], name)
        # Runtime services requiring downloaded data or trained model stay profile-gated
        for name in ("serving", "live-scorer", "streamer"):
            self.assertIn("profiles", services[name], name)

        airflow = services["airflow"]
        env = airflow["environment"]
        self.assertEqual(env["AIRFLOW__CORE__EXECUTOR"], "LocalExecutor")
        self.assertEqual(env["AIRFLOW__CORE__DAGS_FOLDER"], "/app/airflow/dags")
        self.assertEqual(env["MLFLOW_TRACKING_URI"], "http://mlflow:5000")
        self.assertEqual(env["LABSENSE_SERVING_URL"], "http://serving:3000")
        self.assertEqual(env["LABSENSE_PUSHGATEWAY"], "pushgateway:9091")
        self.assertEqual(env["ALERTMANAGER_URL"], "http://alertmanager:9093")
        self.assertIn("postgresql+psycopg://", " ".join(airflow["entrypoint"]))
        self.assertIn("--serve-artifacts", " ".join(services["mlflow"]["entrypoint"]))
        self.assertIn("--artifacts-destination", " ".join(services["mlflow"]["entrypoint"]))
        self.assertIn("--allowed-hosts", " ".join(services["mlflow"]["entrypoint"]))
        self.assertEqual(
            services["serving"]["environment"]["MLFLOW_TRACKING_URI"],
            "http://mlflow:5000",
        )
        self.assertIn("airflow_home", cfg["volumes"])

    def test_docker_prometheus_and_grafana_configs_match_compose_service_names(self):
        prom = yaml.safe_load(
            (ROOT / "infra" / "monitoring" / "prometheus.docker.yml").read_text()
        )
        self.assertEqual(
            prom["rule_files"], ["alert_rules.yml", "slo_rules.yml", "slo_burn_rules.yml"]
        )
        jobs = {s["job_name"]: s["static_configs"][0]["targets"] for s in prom["scrape_configs"]}
        self.assertEqual(jobs["prometheus"], ["prometheus:9090"])
        self.assertEqual(jobs["alertmanager"], ["alertmanager:9093"])
        self.assertEqual(jobs["pushgateway"], ["pushgateway:9091"])
        self.assertEqual(jobs["prediction-service"], ["serving:3000"])
        self.assertEqual(jobs["ingestion-consumer"], ["consumer:8000"])

        ds = yaml.safe_load(
            (
                ROOT
                / "infra"
                / "monitoring"
                / "grafana"
                / "provisioning-docker"
                / "datasources"
                / "prometheus.yml"
            ).read_text()
        )
        self.assertEqual(ds["datasources"][0]["url"], "http://prometheus:9090")


if __name__ == "__main__":
    unittest.main()
