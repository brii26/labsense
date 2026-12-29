import json

import pandas as pd
from prometheus_client import CollectorRegistry, Gauge

from src import metrics_push
from src.drift import detector
from src.metrics_push import push
from src.quality import gate
from src.quality.sample import sample_batch
from src.serving import canary


def _metric_names(registry: CollectorRegistry) -> set[str]:
    return {m.name for m in registry.collect()}


def test_no_address_means_no_push(monkeypatch):
    monkeypatch.delenv("LABSENSE_PUSHGATEWAY", raising=False)
    assert push("job") is False


def test_unreachable_gateway_does_not_raise(monkeypatch):
    monkeypatch.setenv("LABSENSE_PUSHGATEWAY", "127.0.0.1:1")
    assert push("job") is False


def test_custom_registry_is_forwarded_to_pushgateway(monkeypatch):
    sent = []

    def fake_push(address, job, registry):
        sent.append((address, job, _metric_names(registry)))

    reg = CollectorRegistry()
    Gauge("labsense_test_only_gauge", "test gauge", registry=reg).set(1.0)
    monkeypatch.setenv("LABSENSE_PUSHGATEWAY", "127.0.0.1:9094")
    monkeypatch.setattr(metrics_push, "push_to_gateway", fake_push)

    assert push("custom-job", registry=reg) is True
    assert sent == [("127.0.0.1:9094", "custom-job", {"labsense_test_only_gauge"})]


def test_batch_jobs_export_only_their_own_metrics(monkeypatch):
    pushed: dict[str, set[str]] = {}

    def fake_push(address, job, registry):
        pushed[job] = _metric_names(registry)

    monkeypatch.setenv("LABSENSE_PUSHGATEWAY", "127.0.0.1:9094")
    monkeypatch.setattr(metrics_push, "push_to_gateway", fake_push)

    gate.export_slis(gate.route(sample_batch()))
    assert pushed["quality-gate"] == {
        "labsense_gate_validity_ratio",
        "labsense_gate_completeness_ratio",
        "labsense_gate_valid_rows",
        "labsense_gate_total_rows",
        "labsense_gate_present_cells",
        "labsense_gate_expected_cells",
    }

    monkeypatch.setattr(canary, "records", lambda table: [{} for _ in range(len(table))])
    monkeypatch.setattr(
        canary,
        "call",
        lambda service, path, body: json.dumps([{"is_fault": True}, {"is_fault": False}]),
    )
    canary.probe("http://unused", pd.DataFrame({"moteid": [1, 2]}))
    assert pushed["canary-probe"] == {"labsense_canary_probe_recall"}

    assert _metric_names(detector.DRIFT_REGISTRY) == {
        "labsense_drift_share",
        "labsense_drift_drifted_features",
        "labsense_drift_usable_features",
        "labsense_drift_current_rows",
    }
