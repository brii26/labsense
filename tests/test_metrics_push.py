from src.metrics_push import push


def test_no_address_means_no_push(monkeypatch):
    monkeypatch.delenv("LABSENSE_PUSHGATEWAY", raising=False)
    assert push("job") is False


def test_unreachable_gateway_does_not_raise(monkeypatch):
    monkeypatch.setenv("LABSENSE_PUSHGATEWAY", "127.0.0.1:1")
    assert push("job") is False
