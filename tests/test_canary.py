import json

import pandas as pd

from src.serving import canary


def test_recall_is_the_share_of_known_faulty_windows_flagged(monkeypatch):
    windows = pd.DataFrame({"moteid": [1, 2, 3, 4]})
    flags = [True, True, True, False]
    monkeypatch.setattr(canary, "records", lambda table: [{} for _ in range(len(table))])
    monkeypatch.setattr(
        canary, "call", lambda service, path, body: json.dumps([{"is_fault": f} for f in flags])
    )
    monkeypatch.delenv("LABSENSE_PUSHGATEWAY", raising=False)
    assert canary.probe("http://unused", windows) == 0.75
    assert canary.RECALL._value.get() == 0.75
