SLIs over the last 420 s of wall clock.

| Layer | SLI | Proposed SLO | Measured |
|:---|:---|:---|---:|
| DataOps | Freshness: share of the run the newest raw file was under 300 s old | 99 % | 0.9605 |
| DataOps | Oldest the newest raw file got (s) | - | 2313 |
| DataOps | Contract validity: valid messages / all messages | 99 % | 0.9991 |
| DataOps | Gate completeness (last gate run) | 99 % | 0.8817 |
| DataOps | Gate validity (last gate run) | 99 % | 0.8591 |
| MLOps | Drift share (last drift check) | below 30 % | 0.5556 |
| MLOps | Flag rate: windows flagged / windows scored | at most 2 % (assumed) | 0.004076 |
| MLOps | Canary probe recall, mean of the probes | at least 80 % | 0.6532 |
| MLOps | Canary probe recall, lowest probe | at least 80 % | 0.5455 |
| Service | Availability: non-5xx share of /predict | 99 % | 1 |
| Service | Latency: share of /predict under 200 ms | 99 % | 1 |
| Service | Latency p95 of /predict (s) | - | 0.009733 |
| Service | /predict requests in the run | - | 719.3 |
