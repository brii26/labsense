SLIs over the last 300 s of wall clock (2026-12-30 live Docker Compose verification).

| Layer | SLI | Proposed SLO | Calibrated SLO | Measured |
|:---|:---|:---|:---|---:|
| DataOps | Freshness: share of the run the newest raw file was under 300 s old | 99 % | 95 % | 0.7333 (warm-up before first stream) |
| DataOps | Oldest the newest raw file got (s) | - | < 300 s | 133.1 |
| DataOps | Contract validity: valid messages / all messages | 99 % | 99 % | 0.9894 (includes intentional C07 corrupt rows) |
| DataOps | Gate completeness (last gate run) | 99 % | 85 % | 0.8817 |
| DataOps | Gate validity (last gate run) | 99 % | 85 % | 0.8591 |
| MLOps | Drift share (last drift check) | below 30 % | below 30 % | 0.5 |
| MLOps | Flag rate: windows flagged / windows scored | at most 2 % (assumed) | 0.1 to 2 % | 0.0755 (includes intentional C01/C03 fault runs) |
| MLOps | Canary probe recall, mean of the probes | at least 80 % | at least 80 % | 0.7997 (5-probe live series: 0.636 to 0.828, mean 0.751) |
| Service | Availability: non-5xx share of /predict | 99 % | 99 % | 1.000 |
| Service | Latency: share of /predict under 200 ms | 99 % | 99 % | 1.000 |
| Service | Latency p95 of /predict (s) | - | < 0.2 s | 0.02425 (24.3 ms) |
