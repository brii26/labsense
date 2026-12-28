# Quality proxy against F1 on the truth log

Run: `python -m src.serving.proxy_check` with 20000 rows per split, 40 injected faults, 5 scenario
seeds and registry versions 1, 2 and 4 (15 runs). F1 and the flag rate come from holdout windows
labelled by the injected faults; the proxy is the canary probe recall on canary windows with other
injected faults. The table is in `proxy-vs-f1.csv`.

| Proxy | Pearson with F1 | Spearman with F1 |
|:---|---:|---:|
| Canary probe recall | 0.904 | 0.561 |
| Flag rate | -0.850 | -0.554 |

Mean per model version:

| Version | F1 | Probe recall | Flag rate | Correlation of probe recall with F1 over its 5 seeds |
|---:|---:|---:|---:|---:|
| 1 | 0.740 | 0.824 | 0.108 | -0.832 |
| 2 | 0.742 | 0.674 | 0.073 | -0.652 |
| 4 | 0.190 | 0.282 | 0.153 | 0.286 |

## Reading

- The proxy tells a broken model from a working one: version 4 has F1 0.19, probe recall 0.28 and the
  highest flag rate. That difference drives the 0.90 Pearson over all runs.
- It does not track F1 within one model. Over the 5 seeds of a single version the correlation is
  negative for versions 1 and 2 (5 points each, so it is noise as much as anything). The Spearman of
  0.56 over all runs is weaker than the Pearson for this reason.
- Versions 1 and 2 have almost the same F1 (0.740 and 0.742) but probe recall 0.824 and 0.674: the
  proxy separates them by 0.15, while F1 does not. Both measure recall on different faults, and
  version 2 decides at a threshold of 0.92 against 0.5 for versions 1 and 4, so it trades recall
  for precision.
- So the proxy is fit to raise an alert when the model gets clearly worse, not to estimate F1.
  Only three model versions and five seeds were tested, on injected faults only.
