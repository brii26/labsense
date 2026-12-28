# Model quality proxy

## Why a proxy

F1 needs a label for every window. In production there is none: a sensor that is broken looks the same
as one that is fine until someone checks it. A green service only says the process is alive, so model
quality needs a number that can be measured without labels.

## The proxy

**Canary probe recall**: windows that hold a known, injected fault go through the running service, and
the share the service flags is the proxy.

```
R = flagged known-faulty windows / known-faulty windows        (labsense_canary_probe_recall)
```

The faults are known because the probe injects them (offset, spike, slow drift, stuck) into canary data
the model never trained on, so the label is free. R is the recall term of F1:

```
F1 = 2 P R / (P + R)
```

R is measurable without production labels; P (precision) is not, so two signals bound it.

## Supporting signals

| Signal | Formula | Metric | Bound | What it guards |
|:---|:---|:---|:---|:---|
| Flag rate | windows flagged / windows scored | `slo:flag_rate:ratio1m` | at most 0.02 | Precision: a jump with no real faults means false alarms |
| Drift share | features with PSI above 0.2 / features | `labsense_drift_share` | below 0.3 | Inputs have left the training range, so R measured on old canary data may not hold |

## Threshold

The proposal's starting SLOs apply: R is at least 0.8 in 95 percent of the evaluation window; flag rate
within range in 95 percent; drift share below 0.3 in 90 percent. They are proposals to calibrate on
the baseline test, not measured values.

## What it does not prove

- The canary faults are synthetic. Natural faults such as low battery voltage are not in the probe.
- R says nothing about false alarms; that is why the flag rate sits beside it.
- One probe is one sample: the faults change with the seed, so recall moves between probes (0.55 to
  0.79 over 20 probes of the production model).
- Whether R tracks F1 is not shown here; it is checked on the truth log in a separate task.
