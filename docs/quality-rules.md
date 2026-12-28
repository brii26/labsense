# Quality gate: 8 rules and their decisions

The gate checks each consumed reading before it can be used for features. Every rule has one
decision: **pass** (row moves on, the failed check is only counted), **quarantine** (row is kept in
the `quarantine` table for inspection, not used) or **drop** (row is removed because another copy
already carries the information).

Measured on the raw file (1 905 352 full rows): 28 rows with a sensor id outside 1 to 54, 3 666 rows
with voltage under 2.1 V, 0 exact duplicates, 0 dates outside the dataset window. 77 836 rows are
short (missing columns). These numbers decide the rule order and the decisions below.

| # | Rule | Decision when it fails | Reason |
|---|------|------------------------|--------|
| 1 | `moteid` is an integer from 1 to 54 | quarantine | An unknown sensor cannot be matched to a location or neighbours. |
| 2 | `timestamp` is present and inside 2004-02-28 to 2004-04-05 | quarantine | A wrong date puts the reading in the wrong window and the wrong split. |
| 3 | `temperature` is from -40 to 60 degrees C | quarantine | Outside what the sensor can measure; likely corrupt, kept for review. |
| 4 | `humidity` is from 0 to 100 percent | quarantine | A percentage outside 0 to 100 is impossible. |
| 5 | `voltage` is from 0 to 3.5 V | quarantine | Outside the battery range; the reading is not trustworthy. |
| 6 | `light` is 0 or more | quarantine | Negative lux is impossible. |
| 7 | No other row has the same `moteid` and `timestamp` | drop (the later copy) | A repeat adds no information and would double-count in windows. |
| 8 | `voltage` is at least 2.1 V | pass, counted as `low_battery` | Low battery is a natural fault the model must still see, so the row stays. |

Rule order is 1 to 8. A row failing several rules is routed by the first failed rule that is not
`pass`: quarantine wins over drop. Rule 8 never removes a row.

## Implementation note

The README names Great Expectations. The Nix package set for this project has no working
Great Expectations (its `posthog` dependency is marked broken), and tools may only come from
Nix. The rules are therefore written as plain pandas checks that report per rule the same way an
expectation would: a name, a pass or fail, the failing rows. Moving them to Great Expectations later
means rewriting each rule body only; names and decisions stay.
