# ztime 1.0.0 — Temporal Intelligence Engine

Time-aware anomaly detection for Linux telemetry. Python 3.9+, standard library only. GPL-3.0.

## Quick start

```bash
python3 main.py --demo --dashboard
python3 main.py --demo --summary --compact-json
python3 main.py --demo --alerts-only
python3 -m unittest -v
```

## Input

Supply one JSON object per line, with a finite numeric value, Unix timestamp in seconds (optional, defaults to arrival time), and source (optional).

```json
{"ts":1796803200,"source":"cpu","value":23.5}
```

```bash
python3 main.py --compact-json --state baseline.json < metrics.jsonl
```

Samples must be chronological per source. Invalid input is skipped with diagnostics on stderr. Compact JSON is JSONL; pretty JSON is intended for human inspection. Use `--alerts-only` to suppress non-alert observations. `--summary` retains only the last `--event-limit` alerts but reports the full run count.

## Model

Each source has 168 UTC hour-of-week buckets. Rolling Welford sample variance and exponentially weighted central variance are evaluated before learning. The maximum absolute standardized deviation determines severity. Default thresholds are 2.5 and 4.0; these are heuristic scores, not calibrated probabilities. Five observations per bucket are required before scoring. The denominator is floored at the maximum of the measured standard deviation, absolute floor (0.001), and relative floor (1% of absolute mean). Tune these floors for the units and noise of your metric. Critical samples are excluded from learning by default; `--no-freeze-on-critical` changes this behavior. Persistent regime changes may require deliberate retraining.

## State and limits

`--state` loads and saves a private atomic JSON checkpoint on normal completion. Use a single writer per state file; concurrent writers are unsupported. Configuration must match on reload. Checkpoints retain baselines and last timestamps, not historical alert counts. `--max-sources` defaults to 128; `--history-size` defaults to 168 observations per bucket. Rolling statistics are recomputed from bounded histories. Dashboard counts cover the current run only, and cells without alerts may include unobserved hours.

## Scope

This version uses a static terminal dashboard rather than live curses. SQLite, robust MAD scoring, CSV, Linux collectors, incremental rolling variance and automated recovery are not implemented. No production false-positive calibration has been performed.
