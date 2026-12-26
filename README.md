# MobilityPulse

**Reliable taxi pickup analytics from imperfect trip data.**  
Portfolio project in progress — Phase 1 (local, deterministic batch pipeline).

## Problem

A transport analyst needs dependable counts of completed taxi pickups by hour
and zone to study demand patterns and plan fleet capacity. Missing timestamps,
unknown locations, malformed distances or reversed pickup/drop-off times can
distort reports. Raw records must remain available for audits, while questionable
records must be explainable rather than silently discarded.

The NYC Taxi & Limousine Commission publishes monthly trip records and notes
that accuracy and completeness are not guaranteed. This project will use the
[NYC TLC public dataset](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
and its taxi-zone lookup; the included seven records and three zones are **synthetic
fixtures**, not actual trip data. Monthly records are delayed, so the intended
analysis is historical, not a live dispatch or real-time demand product. Completed
pickups are a proxy for realised demand, not unmet demand.

## Architecture (Phase 1, implemented)

- Bronze: byte-preserved input and zone lookup, with SHA-256 provenance.
- Silver: normalised trip fields; explicit time, location, distance and amount checks.
- Quarantine: input row index, original record fields and rejection reasons.
- Gold: historical pickup counts by source-local hour and pickup-zone ID.
- A quality report reconciles input, accepted, quarantined and aggregated counts.
- A run's identity is deterministic from the input, lookup and pipeline version.
  Results are published only after reconciliation; a repeated run verifies
  previously published artifacts rather than silently overwriting them.

The quality contract deliberately retains negative amounts (which may be
adjustments) and does not invent a unique trip ID or remove apparently identical
rows from the source. A zone lookup that includes unknown/unassigned categories
needs additional domain rules in a future version. Daylight-saving transitions
and time-zone-aware forecasting also require explicit treatment before analysis.

## Run locally

Requires Python 3.10+ and PyArrow. No cloud credentials.

```sh
python -m venv .venv
# macOS/Linux: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install .
python -m unittest discover -s tests -v
mobilitypulse --input examples/synthetic_trips.csv --zones examples/synthetic_zones.csv --source-kind synthetic --output runs
```

The deterministic teaching fixture has 7 input rows, 4 accepted, 3 quarantined,
and 4 total Gold pickups. These are fixture results, not production metrics.

To run on real data: obtain a monthly Yellow Taxi Trip Records Parquet file and
the Taxi Zone Lookup CSV directly from the official NYC TLC page above, store
them locally under the ignored `data/` directory, and run:

```sh
mobilitypulse --input data/yellow_tripdata_2025-01.parquet --zones data/taxi_zone_lookup.csv --source-kind public_tlc --output runs
```

No real TLC file is included. The CI workflow and Dockerfile are provided as scaffolding and have not yet been executed on GitHub Actions or Docker. This real-data command is a proposed usage path;
it has not been benchmarked on actual monthly records yet.

## Planned stages

| Stage | Deliverable | Status |
| --- | --- | --- |
| 1 | Tested local CSV/Parquet ingestion, quarantine, quality report and zone-hour facts | Implemented on synthetic fixtures |
| 2 | Convert the same contract to PySpark and Delta Lake bronze/silver layers; build tested dbt marts | Planned |
| 3 | Dagster orchestration, incremental monthly ingestion, data freshness/completeness checks | Planned |
| 4 | Historical pickup-demand forecasting baseline versus a time-aware ML model; evaluation on held-out months, MAE/WAPE | Planned |
| 5 | Read-only analytics dashboard, Docker reproducibility and CI checks; optional Azure/Databricks deployment only after cost review | Planned |

Do not claim real-time operation, actual forecasting accuracy, production cloud
deployment or completed Spark/dbt/Dagster integration before those stages are
implemented and evaluated. The thesis is separate: its research contribution is
lineage-based test prioritisation, while this project is a practical analytics
platform for transport planning.
