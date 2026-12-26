# MobilityPulse

**Reliable taxi pickup analytics from imperfect trip data.**

Portfolio project in progress — Phase 2: monthly source acquisition and validation.
Spark, Delta Lake, dbt, orchestration, and machine learning are future stages.

## Problem

A transport analyst needs dependable counts of recorded taxi pickups by hour
and zone to study demand patterns and plan fleet capacity. Missing timestamps,
unknown locations, malformed distances or reversed pickup/drop-off times can
distort reports. Raw records must remain available for audits, while questionable
records must be explainable rather than silently discarded.

The [NYC Taxi & Limousine Commission (TLC)](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
publishes monthly trip records and notes that accuracy and completeness are not
guaranteed. The project targets Yellow Taxi Trip Records in Parquet and the taxi
zone lookup CSV. The included seven trip records and three zones are **synthetic
fixtures**, not actual trip data. Monthly records are delayed, so the intended
analysis is historical, not a live dispatch or real-time demand product. Recorded
pickups are a proxy for realised demand, not unmet demand.

## Architecture (implemented)

1. **Acquisition**: select a month, download its public Parquet and lookup from TLC's
   published distribution host, or import manually obtained files. Check sizes,
   Parquet metadata, required columns, and unique positive zone IDs. Record
   acquisition mode, requested month, URLs, schema, record count and file hashes.
   Manual imports are not independently authenticated as official TLC files.
2. **Bronze**: byte-preserved input and zone lookup, with SHA-256 provenance.
3. **Silver**: normalised trip fields; explicit time, location, distance and amount
   checks. For a selected month, reject pickups outside that month, but allow
   dropoffs in the next month. Known lookup entries labelled unknown/unassigned
   are excluded from geographically attributable analytics.
4. **Quarantine**: input row index, original record fields and rejection reasons.
5. **Gold**: historical pickup counts by source-local hour and pickup-zone ID.
6. **Quality and integrity**: reconcile input, accepted, quarantined and aggregated
   counts, and match the Parquet metadata row count. The batch identity includes
   hashes, source provenance and pipeline version. Atomically publish verified
   acquisitions and runs; repeated inputs reuse verified outputs rather than
   silently replacing earlier results.

Negative amounts are retained (they may be adjustments). No unique trip ID is
invented, and apparently identical rows are not silently deduplicated. Strict
eligibility rules can exclude genuine trips, so counts refer to accepted recorded
pickups. Local timestamps are not yet disambiguated at daylight-saving boundaries.
The current implementation is a single-process reference pipeline (CSV silver/gold);
distributed processing and performance measurement are not yet implemented.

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

The teaching fixture has 7 input rows, 4 accepted, 3 quarantined, and 4 total Gold
pickups. These are fixture results, not actual TLC dataset metrics.

### Process an official monthly dataset

With network access to the TLC dataset host:

```sh
mobilitypulse-tlc --month 2025-01 --data-dir data/tlc --output runs
```

Alternatively, download the [January 2025 Yellow Taxi Parquet](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet)
and [taxi zone lookup](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv)
yourself and use:

```sh
mobilitypulse-tlc --month 2025-01 --trips data/yellow_tripdata_2025-01.parquet --zones data/taxi_zone_lookup.csv --data-dir data/tlc --output runs
```

Use a new cache directory if the content of a previously cached monthly file changes.
Raw datasets and generated run artifacts are excluded from Git. Inspect the cache's
`acquisition.json` and the run's `manifest.json`, `quality_report.json`,
`silver/trips.csv`, `quarantine/rejected.jsonl`, and `gold/hourly_pickups.csv`.

**Verification status:** 14 automated tests pass using synthetic data and mocked
downloads, covering CSV/Parquet, reconciliation, invalid schema, file integrity,
month boundaries, negative fares and source acquisition. The live TLC dataset
download and real monthly run have not yet been executed in this workspace.
The GitHub Actions workflow and Dockerfile remain unverified scaffolding.

## Roadmap

| Stage | Deliverable | Status |
| --- | --- | --- |
| 1 | Tested local CSV/Parquet ingestion, quarantine, quality report and zone-hour facts | Implemented on synthetic fixtures |
| 2 | Official monthly data acquisition/import, provenance, period and lookup checks | Implemented; live real-data run pending |
| 3 | PySpark and Delta Lake bronze/silver layers; build tested dbt marts | Planned |
| 4 | Dagster orchestration, incremental monthly ingestion, data freshness/completeness checks | Planned |
| 5 | Historical pickup-demand forecasting baseline versus a time-aware ML model; evaluation on held-out months, MAE/WAPE | Planned |
| 6 | Read-only analytics dashboard, Docker reproducibility and CI checks; optional Azure/Databricks deployment only after cost review | Planned |

The thesis is separate: its research contribution is lineage-based test
prioritisation, while this project is a practical analytics platform for
transport planning. No INNIO data or proprietary code is needed.
