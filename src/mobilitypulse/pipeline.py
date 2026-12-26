"""A deterministic, auditable batch pipeline for NYC TLC-style trip records.

The source is preserved as-is, valid rows are normalised, invalid records receive
explicit reasons, and hourly pickup aggregates are reconciled with the valid rows.
"""
from __future__ import annotations

import csv
import hashlib
import json
import shutil
import tempfile
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator

from mobilitypulse import __version__

REQUIRED = (
    "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID",
    "DOLocationID", "trip_distance", "total_amount",
)
SILVER = ("source_row", "pickup_datetime", "dropoff_datetime", "pickup_zone_id",
          "dropoff_zone_id", "trip_distance_miles", "total_amount_usd",
          "duration_minutes")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def source_rows(path: Path) -> Iterator[dict[str, Any]]:
    """Read CSV or Parquet incrementally, checking required column names."""
    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as src:
            reader = csv.DictReader(src)
            missing = set(REQUIRED) - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"Missing source columns: {', '.join(sorted(missing))}")
            yield from reader
    elif path.suffix.lower() == ".parquet":
        import pyarrow.parquet as pq
        source = pq.ParquetFile(path)
        missing = set(REQUIRED) - set(source.schema_arrow.names)
        if missing:
            raise ValueError(f"Missing source columns: {', '.join(sorted(missing))}")
        for batch in source.iter_batches(batch_size=20_000, columns=list(REQUIRED)):
            yield from batch.to_pylist()
    else:
        raise ValueError("Input must be a .csv or .parquet file")


def zone_ids(path: Path) -> set[int]:
    """Use TLC-style lookup IDs; synthetic tests contain only known fixture zones."""
    with path.open(newline="", encoding="utf-8-sig") as src:
        reader = csv.DictReader(src)
        if "LocationID" not in (reader.fieldnames or []):
            raise ValueError("Zone lookup needs the LocationID column")
        ids: set[int] = set()
        seen: set[int] = set()
        for row in reader:
            location = parse_zone(row["LocationID"])
            if location is None or location in seen:
                raise ValueError("Zone lookup contains invalid or duplicate LocationID")
            seen.add(location)
            # Known lookup IDs can represent unknown/unassigned locations.
            labels = {(row.get(k) or "").strip().casefold() for k in ("Borough", "Zone")}
            if labels & {"unknown", "n/a", "na", "not assigned", "unassigned"}:
                continue
            ids.add(location)
    if not ids:
        raise ValueError("Zone lookup cannot be empty")
    return ids


def parse_datetime(value: Any) -> datetime | None:
    try:
        # TLC pickup/dropoff times are treated as source-local, naive timestamps.
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
        if parsed.tzinfo is not None:
            return None
        return parsed
    except (ValueError, TypeError):
        return None


def parse_decimal(value: Any) -> Decimal | None:
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def parse_zone(value: Any) -> int | None:
    number = parse_decimal(value)
    if number is None or number != number.to_integral_value() or number <= 0:
        return None
    return int(number)


def normalize(row: dict[str, Any], index: int, zones: set[int], expected_month: str | None = None) -> tuple[dict | None, list[str]]:
    """Apply a transparent analytical eligibility contract, not claims about fraud."""
    pickup = parse_datetime(row.get("tpep_pickup_datetime"))
    dropoff = parse_datetime(row.get("tpep_dropoff_datetime"))
    pu = parse_zone(row.get("PULocationID"))
    do = parse_zone(row.get("DOLocationID"))
    distance = parse_decimal(row.get("trip_distance"))
    amount = parse_decimal(row.get("total_amount"))
    errors: list[str] = []
    if pickup is None:
        errors.append("invalid_pickup_datetime")
    if dropoff is None:
        errors.append("invalid_dropoff_datetime")
    if pickup is not None and expected_month and pickup.strftime("%Y-%m") != expected_month:
        errors.append("pickup_outside_requested_month")
    if pickup is not None and dropoff is not None and dropoff <= pickup:
        errors.append("non_positive_duration")
    if pu not in zones:
        errors.append("unknown_pickup_zone")
    if do not in zones:
        errors.append("unknown_dropoff_zone")
    if distance is None or distance < 0:
        errors.append("invalid_trip_distance")
    if amount is None:
        errors.append("invalid_total_amount")
    # Negative fares can be adjustments; preserve them rather than label them erroneous.
    if errors:
        return None, errors
    assert pickup is not None and dropoff is not None
    return {
        "source_row": index,
        "pickup_datetime": pickup.isoformat(sep=" "),
        "dropoff_datetime": dropoff.isoformat(sep=" "),
        "pickup_zone_id": pu,
        "dropoff_zone_id": do,
        "trip_distance_miles": str(distance),
        "total_amount_usd": str(amount),
        "duration_minutes": round((dropoff - pickup).total_seconds() / 60, 3),
    }, []


def json_write(path: Path, obj: Any) -> None:
    path.write_text(json.dumps(obj, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")


def run_pipeline(source: Path, lookup: Path, output: Path, *, source_kind: str, expected_month: str | None = None,
                 source_provenance: dict | None = None) -> Path:
    """Publish a versioned run only after successful validation and reconciliation.

    Repeated identical input+lookup+version+source_kind yields the same immutable
    run directory. The caller downloads their own official dataset or runs fixtures.
    """
    if source_kind not in {"synthetic", "public_tlc"}:
        raise ValueError("source_kind must be synthetic or public_tlc")
    if not source.is_file() or not lookup.is_file():
        raise FileNotFoundError("Source and zone lookup must exist")
    source_hash = sha256(source)
    lookup_hash = sha256(lookup)
    run_id = hashlib.sha256(
        json.dumps([__version__, source_kind, source_hash, lookup_hash,
                    expected_month, source_provenance], sort_keys=True).encode()
    ).hexdigest()[:20]
    output.mkdir(parents=True, exist_ok=True)
    target = output / run_id
    if target.exists():
        manifest = json.loads((target / "manifest.json").read_text())
        if manifest["source_sha256"] != source_hash or manifest["lookup_sha256"] != lookup_hash:
            raise RuntimeError("Run identity collision")
        for relative, expected in manifest["artifact_sha256"].items():
            if sha256(target / relative) != expected:
                raise RuntimeError(f"Previously published artifact integrity check failed: {relative}")
        return target

    with tempfile.TemporaryDirectory(prefix=".staging-", dir=output) as temp:
        staging = Path(temp)
        for directory in ("bronze", "silver", "quarantine", "gold"):
            (staging / directory).mkdir()
        bronze = staging / "bronze" / ("trips" + source.suffix.lower())
        shutil.copyfile(source, bronze)
        shutil.copyfile(lookup, staging / "bronze" / "zones.csv")
        if sha256(bronze) != source_hash or sha256(staging / "bronze" / "zones.csv") != lookup_hash:
            raise RuntimeError("Source changed during ingestion")
        zones = zone_ids(staging / "bronze" / "zones.csv")
        counts: Counter[tuple[str, int]] = Counter()
        reasons: Counter[str] = Counter()
        rows = valid = invalid = adjustments = 0

        with (staging / "silver" / "trips.csv").open("w", newline="", encoding="utf-8") as sf, \
             (staging / "quarantine" / "rejected.jsonl").open("w", encoding="utf-8") as qf:
            silver = csv.DictWriter(sf, fieldnames=SILVER)
            silver.writeheader()
            for index, row in enumerate(source_rows(bronze), start=1):
                rows += 1
                parsed, errors = normalize(row, index, zones, expected_month)
                if errors:
                    invalid += 1
                    reasons.update(errors)
                    qf.write(json.dumps({"source_row": index, "errors": errors, "record": row},
                                        default=str, ensure_ascii=False) + "\n")
                    continue
                assert parsed is not None
                valid += 1
                silver.writerow(parsed)
                if Decimal(parsed["total_amount_usd"]) < 0:
                    adjustments += 1
                hour = datetime.fromisoformat(parsed["pickup_datetime"]).replace(minute=0, second=0, microsecond=0)
                counts[(hour.isoformat(sep=" "), parsed["pickup_zone_id"])] += 1

        with (staging / "gold" / "hourly_pickups.csv").open("w", newline="", encoding="utf-8") as gf:
            gold = csv.writer(gf)
            gold.writerow(["pickup_hour_local", "pickup_zone_id", "pickup_count"])
            for (hour, zone), count in sorted(counts.items()):
                gold.writerow([hour, zone, count])

        gold_total = sum(counts.values())
        if source_provenance is not None and "parquet_records" in source_provenance:
            if rows != source_provenance["parquet_records"]:
                raise RuntimeError("Processed row count differs from Parquet metadata")
        if rows != valid + invalid or gold_total != valid:
            raise RuntimeError("Row reconciliation failed")
        json_write(staging / "quality_report.json", {
            "source_kind": source_kind,
            "requested_month": expected_month,
            "input_records": rows,
            "accepted_records": valid,
            "quarantined_records": invalid,
            "rejection_rate": round(invalid / rows, 6) if rows else None,
            "reason_counts": dict(reasons),
            "negative_amount_adjustments_retained": adjustments,
            "gold_pickups": gold_total,
            "reconciled": True,
        })
        artifacts = {str(f.relative_to(staging)): sha256(f)
                     for f in staging.rglob("*") if f.is_file()}
        json_write(staging / "manifest.json", {
            "run_id": run_id, "pipeline_version": __version__, "source_kind": source_kind,
            "requested_month": expected_month, "source_provenance": source_provenance,
            "source_file": source.name, "source_sha256": source_hash,
            "lookup_file": lookup.name, "lookup_sha256": lookup_hash,
            "artifact_sha256": artifacts,
        })
        # A run becomes visible only after the staging directory is complete.
        staging.rename(target)
    return target
