"""Acquire and verify one monthly NYC TLC Yellow Taxi data batch."""
from __future__ import annotations

import argparse
import json
import re
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import Request, urlopen

import pyarrow.parquet as pq

from .pipeline import REQUIRED, json_write, run_pipeline, sha256, zone_ids

HOST = "d37ci6vzurychx.cloudfront.net"
BASE = f"https://{HOST}"
ZONES_URL = f"{BASE}/misc/taxi_zone_lookup.csv"
MAX_TRIP_BYTES = 2 * 1024**3
MAX_ZONE_BYTES = 10 * 1024**2


def trip_url(month: str) -> str:
    if not re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", month):
        raise ValueError("Month must use YYYY-MM")
    if month < "2019-01":
        raise ValueError("This pipeline supports the 2019+ TLC zone-based schema")
    return f"{BASE}/trip-data/yellow_tripdata_{month}.parquet"


def download(url: str, dest: Path, limit: int) -> None:
    request = Request(url, headers={"User-Agent": "MobilityPulse/0.2", "Accept-Encoding": "identity"})
    with urlopen(request, timeout=60) as response:
        final = urlparse(response.geturl())
        if final.scheme != "https" or final.hostname != HOST:
            raise ValueError("Unexpected download destination")
        declared = response.headers.get("Content-Length")
        if declared is not None and not 0 < int(declared) <= limit:
            raise ValueError("Download exceeds permitted file size or is empty")
        size = 0
        with dest.open("wb") as target:
            for chunk in iter(lambda: response.read(1024 * 1024), b""):
                size += len(chunk)
                if size > limit:
                    raise ValueError("Download exceeds permitted file size")
                target.write(chunk)
        if not size or (declared is not None and size != int(declared)):
            raise ValueError("Empty or incomplete download")


def inspect(trips: Path, zones: Path) -> dict:
    if not 0 < trips.stat().st_size <= MAX_TRIP_BYTES or not 0 < zones.stat().st_size <= MAX_ZONE_BYTES:
        raise ValueError("Input file size is outside permitted limits")
    parquet = pq.ParquetFile(trips)
    missing = set(REQUIRED) - set(parquet.schema_arrow.names)
    if missing:
        raise ValueError(f"Missing source columns: {', '.join(sorted(missing))}")
    if not parquet.metadata.num_rows:
        raise ValueError("Trip dataset cannot be empty")
    return {
        "parquet_records": parquet.metadata.num_rows,
        "parquet_columns": parquet.schema_arrow.names,
        "known_zone_count": len(zone_ids(zones)),
    }


def acquire(month: str, cache: Path, *, trips: Path | None = None,
            zones: Path | None = None) -> Path:
    """Stage both files, validate their structure, and publish an immutable cache.

    Manually supplied files are explicitly marked as such: their official origin
    cannot be independently established by this function.
    """
    official = trip_url(month)
    if (trips is None) != (zones is None):
        raise ValueError("Provide both --trips and --zones, or neither")
    mode = "manual_import" if trips is not None else "official_download"
    cache.mkdir(parents=True, exist_ok=True)
    target = cache / f"{month}-{mode}"
    if target.exists():
        manifest = json.loads((target / "acquisition.json").read_text())
        if manifest["month"] != month or manifest["mode"] != mode:
            raise RuntimeError("Cache metadata mismatch")
        for name in ("trips.parquet", "zones.csv"):
            if sha256(target / name) != manifest["files"][name]["sha256"]:
                raise RuntimeError(f"Cache integrity check failed: {name}")
        if trips is not None and zones is not None:
            if sha256(trips) != manifest["files"]["trips.parquet"]["sha256"] or sha256(zones) != manifest["files"]["zones.csv"]["sha256"]:
                raise ValueError("Different input already cached for this month; use a new cache directory")
        return target

    with tempfile.TemporaryDirectory(prefix=".acquire-", dir=cache) as temp:
        staging = Path(temp)
        trip_file, zone_file = staging / "trips.parquet", staging / "zones.csv"
        if trips is not None and zones is not None:
            if trips.stat().st_size > MAX_TRIP_BYTES or zones.stat().st_size > MAX_ZONE_BYTES:
                raise ValueError("Input exceeds permitted file size")
            shutil.copyfile(trips, trip_file)
            shutil.copyfile(zones, zone_file)
        else:
            download(official, trip_file, MAX_TRIP_BYTES)
            download(ZONES_URL, zone_file, MAX_ZONE_BYTES)
        details = inspect(trip_file, zone_file)
        json_write(staging / "acquisition.json", {
            "month": month, "mode": mode,
            "acquired_at_utc": datetime.now(timezone.utc).isoformat(),
            "official_trip_url": official, "official_zones_url": ZONES_URL,
            "files": {
                f.name: {"bytes": f.stat().st_size, "sha256": sha256(f)}
                for f in (trip_file, zone_file)
            },
            **details,
        })
        staging.rename(target)
    return target


def process_month(month: str, cache: Path, output: Path, *,
                  trips: Path | None = None, zones: Path | None = None,
                  synthetic: bool = False) -> Path:
    if synthetic and (trips is None or zones is None):
        raise ValueError("Synthetic mode requires both local fixture files")
    acquired = acquire(month, cache, trips=trips, zones=zones)
    metadata = json.loads((acquired / "acquisition.json").read_text())
    # Acquisition time is informational, not part of reproducible batch identity.
    provenance = {k: v for k, v in metadata.items() if k != "acquired_at_utc"}
    return run_pipeline(acquired / "trips.parquet", acquired / "zones.csv", output,
                        source_kind="synthetic" if synthetic else "public_tlc",
                        expected_month=month, source_provenance=provenance)


def main() -> None:
    parser = argparse.ArgumentParser(description="Acquire and process one monthly TLC batch")
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--data-dir", type=Path, default=Path("data/tlc"))
    parser.add_argument("--output", type=Path, default=Path("runs"))
    parser.add_argument("--trips", type=Path, help="Manually acquired monthly TLC Parquet")
    parser.add_argument("--zones", type=Path, help="Manually acquired TLC lookup CSV")
    parser.add_argument("--synthetic", action="store_true", help="Mark local test fixtures as synthetic")
    args = parser.parse_args()
    published = process_month(args.month, args.data_dir, args.output, trips=args.trips,
                              zones=args.zones, synthetic=args.synthetic)
    print(f"Published run: {published}")
    print((published / "quality_report.json").read_text())


if __name__ == "__main__":
    main()
