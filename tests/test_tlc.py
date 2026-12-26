import io
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from mobilitypulse.pipeline import normalize, source_rows, zone_ids
from mobilitypulse.tlc import acquire, download, process_month, trip_url

ROOT = Path(__file__).resolve().parents[1]


class TLCTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.trips = self.root / "fixture.parquet"
        self.zones = ROOT / "examples/synthetic_zones.csv"
        pq.write_table(pa.Table.from_pylist(list(source_rows(ROOT / "examples/synthetic_trips.csv"))), self.trips)
        self.cache = self.root / "data"

    def tearDown(self):
        self.temp.cleanup()

    def test_month_url(self):
        self.assertTrue(trip_url("2025-01").endswith("/yellow_tripdata_2025-01.parquet"))
        for month in ["2025-13", "../2025-01", "2025-1", "2018-01"]:
            with self.subTest(month=month), self.assertRaises(ValueError):
                trip_url(month)

    def test_local_import_and_reuse(self):
        run = process_month("2026-01", self.cache, self.root / "runs",
                            trips=self.trips, zones=self.zones, synthetic=True)
        report = json.loads((run / "quality_report.json").read_text())
        self.assertEqual((report["input_records"], report["gold_pickups"]), (7, 4))
        manifest = json.loads((run / "manifest.json").read_text())
        self.assertEqual(manifest["source_kind"], "synthetic")
        self.assertEqual(manifest["source_provenance"]["mode"], "manual_import")
        self.assertEqual(manifest["source_provenance"]["parquet_records"], 7)
        self.assertEqual(run, process_month("2026-01", self.cache, self.root / "runs",
                                           trips=self.trips, zones=self.zones, synthetic=True))

    def test_tampered_cache(self):
        cached = acquire("2026-01", self.cache, trips=self.trips, zones=self.zones)
        (cached / "trips.parquet").write_bytes(b"tampered")
        with self.assertRaisesRegex(RuntimeError, "integrity"):
            acquire("2026-01", self.cache, trips=self.trips, zones=self.zones)

    def test_bad_parquet_is_not_published(self):
        pq.write_table(pa.table({"wrong": [1]}), self.trips)
        with self.assertRaisesRegex(ValueError, "Missing source"):
            acquire("2026-01", self.cache, trips=self.trips, zones=self.zones)
        self.assertEqual(list(self.cache.iterdir()), [])

    def test_mock_download_path(self):
        def fake_download(url, dest, limit):
            shutil.copyfile(self.zones if "lookup" in url else self.trips, dest)
        with patch("mobilitypulse.tlc.download", side_effect=fake_download) as mock:
            cached = acquire("2026-01", self.cache)
            self.assertEqual(mock.call_count, 2)
            self.assertEqual(acquire("2026-01", self.cache), cached)
            self.assertEqual(mock.call_count, 2)
        self.assertEqual(json.loads((cached / "acquisition.json").read_text())["mode"], "official_download")

    def test_download_size_and_origin(self):
        class Response(io.BytesIO):
            def __init__(self, value, url, declared):
                super().__init__(value)
                self.url = url
                self.headers = {"Content-Length": str(declared)}
            def geturl(self):
                return self.url
        url = trip_url("2025-01")
        dest = self.root / "download"
        with patch("mobilitypulse.tlc.urlopen", return_value=Response(b"data", url, 4)):
            download(url, dest, 10)
            self.assertEqual(dest.read_bytes(), b"data")
        with patch("mobilitypulse.tlc.urlopen", return_value=Response(b"data", url, 9)):
            with self.assertRaisesRegex(ValueError, "incomplete"):
                download(url, dest, 10)
        with patch("mobilitypulse.tlc.urlopen", return_value=Response(b"data", "https://example.com/data", 4)):
            with self.assertRaisesRegex(ValueError, "destination"):
                download(url, dest, 10)

    def test_month_spillover(self):
        record = list(source_rows(self.trips))[0]
        self.assertIn("pickup_outside_requested_month", normalize(record, 1, {1, 2, 3}, "2025-12")[1])
        record["tpep_pickup_datetime"], record["tpep_dropoff_datetime"] = "2026-01-31 23:59:00", "2026-02-01 00:01:00"
        self.assertEqual(normalize(record, 1, {1, 2, 3}, "2026-01")[1], [])

    def test_zone_lookup_unassigned_and_duplicate(self):
        lookup = self.root / "zones.csv"
        lookup.write_text("LocationID,Borough,Zone\n1,Queens,Example\n264,Unknown,Unknown\n")
        self.assertEqual(zone_ids(lookup), {1})
        lookup.write_text("LocationID,Borough,Zone\n1,Queens,Example\n1,Queens,Duplicate\n")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            zone_ids(lookup)

    def test_declared_synthetic_requires_local_inputs(self):
        with self.assertRaisesRegex(ValueError, "Synthetic mode"):
            process_month("2026-01", self.cache, self.root / "runs", synthetic=True)


if __name__ == "__main__":
    unittest.main()
