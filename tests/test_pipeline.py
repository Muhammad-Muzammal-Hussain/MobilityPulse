import csv
import json
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from mobilitypulse.pipeline import normalize, run_pipeline, source_rows

ROOT = Path(__file__).resolve().parents[1]
TRIPS = ROOT / "examples" / "synthetic_trips.csv"
ZONES = ROOT / "examples" / "synthetic_zones.csv"


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.output = Path(self.temp.name) / "runs"

    def tearDown(self):
        self.temp.cleanup()

    def run_fixture(self, source=TRIPS):
        return run_pipeline(source, ZONES, self.output, source_kind="synthetic")

    def test_quality_and_reconciliation(self):
        run = self.run_fixture()
        report = json.loads((run / "quality_report.json").read_text())
        self.assertEqual((report["input_records"], report["accepted_records"],
                          report["quarantined_records"], report["gold_pickups"]), (7, 4, 3, 4))
        self.assertEqual(report["negative_amount_adjustments_retained"], 1)
        self.assertEqual(report["reason_counts"], {
            "invalid_trip_distance": 1, "non_positive_duration": 1, "unknown_pickup_zone": 1})
        self.assertTrue(report["reconciled"])
        self.assertEqual((run / "bronze" / "trips.csv").read_bytes(), TRIPS.read_bytes())
        with (run / "gold" / "hourly_pickups.csv").open() as f:
            gold = list(csv.DictReader(f))
        self.assertEqual(gold[0]["pickup_count"], "2")
        self.assertEqual(sum(int(row["pickup_count"]) for row in gold), 4)

    def test_idempotent_and_integrity_checked(self):
        run = self.run_fixture()
        self.assertEqual(run, self.run_fixture())
        (run / "silver" / "trips.csv").write_text("tampered")
        with self.assertRaisesRegex(RuntimeError, "integrity"):
            self.run_fixture()

    def test_parquet_input(self):
        parquet = Path(self.temp.name) / "trips.parquet"
        pq.write_table(pa.Table.from_pylist(list(source_rows(TRIPS))), parquet)
        self.assertEqual(json.loads((self.run_fixture(parquet) / "quality_report.json").read_text())["gold_pickups"], 4)

    def test_schema_failure_does_not_publish(self):
        bad = Path(self.temp.name) / "broken.csv"
        bad.write_text("wrong_column\nx\n")
        with self.assertRaisesRegex(ValueError, "Missing source columns"):
            self.run_fixture(bad)
        self.assertEqual(list(self.output.iterdir()), [])

    def test_negative_amount_not_rejected(self):
        rows = list(source_rows(TRIPS))
        record, errors = normalize(rows[2], 3, {1, 2, 3})
        self.assertEqual(errors, [])
        self.assertEqual(record["total_amount_usd"], "-12.00")


if __name__ == "__main__":
    unittest.main()
