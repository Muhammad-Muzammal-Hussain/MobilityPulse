from __future__ import annotations
import argparse
from pathlib import Path
from .pipeline import run_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish a validated, traceable taxi pickup analysis batch")
    parser.add_argument("--input", type=Path, required=True, help="Local TLC-style CSV or Parquet file")
    parser.add_argument("--zones", type=Path, required=True, help="Taxi zone lookup CSV")
    parser.add_argument("--output", type=Path, default=Path("runs"))
    parser.add_argument("--source-kind", choices=["synthetic", "public_tlc"], required=True)
    args = parser.parse_args()
    published = run_pipeline(args.input, args.zones, args.output, source_kind=args.source_kind)
    print(f"Published run: {published}")
    print((published / "quality_report.json").read_text())


if __name__ == "__main__":
    main()
