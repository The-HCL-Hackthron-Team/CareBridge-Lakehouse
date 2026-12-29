from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Any

from carebridge.core import Lakehouse, SchemaDriftError
from carebridge.generate import (
    BATCH_ONE_DATE,
    BATCH_TWO_DATE,
    generate_sources,
)


ROOT = Path(__file__).resolve().parent.parent


def _show(value: Any) -> None:
    print(json.dumps(value, indent=2, default=str))


def _demo(lakehouse: Lakehouse, retries: int) -> None:
    counts = generate_sources(lakehouse.root)
    print("Generated sample counts:")
    _show(counts)
    print("B001 full load:")
    _show(lakehouse.ingest_batch(BATCH_ONE_DATE, "B001", retries=retries))
    print("B002 incremental load:")
    _show(lakehouse.ingest_batch(BATCH_TWO_DATE, "B002", retries=retries))
    print("Watermarks and ingestion run log:")
    _show(lakehouse.status())


def _watermark_drill(lakehouse: Lakehouse) -> None:
    source = "billing"
    ingest_date = "2026-06-03"
    batch_id = "B003"
    original = lakehouse.source_path(source, BATCH_TWO_DATE, "B002")
    if not original.is_file():
        generate_sources(lakehouse.root)
    destination = lakehouse.source_path(source, ingest_date, batch_id)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with original.open(newline="", encoding="utf-8-sig") as source_handle:
        reader = csv.DictReader(source_handle)
        fields = list(reader.fieldnames or [])
        rows = list(reader)
    for row in rows:
        row["updated_at"] = "2026-06-03 09:00:00"
    with destination.open("w", newline="", encoding="utf-8") as destination_handle:
        writer = csv.DictWriter(destination_handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    try:
        lakehouse.ingest(source, ingest_date, batch_id, retries=2, fail=True)
    except RuntimeError as error:
        print(f"Expected failed attempts: {error}")
    print("No B003 watermark should exist yet:")
    _show(lakehouse.query_watermarks_for_batch(batch_id))
    print("Recovering batch:")
    _show(lakehouse.ingest(source, ingest_date, batch_id))


def _schema_drift_drill(lakehouse: Lakehouse) -> None:
    source = "billing"
    ingest_date = "2026-06-04"
    batch_id = "B004"
    original = lakehouse.source_path(source, BATCH_TWO_DATE, "B002")
    if not original.is_file():
        generate_sources(lakehouse.root)
    destination = lakehouse.source_path(source, ingest_date, batch_id)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with original.open(newline="", encoding="utf-8-sig") as source_handle:
        reader = csv.DictReader(source_handle)
        columns = ["net_amt" if column == "net_amount" else column for column in reader.fieldnames or []]
        rows = list(reader)
    with destination.open("w", newline="", encoding="utf-8") as destination_handle:
        writer = csv.DictWriter(destination_handle, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            row["net_amt"] = row.pop("net_amount")
            writer.writerow(row)
    try:
        lakehouse.ingest(source, ingest_date, batch_id)
    except SchemaDriftError as error:
        print(f"Expected schema-drift failure: {error}")
        return
    raise RuntimeError("Schema drift drill unexpectedly loaded the changed file")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="carebridge",
        description="Member 1 local equivalent: storage, synthetic data, and ingestion.",
    )
    parser.add_argument("--root", type=Path, default=ROOT, help="project root")
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate", help="generate fixed-seed synthetic B001/B002 files")
    generate.add_argument("--seed", type=int, default=8)

    ingest = commands.add_parser("ingest", help="ingest configured sources from a landing batch")
    ingest.add_argument("--date", required=True, help="ingest_date partition, e.g. 2026-06-01")
    ingest.add_argument("--batch", required=True, help="batch_id partition, e.g. B001")
    ingest.add_argument("--source", help="ingest one configured source only")
    ingest.add_argument("--retries", type=int, default=2)
    ingest.add_argument("--fail", action="store_true", help="inject failure before Bronze write")

    run = commands.add_parser("demo", help="generate B001/B002 and run full then incremental ingestion")
    run.add_argument("--retries", type=int, default=2)

    commands.add_parser("status", help="show run_log, watermarks, and source manifest")
    commands.add_parser("drill-watermark", help="prove failed batch does not advance its watermark")
    commands.add_parser("drill-schema", help="prove renamed required column is rejected")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    lakehouse = Lakehouse(args.root)
    try:
        if args.command == "generate":
            _show(generate_sources(lakehouse.root, args.seed))
        elif args.command == "ingest":
            if args.retries < 1:
                raise ValueError("--retries must be at least one")
            if args.fail and not args.source:
                raise ValueError("--fail requires --source so the failing source is explicit")
            if args.fail and args.source:
                _show(lakehouse.ingest(
                    args.source, args.date, args.batch, retries=args.retries, fail=True,
                ))
            elif args.source:
                _show(lakehouse.ingest(
                    args.source, args.date, args.batch, retries=args.retries,
                ))
            else:
                _show(lakehouse.ingest_batch(args.date, args.batch, retries=args.retries))
        elif args.command == "demo":
            _demo(lakehouse, args.retries)
        elif args.command == "status":
            _show(lakehouse.status())
        elif args.command == "drill-watermark":
            _watermark_drill(lakehouse)
        elif args.command == "drill-schema":
            _schema_drift_drill(lakehouse)
    except (FileNotFoundError, KeyError, SchemaDriftError, ValueError, RuntimeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
