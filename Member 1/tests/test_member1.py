from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

from carebridge.core import Lakehouse, SchemaDriftError
from carebridge.generate import generate_sources


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def new_lakehouse():
    directory = tempfile.TemporaryDirectory()
    root = Path(directory.name)
    (root / "config").mkdir()
    for name in ("sources.json", "adf_pipeline.json"):
        (root / "config" / name).write_bytes((PROJECT_ROOT / "config" / name).read_bytes())
    return directory, Lakehouse(root)


class MemberOneTests(unittest.TestCase):
    def test_fixed_seed_batch_counts_and_landing_layout(self) -> None:
        directory, lakehouse = new_lakehouse()
        try:
            counts = generate_sources(lakehouse.root)
            self.assertEqual(counts["B001"], {
                "clinics": 10, "patients": 4040, "appointments": 15703,
                "visits": 12405, "billing": 7001, "payments": 6275,
            })
            self.assertEqual(counts["B002"], {
                "patients": 50, "appointments": 320, "billing": 100,
            })
            self.assertEqual(counts["CDC"], {"cdc_changes": 223})
            path = lakehouse.source_path("billing", "2026-06-01", "B001")
            self.assertTrue(path.is_file())
            self.assertEqual(
                path.relative_to(lakehouse.landing_dir).parts[:3],
                ("source=billing", "ingest_date=2026-06-01", "batch_id=B001"),
            )
            replay = generate_sources(lakehouse.root)
            self.assertEqual(replay, counts)
            original_bytes = path.read_bytes()
            path.write_bytes(original_bytes + b"\n")
            with self.assertRaises(FileExistsError):
                generate_sources(lakehouse.root)
            self.assertEqual(path.read_bytes(), original_bytes + b"\n")
        finally:
            directory.cleanup()

    def test_metadata_driven_full_and_incremental_ingestion(self) -> None:
        directory, lakehouse = new_lakehouse()
        try:
            generate_sources(lakehouse.root)
            first = lakehouse.ingest_batch("2026-06-01", "B001")
            second = lakehouse.ingest_batch("2026-06-02", "B002")
            self.assertEqual(len([r for r in first if r["status"] == "SUCCESS"]), 6)
            self.assertEqual(len([r for r in second if r["status"] == "SUCCESS"]), 3)
            self.assertEqual(
                lakehouse.ingest("patients", "2026-06-01", "B001")["status"],
                "SKIPPED",
            )
            with lakehouse.connect() as connection:
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM bronze_patients WHERE batch_id = 'B001'"
                ).fetchone()[0], 4040)
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM bronze_patients WHERE batch_id = 'B002'"
                ).fetchone()[0], 50)
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM bronze_appointments WHERE batch_id = 'B002'"
                ).fetchone()[0], 300)
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM bronze_billing WHERE batch_id = 'B002'"
                ).fetchone()[0], 100)
                payload = json.loads(connection.execute(
                    "SELECT record_json FROM bronze_patients WHERE batch_id = 'B001' LIMIT 1"
                ).fetchone()[0])
                self.assertTrue(all(isinstance(value, str) for value in payload.values()))
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM watermarks"
                ).fetchone()[0], 8)
        finally:
            directory.cleanup()

    def test_failed_attempt_does_not_commit_watermark_and_recovers(self) -> None:
        directory, lakehouse = new_lakehouse()
        try:
            generate_sources(lakehouse.root)
            lakehouse.ingest("billing", "2026-06-01", "B001")
            source = lakehouse.source_path("billing", "2026-06-02", "B002")
            fields = lakehouse.config["billing"]["columns"]
            with source.open(newline="", encoding="utf-8-sig") as source_handle:
                rows = [
                    dict(row, updated_at="2026-06-03 09:00:00")
                    for row in csv.DictReader(source_handle)
                ]
            future_file = lakehouse.source_path("billing", "2026-06-03", "B003")
            future_file.parent.mkdir(parents=True, exist_ok=True)
            with future_file.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows)

            with self.assertRaisesRegex(RuntimeError, "Injected failure"):
                lakehouse.ingest("billing", "2026-06-03", "B003", fail=True)
            self.assertEqual(lakehouse.query_watermarks_for_batch("B003"), [])
            with lakehouse.connect() as connection:
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM bronze_billing WHERE batch_id = 'B003'"
                ).fetchone()[0], 0)
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM run_log WHERE batch_id = 'B003' AND status = 'FAILED'"
                ).fetchone()[0], 2)

            recovered = lakehouse.ingest("billing", "2026-06-03", "B003")
            self.assertEqual(recovered["status"], "SUCCESS")
            self.assertEqual(recovered["rows_written"], 100)
            self.assertEqual(len(lakehouse.query_watermarks_for_batch("B003")), 1)
        finally:
            directory.cleanup()

    def test_renamed_required_column_is_rejected_without_watermark(self) -> None:
        directory, lakehouse = new_lakehouse()
        try:
            generate_sources(lakehouse.root)
            original = lakehouse.source_path("billing", "2026-06-02", "B002")
            destination = lakehouse.source_path("billing", "2026-06-04", "B004")
            destination.parent.mkdir(parents=True, exist_ok=True)
            with original.open(newline="", encoding="utf-8-sig") as handle:
                reader = csv.DictReader(handle)
                fields = ["net_amt" if name == "net_amount" else name for name in reader.fieldnames or []]
                rows = list(reader)
            with destination.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=fields)
                writer.writeheader()
                for row in rows:
                    row["net_amt"] = row.pop("net_amount")
                    writer.writerow(row)
            with self.assertRaisesRegex(SchemaDriftError, "net_amount"):
                lakehouse.ingest("billing", "2026-06-04", "B004")
            self.assertEqual(lakehouse.query_watermarks_for_batch("B004"), [])
            with lakehouse.connect() as connection:
                self.assertEqual(connection.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'bronze_billing'"
                ).fetchone()[0], 0)
                row = connection.execute(
                    "SELECT status, error FROM run_log WHERE batch_id = 'B004'"
                ).fetchone()
                self.assertEqual(row["status"], "FAILED")
                self.assertIn("net_amount", row["error"])
        finally:
            directory.cleanup()

    def test_metadata_and_adf_design_capture_parameterized_contract(self) -> None:
        metadata = json.loads((PROJECT_ROOT / "config" / "sources.json").read_text(encoding="utf-8"))
        adf = json.loads((PROJECT_ROOT / "config" / "adf_pipeline.json").read_text(encoding="utf-8"))
        self.assertEqual(adf["deployment_status"], "SIMULATED")
        self.assertEqual(adf["parameters"], ["ingest_date", "batch_id"])
        self.assertEqual(adf["copy"]["retry"], 2)
        self.assertEqual(set(adf["success_log_fields"]) - {"pipeline_run_id"}, {
            "source", "batch_id", "start_time", "end_time", "status",
            "rows_read", "rows_written", "checksum_sha256",
        })
        self.assertEqual(metadata["adf_demo_sources"], ["patients", "appointments", "billing"])
        self.assertEqual(metadata["sources"]["billing"]["watermark_column"], "updated_at")


if __name__ == "__main__":
    unittest.main()
