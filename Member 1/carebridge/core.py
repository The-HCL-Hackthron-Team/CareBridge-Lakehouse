from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class SchemaDriftError(ValueError):
    """A source file is missing one or more configured columns."""


class Lakehouse:
    """Local ADLS/ADF equivalent for Member 1 storage and ingestion tasks."""

    def __init__(self, root: Path, config_path: Path | None = None) -> None:
        self.root = root.resolve()
        self.config_path = config_path or self.root / "config" / "sources.json"
        self.config = json.loads(self.config_path.read_text(encoding="utf-8"))["sources"]
        self.landing_dir = self.root / "data" / "lake" / "landing"
        self.bronze_dir = self.root / "data" / "lake" / "bronze"
        self.state_path = self.bronze_dir / "ingestion_state.db"
        for directory in (
            self.landing_dir, self.bronze_dir,
            self.root / "data" / "lake" / "silver",
            self.root / "data" / "lake" / "gold",
        ):
            directory.mkdir(parents=True, exist_ok=True)
        self.initialize()

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.state_path)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def initialize(self) -> None:
        with self.connect() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS run_log (
                    run_id TEXT NOT NULL, source TEXT NOT NULL, batch_id TEXT NOT NULL,
                    start_time TEXT NOT NULL, end_time TEXT NOT NULL, status TEXT NOT NULL,
                    rows_read INTEGER NOT NULL, rows_written INTEGER NOT NULL,
                    attempt INTEGER NOT NULL, checksum_sha256 TEXT NOT NULL,
                    source_file TEXT NOT NULL, error TEXT NOT NULL,
                    PRIMARY KEY(run_id, attempt)
                );
                CREATE TABLE IF NOT EXISTS watermarks (
                    source TEXT NOT NULL, batch_id TEXT NOT NULL,
                    watermark TEXT NOT NULL, committed_at TEXT NOT NULL,
                    PRIMARY KEY(source, batch_id)
                );
                CREATE TABLE IF NOT EXISTS file_manifest (
                    source TEXT NOT NULL, batch_id TEXT NOT NULL,
                    source_file TEXT NOT NULL, checksum_sha256 TEXT NOT NULL,
                    ingested_at TEXT NOT NULL, status TEXT NOT NULL,
                    PRIMARY KEY(source, batch_id)
                );
                """
            )

    def source_path(self, source: str, ingest_date: str, batch_id: str) -> Path:
        if source not in self.config:
            raise KeyError(f"Source is not configured: {source}")
        return (
            self.landing_dir / f"source={source}" / f"ingest_date={ingest_date}"
            / f"batch_id={batch_id}" / f"{source}.csv"
        )

    @staticmethod
    def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
        with path.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            columns = list(reader.fieldnames or [])
            if not columns:
                raise SchemaDriftError("CSV has no header")
            return columns, [dict(row) for row in reader]

    def _latest_watermark(self, source: str) -> str | None:
        with self.connect() as connection:
            row = connection.execute(
                """SELECT watermark FROM watermarks WHERE source = ?
                ORDER BY committed_at DESC LIMIT 1""",
                (source,),
            ).fetchone()
            return row["watermark"] if row else None

    def _already_loaded(self, source: str, batch_id: str) -> bool:
        with self.connect() as connection:
            row = connection.execute(
                """SELECT 1 FROM run_log
                WHERE source = ? AND batch_id = ? AND status = 'SUCCESS' LIMIT 1""",
                (source, batch_id),
            ).fetchone()
            return row is not None

    def ingest(
        self, source: str, ingest_date: str, batch_id: str,
        *, retries: int = 2, fail: bool = False,
    ) -> dict[str, Any]:
        if retries < 1:
            raise ValueError("retries must be at least one")
        if source not in self.config:
            raise KeyError(f"Source is not configured: {source}")
        source_path = self.source_path(source, ingest_date, batch_id)
        if not source_path.is_file():
            return {"source": source, "batch_id": batch_id, "status": "MISSING", "rows_written": 0}
        if self._already_loaded(source, batch_id):
            return {"source": source, "batch_id": batch_id, "status": "SKIPPED", "rows_written": 0}

        specification = self.config[source]
        run_id = str(uuid.uuid4())
        raw_bytes = source_path.read_bytes()
        checksum = hashlib.sha256(raw_bytes).hexdigest()
        last_watermark = self._latest_watermark(source)

        for attempt in range(1, retries + 1):
            started = datetime.now(timezone.utc).isoformat()
            rows_read = rows_written = 0
            try:
                columns, rows = self._read_csv(source_path)
                missing = sorted(set(specification["columns"]) - set(columns))
                if missing:
                    raise SchemaDriftError(
                        f"Schema drift in {source}: missing required columns {missing}"
                    )
                rows_read = len(rows)
                watermark_column = specification.get("watermark_column")
                if specification["load_type"] == "incremental" and last_watermark and watermark_column:
                    rows = [
                        row for row in rows
                        if row.get(watermark_column, "") and row[watermark_column] > last_watermark
                    ]
                rows_written = len(rows)
                if fail:
                    raise RuntimeError("Injected failure before Bronze write")

                bronze_table = f"bronze_{source}"
                with self.connect() as connection:
                    connection.execute(
                        f"""CREATE TABLE IF NOT EXISTS {bronze_table} (
                            record_id INTEGER PRIMARY KEY AUTOINCREMENT,
                            batch_id TEXT NOT NULL, ingested_at TEXT NOT NULL,
                            source_file TEXT NOT NULL, record_json TEXT NOT NULL
                        )"""
                    )
                    connection.executemany(
                        f"""INSERT INTO {bronze_table}
                        (batch_id, ingested_at, source_file, record_json)
                        VALUES (?, ?, ?, ?)""",
                        [
                            (batch_id, started, str(source_path), json.dumps(row, sort_keys=True))
                            for row in rows
                        ],
                    )
                    if watermark_column and rows:
                        watermark = max(row[watermark_column] for row in rows)
                        connection.execute(
                            """INSERT OR REPLACE INTO watermarks
                            (source, batch_id, watermark, committed_at) VALUES (?, ?, ?, ?)""",
                            (source, batch_id, watermark, started),
                        )
                    connection.execute(
                        """INSERT OR REPLACE INTO file_manifest
                        (source, batch_id, source_file, checksum_sha256, ingested_at, status)
                        VALUES (?, ?, ?, ?, ?, 'RETAINED')""",
                        (source, batch_id, str(source_path), checksum, started),
                    )
                    connection.execute(
                        """INSERT INTO run_log
                        (run_id, source, batch_id, start_time, end_time, status,
                         rows_read, rows_written, attempt, checksum_sha256, source_file, error)
                        VALUES (?, ?, ?, ?, ?, 'SUCCESS', ?, ?, ?, ?, ?, '')""",
                        (run_id, source, batch_id, started, datetime.now(timezone.utc).isoformat(),
                         rows_read, rows_written, attempt, checksum, str(source_path)),
                    )
                return {
                    "run_id": run_id, "source": source, "batch_id": batch_id,
                    "status": "SUCCESS", "rows_read": rows_read,
                    "rows_written": rows_written, "attempt": attempt,
                    "checksum_sha256": checksum,
                }
            except Exception as error:
                ended = datetime.now(timezone.utc).isoformat()
                with self.connect() as connection:
                    connection.execute(
                        """INSERT INTO run_log
                        (run_id, source, batch_id, start_time, end_time, status,
                         rows_read, rows_written, attempt, checksum_sha256, source_file, error)
                        VALUES (?, ?, ?, ?, ?, 'FAILED', ?, 0, ?, ?, ?, ?)""",
                        (run_id, source, batch_id, started, ended, rows_read,
                         attempt, checksum, str(source_path), str(error)[:500]),
                    )
                if isinstance(error, SchemaDriftError) or attempt == retries:
                    raise
                time.sleep(min(0.05 * attempt, 0.1))
        raise RuntimeError("Ingestion retry loop exited unexpectedly")

    def ingest_batch(self, ingest_date: str, batch_id: str, *, retries: int = 2) -> list[dict[str, Any]]:
        return [
            self.ingest(source, ingest_date, batch_id, retries=retries)
            for source in self.config
        ]

    def status(self) -> dict[str, Any]:
        with self.connect() as connection:
            return {
                "run_log": [dict(row) for row in connection.execute(
                    "SELECT * FROM run_log ORDER BY start_time, attempt"
                )],
                "watermarks": [dict(row) for row in connection.execute(
                    "SELECT * FROM watermarks ORDER BY source, committed_at"
                )],
                "file_manifest": [dict(row) for row in connection.execute(
                    "SELECT * FROM file_manifest ORDER BY source, batch_id"
                )],
            }

    def query_watermarks_for_batch(self, batch_id: str) -> list[dict[str, Any]]:
        with self.connect() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM watermarks WHERE batch_id = ? ORDER BY source",
                (batch_id,),
            )]
