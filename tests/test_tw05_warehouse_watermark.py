from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

import pandas as pd

from src.warehouse.db import INIT_SQL_PATH, PostgresConfig
from src.warehouse.load_bronze import (
    BRONZE_TABLE_SPECS,
    discover_available_snapshots,
    load_pending_snapshots,
    prepare_table_records,
)


class FakePostgresConnection:
    """In-memory mock PostgreSQL connection tracking watermark state & transactions."""

    def __init__(self, fail_on_snapshot: str | None = None) -> None:
        self.fail_on_snapshot = fail_on_snapshot
        self.completed: set[str] = set()
        self.failed: dict[str, str] = {}
        self.pending_completed: set[str] = set()
        self.pending_rows: dict[tuple[str, str], int] = {}
        self.committed_rows: dict[tuple[str, str], int] = {}
        self.rollbacks = 0
        self.commits = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1
        self.completed.update(self.pending_completed)
        self.pending_completed.clear()
        self.committed_rows.update(self.pending_rows)
        self.pending_rows.clear()

    def rollback(self) -> None:
        self.rollbacks += 1
        self.pending_completed.clear()
        self.pending_rows.clear()


class FakeCursor:
    def __init__(self, conn: FakePostgresConnection) -> None:
        self.conn = conn
        self._results: list[tuple[str]] = []

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        pass

    def execute(self, sql: str, params=None) -> None:
        normalized = " ".join(sql.split())
        if normalized.startswith("SELECT snapshot_id FROM meta.ingestion_runs"):
            self._results = [(sid,) for sid in sorted(self.conn.completed)]
        elif "SET status = 'completed'" in normalized and params:
            snap_id = params[-1]
            self.conn.pending_completed.add(snap_id)
        elif "SET status = 'failed'" in normalized and params:
            err_msg, snap_id = params[0], params[1]
            self.conn.failed[snap_id] = err_msg
        elif normalized.startswith("DELETE FROM ") and params:
            table_name = normalized.split()[2]
            snap_id = params[0]
            self.conn.pending_rows[(snap_id, table_name)] = 0

    def executemany(self, sql: str, records: list[tuple]) -> None:
        normalized = " ".join(sql.split())
        table_name = normalized.split()[2]
        snap_id = records[0][0]
        if self.conn.fail_on_snapshot == snap_id and table_name == "bronze.raw_videos":
            raise RuntimeError("Simulated DB failure on videos insert")
        self.conn.pending_rows[(snap_id, table_name)] = len(records)

    def fetchall(self) -> list[tuple[str]]:
        return self._results


class TestTW05WarehouseAndWatermark(unittest.TestCase):
    """Acceptance tests for TW-05: Docker Postgres DDL, JSONB/NULL prep & Watermark Loader."""

    def test_01_ddl_and_docker_compose_completeness(self) -> None:
        """Verify Medallion schemas, meta.ingestion_runs & 5 bronze tables exist in SQL DDL."""
        self.assertTrue(INIT_SQL_PATH.exists())
        ddl = INIT_SQL_PATH.read_text(encoding="utf-8")
        for schema in ("meta", "bronze", "silver", "gold"):
            self.assertIn(f"CREATE SCHEMA IF NOT EXISTS {schema};", ddl)
        for table in (
            "meta.ingestion_runs",
            "bronze.raw_streams",
            "bronze.raw_creators",
            "bronze.raw_games",
            "bronze.raw_channels",
            "bronze.raw_videos",
        ):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {table}", ddl)

        compose_path = INIT_SQL_PATH.parents[2] / "docker-compose.yml"
        self.assertTrue(compose_path.exists())
        self.assertIn("postgres:16-alpine", compose_path.read_text(encoding="utf-8"))

        cfg = PostgresConfig(user="u", password="p@1", host="db", port=5432, database="tw")
        self.assertEqual(cfg.sqlalchemy_url(), "postgresql+psycopg2://u:p%401@db:5432/tw")

    def test_02_snapshot_discovery_prefers_bronze_parquet_over_csv(self) -> None:
        """Verify discovery prefers Parquet partition when both Parquet and CSV exist."""
        with tempfile.TemporaryDirectory() as tmpdir:
            raw_dir = Path(tmpdir) / "raw" / "snapshots"
            bronze_dir = Path(tmpdir) / "bronze"

            # Snapshot 1 exists in BOTH raw CSV and bronze Parquet -> must pick bronze_parquet
            (raw_dir / "20261201_071302Z").mkdir(parents=True)
            (raw_dir / "20261201_071302Z" / "streams.csv").write_text("id\n1\n", encoding="utf-8")
            p1 = bronze_dir / "dt=2026-12-01" / "snapshot_id=20261201_071302Z"
            p1.mkdir(parents=True)
            (p1 / "streams.parquet").write_bytes(b"PAR1")

            # Snapshot 2 exists ONLY in raw CSV -> must fallback to raw_csv
            (raw_dir / "20261209_100741Z").mkdir(parents=True)
            (raw_dir / "20261209_100741Z" / "streams.csv").write_text("id\n2\n", encoding="utf-8")

            sources = discover_available_snapshots(
                bronze_root=bronze_dir,
                raw_snapshots_dir=raw_dir,
            )
            self.assertEqual(len(sources), 2)
            self.assertEqual(sources[0].snapshot_id, "20261201_071302Z")
            self.assertEqual(sources[0].source_type, "bronze_parquet")
            self.assertEqual(sources[1].snapshot_id, "20261209_100741Z")
            self.assertEqual(sources[1].source_type, "raw_csv")

    def test_03_sql_record_serialization_jsonb_and_nullable_followers(self) -> None:
        """Verify JSONB encoding, PK deduplication, and SQL NULL vs 0 preservation."""
        channels_spec = next(s for s in BRONZE_TABLE_SPECS if s.dataset_name == "channels")
        df = pd.DataFrame(
            {
                "broadcaster_id": ["10", "10", "20", "30"],
                "broadcaster_login": ["old_dup", "shaka", "unsampled_ch", "new_zero_ch"],
                "delay": ["0", "15", "0", "0"],
                "tags": ["[]", "['日本語', 'Drops有効']", "[]", "[]"],
                "content_classification_labels": ["[]", "['MatureGame']", "", "[]"],
                "is_branded_content": ["False", "True", "False", "False"],
                "follower_count": ["100", "1707994", "", "0"],
                "follower_sampled": ["True", "True", "False", "True"],
                "collected_at": ["", "2026-12-09T10:08:25Z", "", "2026-12-09T10:08:25Z"],
            }
        )
        records = prepare_table_records(df, channels_spec, snapshot_id="20261209_100741Z")
        self.assertEqual(len(records), 3, "Duplicate broadcaster_id='10' must keep latest row!")

        col_idx = {c: i for i, c in enumerate(channels_spec.columns)}
        by_bid = {r[col_idx["broadcaster_id"]]: r for r in records}

        # Sampled channel '10'
        self.assertEqual(by_bid["10"][col_idx["broadcaster_login"]], "shaka")
        self.assertEqual(by_bid["10"][col_idx["follower_count"]], 1707994)
        self.assertEqual(
            json.loads(by_bid["10"][col_idx["tags"]]),
            ["日本語", "Drops有効"],
        )

        # Unsampled channel '20' -> follower_count and empty timestamp MUST be None (SQL NULL)
        self.assertIsNone(by_bid["20"][col_idx["follower_count"]])
        self.assertIs(by_bid["20"][col_idx["follower_sampled"]], False)
        self.assertIsNone(by_bid["20"][col_idx["collected_at"]])

        # Genuine 0-follower channel '30' -> follower_count MUST stay integer 0
        self.assertEqual(by_bid["30"][col_idx["follower_count"]], 0)

    def test_04_incremental_watermark_skip_and_atomic_rollback(self) -> None:
        """Verify incremental skipping of completed snapshots and rollback on partial error."""
        with tempfile.TemporaryDirectory() as tmpdir:
            raw_dir = Path(tmpdir) / "raw" / "snapshots"
            bronze_dir = Path(tmpdir) / "bronze"

            for sid in ("20261201_071302Z", "20261209_100741Z"):
                fdir = raw_dir / sid
                fdir.mkdir(parents=True)
                pd.DataFrame({"id": ["s1", "s2"], "viewer_count": ["100", "200"]}).to_csv(
                    fdir / "streams.csv", index=False
                )
                pd.DataFrame({"id": ["v1"], "duration": ["1h2m3s"]}).to_csv(
                    fdir / "videos.csv", index=False
                )

            conn = FakePostgresConnection()
            loaded_first = load_pending_snapshots(
                conn, bronze_root=bronze_dir, raw_snapshots_dir=raw_dir
            )
            self.assertEqual(loaded_first, 2)
            self.assertEqual(conn.completed, {"20261201_071302Z", "20261209_100741Z"})
            self.assertEqual(
                conn.committed_rows[("20261209_100741Z", "bronze.raw_streams")], 2
            )

            # Second run must skip both completed snapshots (Incremental Watermark!)
            loaded_second = load_pending_snapshots(
                conn, bronze_root=bronze_dir, raw_snapshots_dir=raw_dir
            )
            self.assertEqual(loaded_second, 0)

            # Force reload re-processes cleanly
            loaded_forced = load_pending_snapshots(
                conn,
                bronze_root=bronze_dir,
                raw_snapshots_dir=raw_dir,
                force_reload=True,
            )
            self.assertEqual(loaded_forced, 2)

            # Partial failure on videos must rollback streams and mark 'failed'
            failing_conn = FakePostgresConnection(fail_on_snapshot="20261201_071302Z")
            with self.assertRaises(RuntimeError):
                load_pending_snapshots(
                    failing_conn, bronze_root=bronze_dir, raw_snapshots_dir=raw_dir
                )
            self.assertEqual(failing_conn.rollbacks, 1)
            self.assertIn("20261201_071302Z", failing_conn.failed)
            self.assertEqual(len(failing_conn.committed_rows), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
