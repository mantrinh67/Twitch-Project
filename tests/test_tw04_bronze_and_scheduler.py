from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import pandas as pd

from src.ingestion import bronze_storage as bs
from src.ingestion.scheduler import (
    DEFAULT_DAILY_SLOTS,
    compute_next_slot_run,
    parse_daily_slots,
)


class TestTW04BronzeAndScheduler(unittest.TestCase):
    """Acceptance tests for TW-04: Partitioned Bronze Parquet, Backfill & Multi-TZ Scheduler."""

    def test_01_hive_partition_path_and_schema_normalization(self) -> None:
        """Verify Hive partition path and schema alignment between live API and legacy CSV."""
        snap_id = "20261209_095924Z"
        self.assertEqual(bs.extract_partition_date(snap_id), "2026-12-09")

        part_dir = bs.get_bronze_partition_dir(snap_id, bronze_root=Path("/lake/bronze"))
        self.assertEqual(
            part_dir.parts[-2:],
            ("dt=2026-12-09", "snapshot_id=20261209_095924Z"),
        )

        # Simulate legacy CSV-loaded stringified types mixed with nullable fields
        raw_df = pd.DataFrame(
            {
                "id": ["321387926622", "321684470240"],
                "game_id": ["32399.0", "0"],
                "viewer_count": ["15420", "85"],
                "follower_count": ["250000", None],
                "is_mature": ["False", "True"],
                "is_branded_content": ["true", "false"],
                "tags": ["['English', 'FPS']", "[]"],
                "content_classification_labels": [["MatureGame"], None],
            }
        )

        norm = bs.normalize_bronze_dataframe(raw_df, snapshot_id=snap_id)
        self.assertEqual(list(norm["game_id"]), ["32399", "0"])
        self.assertEqual(list(norm["viewer_count"]), [15420, 85])
        self.assertEqual(int(norm.loc[0, "follower_count"]), 250000)
        self.assertTrue(pd.isna(norm.loc[1, "follower_count"]))
        self.assertEqual(list(norm["is_mature"]), [False, True])
        self.assertEqual(list(norm["is_branded_content"]), [True, False])
        self.assertEqual(norm.loc[0, "tags"], ["English", "FPS"])
        self.assertEqual(norm.loc[1, "tags"], [])
        self.assertEqual(norm.loc[0, "content_classification_labels"], ["MatureGame"])
        self.assertEqual(norm.loc[1, "content_classification_labels"], [])
        self.assertEqual(list(norm["dt"]), ["2026-12-09", "2026-12-09"])

    def test_02_idempotent_backfill_and_manifest_commit(self) -> None:
        """Verify historical CSV snapshots backfill into Bronze partitions idempotently."""
        with tempfile.TemporaryDirectory() as tmpdir:
            raw_snaps = Path(tmpdir) / "raw" / "snapshots"
            bronze_root = Path(tmpdir) / "bronze"
            snap_folder = raw_snaps / "20261201_071302Z"
            snap_folder.mkdir(parents=True)

            pd.DataFrame(
                {
                    "id": ["101", "102"],
                    "user_id": ["10", "20"],
                    "game_id": ["32399.0", "509658"],
                    "viewer_count": ["500", "120"],
                    "tags": ["['English']", "['日本語']"],
                }
            ).to_csv(snap_folder / "streams.csv", index=False)

            pd.DataFrame(
                {
                    "id": ["10", "20"],
                    "login": ["alpha", "beta"],
                    "broadcaster_type": ["partner", "affiliate"],
                }
            ).to_csv(snap_folder / "creators.csv", index=False)

            real_engine = bs.detect_parquet_engine()
            if real_engine is not None:
                converted_1 = bs.backfill_raw_snapshots_to_bronze(
                    raw_snapshots_dir=raw_snaps,
                    bronze_root=bronze_root,
                )
                converted_2 = bs.backfill_raw_snapshots_to_bronze(
                    raw_snapshots_dir=raw_snaps,
                    bronze_root=bronze_root,
                )
            else:
                # Also verify clear ImportError when engine is absent, then test full flow via mock
                with self.assertRaises(ImportError):
                    bs.write_bronze_parquet(
                        pd.DataFrame({"id": ["1"]}),
                        "streams",
                        "20261201_071302Z",
                        bronze_root=bronze_root,
                    )

                def fake_to_parquet(self_df, path, engine=None, compression=None, index=False):
                    Path(path).write_bytes(b"PAR1_MOCK_SNAPPY_BYTES")

                with (
                    mock.patch.object(bs, "detect_parquet_engine", return_value="pyarrow"),
                    mock.patch.object(pd.DataFrame, "to_parquet", autospec=True, side_effect=fake_to_parquet),
                ):
                    converted_1 = bs.backfill_raw_snapshots_to_bronze(
                        raw_snapshots_dir=raw_snaps,
                        bronze_root=bronze_root,
                    )
                    converted_2 = bs.backfill_raw_snapshots_to_bronze(
                        raw_snapshots_dir=raw_snaps,
                        bronze_root=bronze_root,
                    )

            self.assertEqual(converted_1, 1)
            self.assertEqual(converted_2, 0, "Second run must skip already-committed snapshot!")

            part_dir = bronze_root / "dt=2026-12-01" / "snapshot_id=20261201_071302Z"
            self.assertTrue((part_dir / "streams.parquet").exists())
            self.assertTrue((part_dir / "creators.parquet").exists())
            manifest = json.loads((part_dir / "_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["snapshot_id"], "20261201_071302Z")
            self.assertEqual(manifest["dt"], "2026-12-01")
            self.assertEqual(manifest["tables"]["streams"]["rows"], 2)
            self.assertEqual(manifest["tables"]["creators"]["rows"], 2)

    def test_03_multi_timezone_scheduler_slot_calculation(self) -> None:
        """Verify 6-slot 24h schedule covers global windows and handles midnight rollover."""
        slots = parse_daily_slots(DEFAULT_DAILY_SLOTS)
        self.assertEqual(
            slots,
            [(0, 0), (4, 0), (8, 0), (12, 0), (16, 0), (20, 0)],
        )

        # Afternoon 17:10 -> next slot must be 20:00 same day (2h 50m = 10200s)
        now_afternoon = datetime(2026, 12, 9, 17, 10, 0, tzinfo=timezone.utc)
        next_dt, delay = compute_next_slot_run(now_afternoon, slots)
        self.assertEqual((next_dt.hour, next_dt.minute, next_dt.day), (20, 0, 9))
        self.assertEqual(delay, 10200.0)

        # Late evening 21:30 -> next slot must roll over to 00:00 next day (2h 30m = 9000s)
        now_late = datetime(2026, 12, 9, 21, 30, 0, tzinfo=timezone.utc)
        next_dt_roll, delay_roll = compute_next_slot_run(now_late, slots)
        self.assertEqual((next_dt_roll.hour, next_dt_roll.minute, next_dt_roll.day), (0, 0, 10))
        self.assertEqual(delay_roll, 9000.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
