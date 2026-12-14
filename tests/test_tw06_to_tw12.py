from __future__ import annotations

import json
from pathlib import Path
import unittest

import numpy as np
import pandas as pd

from src.dashboard.app import compute_lorenz_curve, load_dashboard_data
from src.ingestion.bronze_storage import _parse_list_cell
from src.orchestration.pipeline_flow import ORCHESTRATION_LOG, execute_twitch_dag
from src.processing.build_marts import (
    build_mart_game_market_structure,
    build_mart_stream_sessions,
    compute_gini,
    compute_hhi_pct_squared,
)
from src.processing.clean_data import clean_all_datasets, parse_tag_list
from src.warehouse.load_bronze import _serialize_jsonb_value
from src.processing.quality_checks import assert_quality_gate, load_processed_tables
from src.processing.research_stats import (
    NOTEBOOK_OUT_PATH,
    kruskal_wallis_test,
    mann_whitney_u_test,
)
from src.warehouse.load_gold import GOLD_DDL_PATH, build_scd2_creator_history


class TestTW06ToTW12EndToEnd(unittest.TestCase):
    """Acceptance tests covering TW-06 through TW-12."""

    def test_01_tw06_vod_noise_quarantine_and_feature_engineering(self) -> None:
        """Verify 404_processing & <5m VOD quarantine, exact views/hr, Drops/Esports & 1NF Tags."""
        raw = {
            "streams": pd.DataFrame(
                {
                    "id": ["s_live_1", "s_live_2"],
                    "snapshot_id": ["20261209_100000Z", "20261209_100000Z"],
                    "user_id": ["u1", "u2"],
                    "user_login": ["pro_cs", "chill_chat"],
                    "user_name": ["ProCS", "ChillChat"],
                    "game_id": ["32399.0", "509658"],
                    "game_name": ["Counter-Strike", "Just Chatting"],
                    "title": ["🔴 PGL Major BO3 [!DROPS] !sponsor 🔥🔥", "late night talk"],
                    "viewer_count": ["10000", "200"],
                    "language": ["EN", "ja"],
                    "is_mature": ["False", "True"],
                    "tags": ["['English', 'Esports', 'english']", "['日本語', 'Drops有効']"],
                    "started_at": ["2026-12-09T08:00:00Z", "2026-12-09T09:30:00Z"],
                    "collected_at": ["2026-12-09T10:00:00Z", "2026-12-09T10:00:00Z"],
                    "thumbnail_url": ["https://img/{width}x{height}.jpg", ""],
                }
            ),
            "creators": pd.DataFrame(
                {
                    "id": ["u1", "u2"],
                    "snapshot_id": ["20261209_100000Z", "20261209_100000Z"],
                    "login": ["pro_cs", "chill_chat"],
                    "display_name": ["ProCS", "ChillChat"],
                    "broadcaster_type": ["partner", ""],
                    "type": ["", ""],
                    "description": ["pro", "hi"],
                    "created_at": ["2020-01-01T00:00:00Z", "2024-01-01T00:00:00Z"],
                    "collected_at": ["2026-12-09T10:00:00Z", "2026-12-09T10:00:00Z"],
                    "profile_image_url": ["", ""],
                    "offline_image_url": ["", ""],
                }
            ),
            "games": pd.DataFrame(
                {
                    "id": ["32399", "509658"],
                    "name": ["Counter-Strike", "Just Chatting"],
                    "igdb_id": ["123", ""],
                    "box_art_url": ["", ""],
                    "collected_at": ["2026-12-09T10:00:00Z", "2026-12-09T10:00:00Z"],
                }
            ),
            "channels": pd.DataFrame(
                {
                    "snapshot_id": ["20261209_100000Z", "20261209_100000Z"],
                    "broadcaster_id": ["u1", "u2"],
                    "delay": ["60", "0"],
                    "is_branded_content": ["True", "False"],
                    "follower_count": ["500000", ""],
                    "content_classification_labels": ["[]", "['MatureGame']"],
                }
            ),
            "videos": pd.DataFrame(
                {
                    "id": ["v_recording", "v_short", "v_valid"],
                    "snapshot_id": ["20261209_100000Z"] * 3,
                    "stream_id": ["s_live_1", "s_old_1", "s_old_2"],
                    "user_id": ["u1", "u1", "u1"],
                    "user_login": ["pro_cs"] * 3,
                    "user_name": ["ProCS"] * 3,
                    "title": ["Live now", "Disconnect 15s", "Full Tournament Archive"],
                    "type": ["archive"] * 3,
                    "viewable": ["public"] * 3,
                    "language": ["en"] * 3,
                    "view_count": ["25", "15", "18000"],
                    "duration": ["2h0m0s", "15s", "6h0m0s"],
                    "created_at": ["2026-12-09T08:00:00Z", "2026-12-08T08:00:00Z", "2026-12-07T08:00:00Z"],
                    "published_at": ["2026-12-09T08:00:00Z", "2026-12-08T08:00:00Z", "2026-12-07T10:00:00Z"],
                    "collected_at": ["2026-12-09T10:00:00Z"] * 3,
                    "url": ["", "", ""],
                    "thumbnail_url": [
                        "https://vod-secure.twitch.tv/_404/404_processing_640x360.png",
                        "https://thumb/ok.jpg",
                        "https://thumb/valid.jpg",
                    ],
                }
            ),
        }

        cleaned = clean_all_datasets(raw)
        fs = cleaned["fact_streams"].set_index("stream_id")
        fv = cleaned["fact_videos"].set_index("video_id")
        dg = cleaned["dim_games"].set_index("game_id")
        bt = cleaned["bridge_stream_tags"]

        # Feature engineering checks
        self.assertTrue(bool(fs.loc["s_live_1", "has_drops"]))
        self.assertTrue(bool(fs.loc["s_live_2", "has_drops"]), "Japanese Drops有効 tag must trigger has_drops!")
        self.assertTrue(bool(fs.loc["s_live_1", "is_esports_broadcast"]))
        self.assertTrue(bool(fs.loc["s_live_1", "has_bot_commands"]))
        self.assertGreaterEqual(int(fs.loc["s_live_1", "emoji_count"]), 3)
        self.assertAlmostEqual(float(fs.loc["s_live_1", "live_engagement_rate"]), 0.02, places=5)

        # Gaming vs Non-Gaming IRL separation
        self.assertTrue(bool(dg.loc["32399", "is_gaming_category"]))
        self.assertFalse(bool(dg.loc["509658", "is_gaming_category"]))

        # 1NF Bridge Tags deduplicates case-insensitive 'English' & 'english' -> 2 unique tags on s_live_1
        self.assertEqual(len(bt[bt["stream_id"] == "s_live_1"]), 2)

        # PyArrow Parquet returns numpy.ndarray for list<string> columns — verify native handling!
        arr_tags = np.array(["English", "FPS", "DropsEnabled"])
        self.assertEqual(parse_tag_list(arr_tags), ["English", "FPS", "DropsEnabled"])
        self.assertEqual(_parse_list_cell(arr_tags), ["English", "FPS", "DropsEnabled"])
        self.assertEqual(json.loads(_serialize_jsonb_value(arr_tags)), ["English", "FPS", "DropsEnabled"])

        # VOD Noise Quarantine checks
        self.assertTrue(bool(fv.loc["v_recording", "is_live_recording"]))
        self.assertFalse(bool(fv.loc["v_recording", "is_valid_completed_vod"]))
        self.assertTrue(bool(fv.loc["v_short", "is_short_fragment"]))
        self.assertFalse(bool(fv.loc["v_short", "is_valid_completed_vod"]))
        # 15s clip with 15 views -> exact 3600.0 views/content-hour (NOT 0.0 rounding bug!)
        self.assertAlmostEqual(float(fv.loc["v_short", "views_per_content_hour"]), 3600.0, places=1)
        self.assertTrue(bool(fv.loc["v_valid", "is_valid_completed_vod"]))
        self.assertAlmostEqual(float(fv.loc["v_valid", "vod_age_days"]), 2.0, places=2)

    def test_02_tw07_scd_type_2_creator_promotion_history(self) -> None:
        """Verify SCD Type 2 expires old tier version and opens new current version on promotion."""
        self.assertTrue(GOLD_DDL_PATH.exists())
        snaps = pd.DataFrame(
            [
                {
                    "user_id": "777",
                    "login": "rising_star",
                    "display_name": "RisingStar",
                    "broadcaster_type": "affiliate",
                    "follower_count": 5000,
                    "follower_tier": "micro_1k_10k",
                    "collected_at": "2026-12-01T07:00:00Z",
                },
                {
                    "user_id": "777",
                    "login": "rising_star",
                    "display_name": "RisingStar",
                    "broadcaster_type": "affiliate",
                    "follower_count": 6200,  # Same tier -> SCD1 follower update, NO new SCD2 row!
                    "follower_tier": "micro_1k_10k",
                    "collected_at": "2026-12-05T07:00:00Z",
                },
                {
                    "user_id": "777",
                    "login": "rising_star",
                    "display_name": "RisingStar",
                    "broadcaster_type": "partner",  # Promoted to Partner -> MUST trigger SCD2!
                    "follower_count": 15000,
                    "follower_tier": "mid_10k_100k",
                    "collected_at": "2026-12-09T10:00:00Z",
                },
            ]
        )
        scd2 = build_scd2_creator_history(snaps)
        self.assertEqual(len(scd2), 2, "Must have 2 SCD2 versions (affiliate -> partner)")
        v1, v2 = scd2.iloc[0], scd2.iloc[1]
        self.assertEqual(v1["broadcaster_type"], "affiliate")
        self.assertFalse(bool(v1["is_current"]))
        self.assertEqual(int(v1["follower_count"]), 6200)
        self.assertEqual(v1["valid_to"], pd.Timestamp("2026-12-09T10:00:00Z"))

        self.assertEqual(v2["broadcaster_type"], "partner")
        self.assertTrue(bool(v2["is_current"]))
        self.assertTrue(pd.isna(v2["valid_to"]))

    def test_03_tw08_and_tw09_quality_gate_dbt_and_marts_math(self) -> None:
        """Verify Quality Gate on real Silver data, dbt models existence, and Gini/HHI/Session grain."""
        tables = load_processed_tables()
        checks = assert_quality_gate(tables)
        self.assertTrue(all(c.passed for c in checks))

        dbt_root = Path(__file__).resolve().parents[1] / "dbt_twitch"
        self.assertTrue((dbt_root / "dbt_project.yml").exists())
        self.assertTrue((dbt_root / "models" / "marts" / "mart_game_market_structure.sql").exists())

        # Exact Gini & HHI mathematical invariants
        self.assertEqual(compute_gini([100, 100, 100, 100]), 0.0)
        self.assertEqual(compute_hhi_pct_squared([500]), 10000.0)
        self.assertEqual(compute_hhi_pct_squared([100, 100, 100, 100]), 2500.0)

        # Anti-double-counting check: 2 snapshots of stream 's1' collapse into 1 session row
        dup_fs = pd.DataFrame(
            {
                "stream_id": ["s1", "s1"],
                "snapshot_id": ["snap_a", "snap_b"],
                "user_id": ["u1", "u1"],
                "user_login": ["u1", "u1"],
                "user_name": ["U1", "U1"],
                "game_id": ["32399", "32399"],
                "game_name": ["CS", "CS"],
                "language": ["en", "en"],
                "title": ["t", "t"],
                "viewer_count": [100, 300],
                "log_viewer_count": [4.6, 5.7],
                "follower_count": [1000, 1000],
                "follower_sampled": [True, True],
                "live_engagement_rate": [0.1, 0.3],
                "has_drops": [False, True],
                "is_branded_content": [False, False],
                "is_esports_broadcast": [False, False],
                "has_bot_commands": [False, False],
                "is_mature": [False, False],
                "emoji_count": [0, 0],
                "uppercase_ratio": [0.2, 0.2],
                "tag_count": [2, 2],
                "uptime_minutes": [10.0, 15.0],
                "started_at": ["2026-12-09T09:00:00Z", "2026-12-09T09:00:00Z"],
                "collected_at": ["2026-12-09T09:10:00Z", "2026-12-09T09:15:00Z"],
            }
        )
        sessions = build_mart_stream_sessions(dup_fs, pd.DataFrame(), pd.DataFrame())
        self.assertEqual(len(sessions), 1)
        self.assertEqual(int(sessions.loc[0, "observed_snapshots"]), 2)
        self.assertEqual(int(sessions.loc[0, "peak_viewers"]), 300)
        self.assertEqual(float(sessions.loc[0, "avg_viewers"]), 200.0)

        g_mart = build_mart_game_market_structure(dup_fs, pd.DataFrame())
        self.assertEqual(len(g_mart), 1)
        self.assertEqual(float(g_mart.loc[0, "avg_active_channels"]), 1.0)

    def test_04_tw10_tw11_tw12_research_orchestration_and_dashboard(self) -> None:
        """Verify statistical tests, executed research notebook, DAG telemetry & dashboard loader."""
        mw = mann_whitney_u_test([100, 110, 120, 130], [10, 12, 14, 16])
        self.assertLess(mw["p_value"], 0.05)
        kw = kruskal_wallis_test({"a": pd.Series([1, 2, 3]), "b": pd.Series([50, 60, 70])})
        self.assertLess(kw["p_value"], 0.05)

        self.assertTrue(NOTEBOOK_OUT_PATH.exists())
        nb = json.loads(NOTEBOOK_OUT_PATH.read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(nb["cells"]), 8)

        # Execute Orchestration DAG locally (Silver -> DQ -> Marts -> Research)
        telemetry = execute_twitch_dag(skip_ingest=True, skip_db=True, run_dbt=False)
        self.assertEqual(telemetry["status"], "completed")
        self.assertGreaterEqual(telemetry["stages"]["quality_checks_passed"], 10)
        self.assertTrue(ORCHESTRATION_LOG.exists())

        # Dashboard offline Gold Mart loader & Lorenz curve builder
        dash_data, label = load_dashboard_data(prefer_postgres=False)
        self.assertIn("Local Gold Marts", label)
        self.assertGreater(len(dash_data["sessions"]), 1000)
        lorenz = compute_lorenz_curve(dash_data["sessions"]["avg_viewers"])
        self.assertAlmostEqual(float(lorenz["cum_viewers_pct"].iloc[-1]), 100.0, places=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
