from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

from src.ingestion import run_ingestion as runner
from src.ingestion import twitch_client as tc
from src.ingestion.collect_channels import (
    CHANNELS_URL,
    FOLLOWERS_URL,
    collect_channels,
)


class TestTW03ChannelEnrichment(unittest.TestCase):
    """Acceptance tests for TW-03: /helix/channels & /helix/channels/followers enrichment."""

    def setUp(self) -> None:
        tc._access_token = "cached_valid_token"
        tc._token_expires_at = time.time() + 3600

    def test_01_batch_channels_and_nullable_stratified_followers(self) -> None:
        """Verify 100% channels get branded/labels while unsampled followers remain NA (not fake 0)."""
        all_uids = [str(i) for i in range(1, 251)]  # 250 creators -> 3 batches of 100/100/50
        sampled_follower_uids = ["1", "2", "150", "missing_user", "zero_follower_user"]
        all_uids.append("zero_follower_user")

        with tc.TwitchHelixClient(max_workers=4) as client:
            def fake_get(url, params=None, headers=None, timeout=15):
                resp = mock.MagicMock()
                resp.headers = {"Ratelimit-Remaining": "750", "Ratelimit-Reset": "0"}

                if url == CHANNELS_URL:
                    resp.status_code = 200
                    ids = [uid for _, uid in (params or [])]
                    resp.json.return_value = {
                        "data": [
                            {
                                "broadcaster_id": uid,
                                "broadcaster_login": f"user_{uid}",
                                "broadcaster_name": f"User_{uid}",
                                "broadcaster_language": "en",
                                "game_id": "32399",
                                "game_name": "Counter-Strike",
                                "title": f"Stream {uid}",
                                "delay": 15 if uid == "1" else 0,
                                "tags": ["English", "Esports"],
                                "content_classification_labels": (
                                    ["MatureGame"] if uid == "2" else []
                                ),
                                "is_branded_content": uid == "1",
                            }
                            for uid in ids
                        ]
                    }
                    return resp

                if url == FOLLOWERS_URL:
                    uid = params.get("broadcaster_id") if isinstance(params, dict) else ""
                    if uid == "missing_user":
                        resp.status_code = 404
                        return resp
                    resp.status_code = 200
                    total = 0 if uid == "zero_follower_user" else int(uid) * 1000
                    resp.json.return_value = {"total": total, "data": [], "pagination": {}}
                    return resp

                raise AssertionError(f"Unexpected URL: {url}")

            with mock.patch.object(client._session, "get", side_effect=fake_get):
                df = collect_channels(
                    all_uids,
                    follower_user_ids=sampled_follower_uids,
                    fetch_followers=True,
                    client=client,
                )

        # All 251 channels must have metadata
        self.assertEqual(len(df), 251)
        by_id = df.set_index("broadcaster_id")

        # Branded content, delay, and classification labels preserved
        self.assertTrue(bool(by_id.loc["1", "is_branded_content"]))
        self.assertEqual(int(by_id.loc["1", "delay"]), 15)
        self.assertEqual(by_id.loc["2", "content_classification_labels"], ["MatureGame"])

        # Sampled creators get exact follower_count (including genuine 0 followers!)
        self.assertEqual(int(by_id.loc["1", "follower_count"]), 1000)
        self.assertTrue(bool(by_id.loc["1", "follower_sampled"]))
        self.assertEqual(int(by_id.loc["150", "follower_count"]), 150000)
        self.assertEqual(int(by_id.loc["zero_follower_user", "follower_count"]), 0)
        self.assertTrue(bool(by_id.loc["zero_follower_user", "follower_sampled"]))

        # Unsampled creators MUST be pd.NA (NOT 0!) with follower_sampled == False
        self.assertTrue(pd.isna(by_id.loc["99", "follower_count"]))
        self.assertFalse(bool(by_id.loc["99", "follower_sampled"]))

    def test_02_full_mode_queries_100_percent_creators_for_followers_and_vods(self) -> None:
        """Verify run_pipeline(mode='full') queries 100% of live creators for both followers and VODs."""
        follower_queried: list[str] = []
        vod_queried: list[str] = []

        def fake_get(url, params=None, headers=None, timeout=15):
            resp = mock.MagicMock()
            resp.status_code = 200
            resp.headers = {"Ratelimit-Remaining": "750", "Ratelimit-Reset": "0"}

            if "helix/streams" in url:
                rows = [
                    {"id": f"s_{i}", "user_id": str(i), "game_id": "100", "viewer_count": 500 - i}
                    for i in range(1, 31)
                ]
                resp.json.return_value = {"data": rows, "pagination": {}}
            elif "helix/users" in url:
                ids = [uid for _, uid in (params or [])]
                tiers = ["partner", "affiliate", ""]
                resp.json.return_value = {
                    "data": [
                        {"id": uid, "login": f"u_{uid}", "broadcaster_type": tiers[int(uid) % 3]}
                        for uid in ids
                    ]
                }
            elif "helix/games" in url:
                resp.json.return_value = {"data": [{"id": "100", "name": "GameA"}]}
            elif "helix/channels/followers" in url:
                uid = params["broadcaster_id"]
                follower_queried.append(uid)
                resp.json.return_value = {"total": 5000, "data": []}
            elif "helix/channels" in url:
                ids = [uid for _, uid in (params or [])]
                resp.json.return_value = {
                    "data": [
                        {
                            "broadcaster_id": uid,
                            "is_branded_content": False,
                            "content_classification_labels": [],
                            "delay": 0,
                        }
                        for uid in ids
                    ]
                }
            elif "helix/videos" in url:
                uid = params["user_id"]
                vod_queried.append(uid)
                resp.json.return_value = {"data": [{"id": f"v_{uid}", "user_id": uid}]}
            return resp

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_raw = Path(tmpdir) / "raw"
            tmp_snap = tmp_raw / "snapshots"
            tmp_bronze = Path(tmpdir) / "bronze"
            with (
                mock.patch.object(runner, "RAW_DIR", tmp_raw),
                mock.patch.object(runner, "SNAPSHOTS_DIR", tmp_snap),
                mock.patch.object(runner, "BRONZE_DIR", tmp_bronze),
                mock.patch.object(tc.requests.Session, "get", side_effect=fake_get),
            ):
                runner.run_pipeline(
                    mode="full",
                    max_pages=1,
                    videos_per_user=5,
                    max_workers=4,
                )

                self.assertEqual(set(follower_queried), set(vod_queried))
                self.assertEqual(len(follower_queried), 30, "Full mode must query 100% of 30 creators!")
                self.assertTrue((tmp_raw / "twitch_channels.csv").exists())
                self.assertTrue((tmp_raw / "twitch_videos.csv").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
