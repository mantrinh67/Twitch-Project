from __future__ import annotations

from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest import mock

from src.ingestion import run_ingestion as runner
from src.ingestion import twitch_client as tc
from src.ingestion.collect_creators import collect_creators
from src.ingestion.collect_games import collect_games
from src.ingestion.collect_streams import DEFAULT_MAX_PAGES, collect_streams
from src.ingestion.collect_videos import collect_videos


class TestTW01IngestionRefactor(unittest.TestCase):
    """Acceptance tests for TW-01: Package structure, Retry, Auth Lock, Rate-Limit & ThreadPool."""

    def setUp(self) -> None:
        tc._access_token = "cached_valid_token"
        tc._token_expires_at = time.time() + 3600

    def test_01_retry_adapter_and_connection_pool(self) -> None:
        """Verify 500/502/503/504 exponential backoff retry & enlarged connection pool."""
        with tc.TwitchHelixClient(max_workers=8) as client:
            adapter = client._session.get_adapter("https://api.twitch.tv")
            self.assertEqual(
                set(adapter.max_retries.status_forcelist),
                {500, 502, 503, 504},
            )
            self.assertEqual(adapter.max_retries.backoff_factor, 1.0)
            self.assertGreaterEqual(adapter._pool_maxsize, 16)

    def test_02_thread_safe_401_token_refresh_no_stampede(self) -> None:
        """Verify concurrent 401 responses only trigger ONE OAuth token refresh."""
        refresh_calls = 0
        refresh_lock = threading.Lock()

        def fake_post(url, data=None, timeout=15):
            nonlocal refresh_calls
            with refresh_lock:
                refresh_calls += 1
            time.sleep(0.05)
            resp = mock.MagicMock()
            resp.status_code = 200
            resp.json.return_value = {"access_token": "fresh_token", "expires_in": 3600}
            return resp

        def fake_get(url, params=None, headers=None, timeout=15):
            resp = mock.MagicMock()
            resp.headers = {"Ratelimit-Remaining": "700", "Ratelimit-Reset": "0"}
            if headers and headers.get("Authorization") == "Bearer cached_valid_token":
                resp.status_code = 401
                return resp
            resp.status_code = 200
            resp.json.return_value = {"data": [{"id": "ok"}]}
            return resp

        with (
            mock.patch.object(tc.requests.Session, "post", side_effect=fake_post),
            tc.TwitchHelixClient(max_workers=6) as client,
            mock.patch.object(client._session, "get", side_effect=fake_get),
        ):
            results = client.map_parallel(
                range(6),
                lambda i: client.get_json("https://api.twitch.tv/helix/users", params={"id": str(i)}),
                progress_every=0,
            )
            self.assertEqual(len(results), 6)
            self.assertEqual(refresh_calls, 1, "OAuth refresh must run only once across 6 threads!")

    def test_03_parallel_ordering_and_404_graceful_skip(self) -> None:
        """Verify map_parallel preserves exact order and skips 400/404 users without crashing."""
        with tc.TwitchHelixClient(max_workers=4) as client:
            def fake_get(url, params=None, headers=None, timeout=15):
                uid = params.get("user_id") if isinstance(params, dict) else ""
                if uid == "1":
                    time.sleep(0.04)
                resp = mock.MagicMock()
                resp.headers = {"Ratelimit-Remaining": "750", "Ratelimit-Reset": "0"}
                if uid == "banned_user":
                    resp.status_code = 404
                    return resp
                resp.status_code = 200
                resp.json.return_value = {"data": [{"id": f"vid_{uid}", "user_id": uid}]}
                return resp

            with mock.patch.object(client._session, "get", side_effect=fake_get):
                vdf = collect_videos(
                    ["1", "banned_user", "2", "3"],
                    client=client,
                )
                self.assertEqual(list(vdf["id"]), ["vid_1", "vid_2", "vid_3"])

    def test_04_game_and_creator_batching(self) -> None:
        """Verify 100-ID batching and '.0' / '0' game_id normalization."""
        with tc.TwitchHelixClient(max_workers=4) as client:
            def fake_get(url, params=None, headers=None, timeout=15):
                resp = mock.MagicMock()
                resp.status_code = 200
                resp.headers = {"Ratelimit-Remaining": "750", "Ratelimit-Reset": "0"}
                ids = [val for _, val in (params or [])]
                resp.json.return_value = {"data": [{"id": gid, "name": f"G_{gid}"} for gid in ids]}
                return resp

            with mock.patch.object(client._session, "get", side_effect=fake_get):
                gdf = collect_games(["32399.0", "0", "", None, "509658"], client=client)
                self.assertEqual(list(gdf["id"]), ["32399", "509658"])
                cdf = collect_creators([str(i) for i in range(150)], client=client)
                self.assertEqual(len(cdf), 150)


class TestTW02LongTailAndMultiCadence(unittest.TestCase):
    """Acceptance tests for TW-02: 30-page (3,000 streams) & Production Multi-Cadence fast/full."""

    def setUp(self) -> None:
        tc._access_token = "cached_valid_token"
        tc._token_expires_at = time.time() + 3600

    def test_05_default_30_pages_3000_streams(self) -> None:
        """Verify collect_streams defaults to 30 pages (~3,000 streams) down to long-tail."""
        self.assertEqual(DEFAULT_MAX_PAGES, 30)
        page_counter = 0

        with tc.TwitchHelixClient(max_workers=4) as client:
            def fake_get(url, params=None, headers=None, timeout=15):
                nonlocal page_counter
                page_counter += 1
                resp = mock.MagicMock()
                resp.status_code = 200
                resp.headers = {"Ratelimit-Remaining": "750", "Ratelimit-Reset": "0"}
                offset = (page_counter - 1) * 100
                rows = [
                    {
                        "id": f"s_{offset + i}",
                        "user_id": f"u_{offset + i}",
                        "viewer_count": max(5, 3050 - (offset + i)),
                    }
                    for i in range(100)
                ]
                resp.json.return_value = {"data": rows, "pagination": {"cursor": f"c_{page_counter}"}}
                return resp

            with mock.patch.object(client._session, "get", side_effect=fake_get):
                sdf = collect_streams(client=client)
                self.assertEqual(page_counter, 30)
                self.assertEqual(len(sdf), 3000)
                self.assertLess(int(sdf["viewer_count"].min()), 60)

    def test_06_multi_cadence_fast_mode_skips_per_user_endpoints(self) -> None:
        """Verify mode='fast' runs 100% batch tables with zero /followers or /videos calls."""
        called_endpoints: list[str] = []

        def fake_get(url, params=None, headers=None, timeout=15):
            called_endpoints.append(url)
            resp = mock.MagicMock()
            resp.status_code = 200
            resp.headers = {"Ratelimit-Remaining": "750", "Ratelimit-Reset": "0"}
            if "helix/streams" in url:
                rows = [{"id": f"s_{i}", "user_id": str(i), "game_id": "100", "viewer_count": 200} for i in range(1, 11)]
                resp.json.return_value = {"data": rows, "pagination": {}}
            elif "helix/users" in url:
                ids = [uid for _, uid in (params or [])]
                resp.json.return_value = {"data": [{"id": uid, "login": f"u_{uid}", "broadcaster_type": "partner"} for uid in ids]}
            elif "helix/games" in url:
                resp.json.return_value = {"data": [{"id": "100", "name": "GameA"}]}
            elif "helix/channels" in url and "followers" not in url:
                ids = [uid for _, uid in (params or [])]
                resp.json.return_value = {
                    "data": [
                        {"broadcaster_id": uid, "is_branded_content": False, "content_classification_labels": [], "delay": 0}
                        for uid in ids
                    ]
                }
            else:
                raise AssertionError(f"Fast mode must NOT call per-user endpoint: {url}")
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
                runner.run_pipeline(mode="fast", max_pages=1, max_workers=4)
                self.assertTrue((tmp_raw / "twitch_streams.csv").exists())
                self.assertTrue((tmp_raw / "twitch_creators.csv").exists())
                self.assertTrue((tmp_raw / "twitch_games.csv").exists())
                self.assertTrue((tmp_raw / "twitch_channels.csv").exists())
                self.assertFalse((tmp_raw / "twitch_videos.csv").exists())
                self.assertFalse(any("followers" in u or "videos" in u for u in called_endpoints))


if __name__ == "__main__":
    unittest.main(verbosity=2)
