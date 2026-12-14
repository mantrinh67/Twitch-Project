from __future__ import annotations

import argparse
from collections.abc import Iterable
from contextlib import nullcontext
from datetime import datetime, timezone
import logging
from pathlib import Path
from typing import Any

import pandas as pd

try:
    from src.ingestion.twitch_client import (
        DEFAULT_MAX_WORKERS,
        TwitchHelixClient,
        setup_logger,
    )
except ImportError:
    from twitch_client import (  # type: ignore[no-redef]
        DEFAULT_MAX_WORKERS,
        TwitchHelixClient,
        setup_logger,
    )

VIDEOS_URL = "https://api.twitch.tv/helix/videos"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
STREAMS_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_streams.csv"
OUTPUT_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_videos.csv"

logger = logging.getLogger("twitch_ingestion.videos")


def collect_videos(
    user_ids: Iterable[str | int],
    videos_per_user: int = 20,
    video_type: str = "archive",
    max_users: int | None = None,
    max_workers: int = DEFAULT_MAX_WORKERS,
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Concurrently collect VOD/video metadata for all provided Twitch broadcaster user_ids.

    Args:
        user_ids: Iterable of Twitch broadcaster user_ids.
        videos_per_user: Max videos fetched per creator (1 to 100).
        video_type: 'archive' (past broadcasts), 'highlight', 'upload', or 'all'.
        max_users: Optional cap on number of creators queried (None = 100% of provided IDs).
        max_workers: Thread pool concurrency when creating a standalone client.
        client: Optional shared TwitchHelixClient instance.
    """
    target_ids = list(
        dict.fromkeys(
            str(uid).strip()
            for uid in user_ids
            if pd.notna(uid) and str(uid).strip()
        )
    )
    if max_users is not None and max_users > 0:
        target_ids = target_ids[:max_users]

    if not target_ids:
        return pd.DataFrame()

    first = max(1, min(videos_per_user, 100))
    videos: list[dict[str, Any]] = []

    cm = (
        nullcontext(client)
        if client is not None
        else TwitchHelixClient(max_workers=max_workers)
    )
    with cm as active_client:
        def _fetch_user_videos(uid: str) -> list[dict[str, Any]]:
            params = {
                "user_id": uid,
                "first": first,
                "type": video_type,
            }
            result = active_client.get_json(
                VIDEOS_URL,
                params=params,
                skip_statuses=(400, 404),
            )
            return result.get("data", []) if result else []

        per_user_results = active_client.map_parallel(
            target_ids,
            _fetch_user_videos,
            progress_every=100,
            task_label="creators for VODs",
        )
        for user_videos in per_user_results:
            videos.extend(user_videos)

    df = pd.DataFrame(videos)
    if not df.empty:
        df = df.drop_duplicates(subset=["id"]).reset_index(drop=True)

    df["collected_at"] = datetime.now(timezone.utc).isoformat()
    return df


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Collect Twitch VODs for all live creators")
    parser.add_argument(
        "--max-users",
        type=int,
        default=0,
        help="Optional cap on creators queried (0 = 100%% of creators in streams file).",
    )
    parser.add_argument(
        "--videos-per-user",
        type=int,
        default=20,
        help="Max recent VODs per creator (1-100).",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help="Concurrent worker threads (default: 8).",
    )
    args = parser.parse_args()

    setup_logger()
    if not STREAMS_PATH.exists():
        raise FileNotFoundError(
            f"Streams file not found: {STREAMS_PATH}. Run collect_streams.py first."
        )

    streams_df = pd.read_csv(STREAMS_PATH, dtype={"user_id": str})
    videos_df = collect_videos(
        streams_df["user_id"],
        videos_per_user=args.videos_per_user,
        video_type="archive",
        max_users=None if args.max_users <= 0 else args.max_users,
        max_workers=args.max_workers,
    )

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    videos_df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8")
    logger.info("Saved %d videos to %s", len(videos_df), OUTPUT_PATH)
