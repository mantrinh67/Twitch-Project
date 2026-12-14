from __future__ import annotations

import argparse
from contextlib import nullcontext
from datetime import datetime, timezone
import logging
from pathlib import Path
from typing import Any

import pandas as pd

try:
    from src.ingestion.twitch_client import TwitchHelixClient, setup_logger
except ImportError:
    from twitch_client import TwitchHelixClient, setup_logger  # type: ignore[no-redef]

BASE_URL = "https://api.twitch.tv/helix/streams"
DEFAULT_MAX_PAGES = 30  # ~3,000 live streams to capture head + mid + long-tail
PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_streams.csv"

logger = logging.getLogger("twitch_ingestion.streams")


def collect_streams(
    max_pages: int | None = DEFAULT_MAX_PAGES,
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Collect live streams from Twitch Helix API with centralized Retry & Rate-Limit.

    Args:
        max_pages: Maximum number of pages to fetch (100 streams/page, default 30 = ~3,000).
            Set to None to fetch all available live stream pages.
        client: Optional shared TwitchHelixClient instance.
    """
    all_streams: list[dict[str, Any]] = []
    cursor: str | None = None
    page = 0

    cm = nullcontext(client) if client is not None else TwitchHelixClient()
    with cm as active_client:
        while True:
            if max_pages is not None and page >= max_pages:
                break

            params: dict[str, Any] = {"first": 100}
            if cursor:
                params["after"] = cursor

            result = active_client.get_json(BASE_URL, params=params)
            if not result:
                break

            data = result.get("data", [])
            if not data:
                break

            all_streams.extend(data)
            page += 1

            if page % 10 == 0:
                logger.info(
                    "Fetched %d stream pages (%d raw streams accumulated)...",
                    page,
                    len(all_streams),
                )

            cursor = result.get("pagination", {}).get("cursor")
            if not cursor:
                break

    df = pd.DataFrame(all_streams)
    if not df.empty:
        df = df.drop_duplicates(subset=["id"]).reset_index(drop=True)
        if "viewer_count" in df.columns:
            viewers = pd.to_numeric(df["viewer_count"], errors="coerce").dropna()
            if not viewers.empty:
                logger.info(
                    "Stream viewer_count span: max=%d | median=%d | min=%d (n=%d)",
                    int(viewers.max()),
                    int(viewers.median()),
                    int(viewers.min()),
                    len(df),
                )

    df["collected_at"] = datetime.now(timezone.utc).isoformat()
    return df


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Collect live Twitch streams")
    parser.add_argument(
        "--max-pages",
        type=int,
        default=DEFAULT_MAX_PAGES,
        help="Max pages (100 streams/page, default 30). Set 0 for unlimited.",
    )
    args = parser.parse_args()

    setup_logger()
    df = collect_streams(max_pages=None if args.max_pages <= 0 else args.max_pages)

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8")
    logger.info("Saved %d unique streams to %s", len(df), OUTPUT_PATH)
