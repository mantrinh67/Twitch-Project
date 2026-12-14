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

CHANNELS_URL = "https://api.twitch.tv/helix/channels"
FOLLOWERS_URL = "https://api.twitch.tv/helix/channels/followers"

PROJECT_ROOT = Path(__file__).resolve().parents[2]
STREAMS_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_streams.csv"
OUTPUT_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_channels.csv"

logger = logging.getLogger("twitch_ingestion.channels")


def _clean_unique_ids(user_ids: Iterable[str | int]) -> list[str]:
    return list(
        dict.fromkeys(
            str(uid).strip()
            for uid in user_ids
            if pd.notna(uid) and str(uid).strip()
        )
    )


def collect_channel_metadata(
    user_ids: Iterable[str | int],
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Batch-fetch channel settings (is_branded_content, classification labels, delay).

    Queries /helix/channels in 100-broadcaster_id batches across 100% of live creators.
    """
    clean_ids = _clean_unique_ids(user_ids)
    if not clean_ids:
        return pd.DataFrame()

    batches = [clean_ids[i : i + 100] for i in range(0, len(clean_ids), 100)]
    channels: list[dict[str, Any]] = []

    cm = nullcontext(client) if client is not None else TwitchHelixClient()
    with cm as active_client:
        def _fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
            params = [("broadcaster_id", uid) for uid in batch]
            result = active_client.get_json(CHANNELS_URL, params=params)
            return result.get("data", []) if result else []

        batch_results = active_client.map_parallel(
            batches,
            _fetch_batch,
            progress_every=0,
            task_label="channel batches",
        )
        for rows in batch_results:
            channels.extend(rows)

    df = pd.DataFrame(channels)
    if not df.empty:
        df["broadcaster_id"] = df["broadcaster_id"].astype(str).str.strip()
        df = df.drop_duplicates(subset=["broadcaster_id"]).reset_index(drop=True)
    return df


def collect_follower_counts(
    user_ids: Iterable[str | int],
    max_workers: int = DEFAULT_MAX_WORKERS,
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Concurrently fetch total follower_count per broadcaster via /helix/channels/followers."""
    clean_ids = _clean_unique_ids(user_ids)
    if not clean_ids:
        return pd.DataFrame(columns=["broadcaster_id", "follower_count"])

    cm = (
        nullcontext(client)
        if client is not None
        else TwitchHelixClient(max_workers=max_workers)
    )
    with cm as active_client:
        def _fetch_one_follower_total(uid: str) -> dict[str, Any] | None:
            params = {"broadcaster_id": uid, "first": 1}
            result = active_client.get_json(
                FOLLOWERS_URL,
                params=params,
                skip_statuses=(400, 401, 403, 404),
            )
            if result is None or "total" not in result:
                return None
            return {
                "broadcaster_id": uid,
                "follower_count": int(result["total"]),
            }

        raw_results = active_client.map_parallel(
            clean_ids,
            _fetch_one_follower_total,
            progress_every=100,
            task_label="creators for followers",
        )

    valid_rows = [row for row in raw_results if row is not None]
    if not valid_rows:
        return pd.DataFrame(columns=["broadcaster_id", "follower_count"])

    followers_df = pd.DataFrame(valid_rows).drop_duplicates(subset=["broadcaster_id"])
    followers_df["follower_count"] = followers_df["follower_count"].astype("Int64")
    return followers_df.reset_index(drop=True)


def collect_channels(
    user_ids: Iterable[str | int],
    follower_user_ids: Iterable[str | int] | None = None,
    fetch_followers: bool = True,
    max_workers: int = DEFAULT_MAX_WORKERS,
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Collect channel metadata (/helix/channels) and optional 100% follower_count enrichment.

    In 'fast' cadence mode (fetch_followers=False), only cheap 100-ID batches are called (~1.5s)
    and follower_count remains nullable Int64 NA (never fake 0) with follower_sampled=False.
    In 'full' cadence mode (fetch_followers=True), fetches follower_count for follower_user_ids
    or 100% of user_ids when follower_user_ids is omitted.
    """
    all_ids = _clean_unique_ids(user_ids)
    if not all_ids:
        return pd.DataFrame()

    cm = (
        nullcontext(client)
        if client is not None
        else TwitchHelixClient(max_workers=max_workers)
    )
    with cm as active_client:
        channels_df = collect_channel_metadata(all_ids, client=active_client)
        if channels_df.empty:
            return channels_df

        if fetch_followers:
            target_follower_ids = (
                _clean_unique_ids(follower_user_ids)
                if follower_user_ids is not None
                else all_ids
            )
            followers_df = collect_follower_counts(
                target_follower_ids,
                client=active_client,
            )
            if not followers_df.empty:
                channels_df = channels_df.merge(
                    followers_df,
                    on="broadcaster_id",
                    how="left",
                )
            else:
                channels_df["follower_count"] = pd.Series(
                    [pd.NA] * len(channels_df), dtype="Int64"
                )
        else:
            channels_df["follower_count"] = pd.Series(
                [pd.NA] * len(channels_df), dtype="Int64"
            )

    channels_df["follower_count"] = pd.to_numeric(
        channels_df["follower_count"], errors="coerce"
    ).astype("Int64")
    channels_df["follower_sampled"] = channels_df["follower_count"].notna()
    channels_df["collected_at"] = datetime.now(timezone.utc).isoformat()

    branded_cnt = (
        int(channels_df["is_branded_content"].fillna(False).astype(bool).sum())
        if "is_branded_content" in channels_df.columns
        else 0
    )
    sampled_followers = channels_df["follower_count"].dropna()
    if not sampled_followers.empty:
        logger.info(
            "Channel enrichment summary: channels=%d | branded=%d | followers_fetched=%d (min=%d, median=%d, max=%d)",
            len(channels_df),
            branded_cnt,
            len(sampled_followers),
            int(sampled_followers.min()),
            int(sampled_followers.median()),
            int(sampled_followers.max()),
        )
    else:
        logger.info(
            "Channel enrichment summary: channels=%d | branded=%d | followers_fetched=0 (fast mode)",
            len(channels_df),
            branded_cnt,
        )

    return channels_df


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Collect Twitch channel metadata & optional full follower counts"
    )
    parser.add_argument(
        "--skip-followers",
        action="store_true",
        help="Fetch only fast batch /helix/channels metadata without per-user follower calls.",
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
    enriched_df = collect_channels(
        streams_df["user_id"],
        fetch_followers=not args.skip_followers,
        max_workers=args.max_workers,
    )

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    enriched_df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8")
    logger.info("Saved %d enriched channels to %s", len(enriched_df), OUTPUT_PATH)
