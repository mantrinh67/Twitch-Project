from __future__ import annotations

from collections.abc import Iterable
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

USER_URL = "https://api.twitch.tv/helix/users"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
STREAMS_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_streams.csv"
OUTPUT_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_creators.csv"

logger = logging.getLogger("twitch_ingestion.creators")


def collect_creators(
    user_ids: Iterable[str | int],
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Collect creator account metadata in 100-ID batches using shared Retry client."""
    clean_ids = list(
        dict.fromkeys(
            str(uid).strip()
            for uid in user_ids
            if pd.notna(uid) and str(uid).strip()
        )
    )

    if not clean_ids:
        return pd.DataFrame()

    batches = [clean_ids[i : i + 100] for i in range(0, len(clean_ids), 100)]
    creators: list[dict[str, Any]] = []

    cm = nullcontext(client) if client is not None else TwitchHelixClient()
    with cm as active_client:
        def _fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
            params = [("id", uid) for uid in batch]
            result = active_client.get_json(USER_URL, params=params)
            return result.get("data", []) if result else []

        batch_results = active_client.map_parallel(
            batches,
            _fetch_batch,
            progress_every=0,
            task_label="creator batches",
        )
        for rows in batch_results:
            creators.extend(rows)

    df = pd.DataFrame(creators)
    if not df.empty:
        df = df.drop_duplicates(subset=["id"]).reset_index(drop=True)

    df["collected_at"] = datetime.now(timezone.utc).isoformat()
    return df


if __name__ == "__main__":
    setup_logger()
    if not STREAMS_PATH.exists():
        raise FileNotFoundError(
            f"Stream file not found: {STREAMS_PATH}. Run collect_streams.py first."
        )

    stream_df = pd.read_csv(STREAMS_PATH, dtype={"user_id": str})
    creator_df = collect_creators(stream_df["user_id"])

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    creator_df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8")
    logger.info("Saved %d creators to %s", len(creator_df), OUTPUT_PATH)
