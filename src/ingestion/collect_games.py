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

GAMES_URL = "https://api.twitch.tv/helix/games"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
STREAMS_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_streams.csv"
OUTPUT_PATH = PROJECT_ROOT / "data" / "raw" / "twitch_games.csv"

logger = logging.getLogger("twitch_ingestion.games")


def _normalize_game_id(raw_id: object) -> str:
    if pd.isna(raw_id):
        return ""
    if isinstance(raw_id, float):
        return str(int(raw_id))
    text = str(raw_id).strip()
    if text.endswith(".0"):
        text = text[:-2]
    return "" if text in ("", "0", "nan", "None") else text


def collect_games(
    game_ids: Iterable[str | int | float],
    client: TwitchHelixClient | None = None,
) -> pd.DataFrame:
    """Collect game/category metadata in 100-ID batches using shared Retry client."""
    clean_ids = list(
        dict.fromkeys(
            gid for gid in (_normalize_game_id(x) for x in game_ids) if gid
        )
    )

    if not clean_ids:
        return pd.DataFrame()

    batches = [clean_ids[i : i + 100] for i in range(0, len(clean_ids), 100)]
    games: list[dict[str, Any]] = []

    cm = nullcontext(client) if client is not None else TwitchHelixClient()
    with cm as active_client:
        def _fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
            params = [("id", gid) for gid in batch]
            result = active_client.get_json(GAMES_URL, params=params)
            return result.get("data", []) if result else []

        batch_results = active_client.map_parallel(
            batches,
            _fetch_batch,
            progress_every=0,
            task_label="game batches",
        )
        for rows in batch_results:
            games.extend(rows)

    df = pd.DataFrame(games)
    if not df.empty:
        df = df.drop_duplicates(subset=["id"]).reset_index(drop=True)

    df["collected_at"] = datetime.now(timezone.utc).isoformat()
    return df


if __name__ == "__main__":
    setup_logger()
    if not STREAMS_PATH.exists():
        raise FileNotFoundError(
            f"Streams file not found: {STREAMS_PATH}. Run collect_streams.py first."
        )

    streams_df = pd.read_csv(STREAMS_PATH, dtype={"game_id": str})
    games_df = collect_games(streams_df["game_id"])

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    games_df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8")
    logger.info("Saved %d games to %s", len(games_df), OUTPUT_PATH)
