from __future__ import annotations

import argparse
from datetime import datetime, timezone
import logging
from pathlib import Path
import time
from typing import Any

import pandas as pd

try:
    from src.ingestion.bronze_storage import (
        BRONZE_DIR,
        detect_parquet_engine,
        get_bronze_partition_dir,
        write_bronze_manifest,
        write_bronze_parquet,
    )
    from src.ingestion.collect_channels import collect_channels
    from src.ingestion.collect_creators import collect_creators
    from src.ingestion.collect_games import collect_games
    from src.ingestion.collect_streams import DEFAULT_MAX_PAGES, collect_streams
    from src.ingestion.collect_videos import collect_videos
    from src.ingestion.twitch_client import (
        DEFAULT_MAX_WORKERS,
        TwitchHelixClient,
        setup_logger,
    )
except ImportError:
    from bronze_storage import (  # type: ignore[no-redef]
        BRONZE_DIR,
        detect_parquet_engine,
        get_bronze_partition_dir,
        write_bronze_manifest,
        write_bronze_parquet,
    )
    from collect_channels import collect_channels  # type: ignore[no-redef]
    from collect_creators import collect_creators  # type: ignore[no-redef]
    from collect_games import collect_games  # type: ignore[no-redef]
    from collect_streams import DEFAULT_MAX_PAGES, collect_streams  # type: ignore[no-redef]
    from collect_videos import collect_videos  # type: ignore[no-redef]
    from twitch_client import (  # type: ignore[no-redef]
        DEFAULT_MAX_WORKERS,
        TwitchHelixClient,
        setup_logger,
    )

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SNAPSHOTS_DIR = RAW_DIR / "snapshots"

DEFAULT_MODE = "fast"  # 'fast' (~20s intraday batch) | 'full' (100% followers + VODs)


def save_dataset(
    df: pd.DataFrame,
    dataset_name: str,
    snapshot_dir: Path,
    snapshot_filename: str,
    latest_filename: str,
    snapshot_id: str,
    table_metrics: dict[str, dict[str, Any]],
    bronze_root: Path | None = None,
    write_csv: bool = True,
    logger: logging.Logger | None = None,
) -> None:
    if df.empty:
        return

    target_bronze = bronze_root if bronze_root is not None else BRONZE_DIR

    # 1. Write Raw CSVs (optional backward-compatible layer)
    if write_csv:
        csv_df = df.copy()
        csv_df["snapshot_id"] = snapshot_id
        snapshot_dir.mkdir(parents=True, exist_ok=True)
        RAW_DIR.mkdir(parents=True, exist_ok=True)
        csv_df.to_csv(snapshot_dir / snapshot_filename, index=False, encoding="utf-8")
        csv_df.to_csv(RAW_DIR / latest_filename, index=False, encoding="utf-8")

    # 2. Write Bronze Partitioned Snappy Parquet (primary Data Lake layer)
    if detect_parquet_engine() is not None:
        pq_path = write_bronze_parquet(
            df,
            dataset_name=dataset_name,
            snapshot_id=snapshot_id,
            bronze_root=target_bronze,
        )
        if pq_path is not None and pq_path.exists():
            table_metrics[dataset_name] = {
                "rows": len(df),
                "columns": len(df.columns),
                "file": pq_path.name,
                "bytes": pq_path.stat().st_size,
            }
    elif logger is not None:
        logger.warning(
            "Parquet engine ('pyarrow') not found; skipped Bronze Parquet for '%s'. "
            "Install via: pip install pyarrow",
            dataset_name,
        )


def run_pipeline(
    mode: str = DEFAULT_MODE,
    max_pages: int | None = DEFAULT_MAX_PAGES,
    max_video_users: int | None = None,
    videos_per_user: int = 20,
    skip_followers: bool = False,
    skip_videos: bool = False,
    write_csv: bool = True,
    max_workers: int = DEFAULT_MAX_WORKERS,
) -> str:
    """Run Production Multi-Cadence Twitch Ingestion Pipeline.

    Modes:
        - 'fast' (default, ~20s): 100% batch endpoints only (streams, creators, games,
          channel settings/branded flags). Skips per-user /followers and /videos calls.
        - 'full' (daily deep sync): 100% of all live creators across all 5 tables,
          including /followers and /videos (respecting optional skip/cap flags).
    """
    normalized_mode = mode.strip().lower()
    if normalized_mode not in ("fast", "full"):
        raise ValueError(f"Unsupported mode '{mode}'. Choose 'fast' or 'full'.")

    do_followers = (normalized_mode == "full") and (not skip_followers)
    do_videos = (normalized_mode == "full") and (not skip_videos)
    total_steps = 5 if do_videos else 4

    logger = setup_logger("twitch_ingestion.runner")
    snapshot_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SZ")
    snapshot_dir = SNAPSHOTS_DIR / snapshot_id
    bronze_part_dir = get_bronze_partition_dir(snapshot_id, bronze_root=BRONZE_DIR)
    table_metrics: dict[str, dict[str, Any]] = {}
    pipeline_start = time.perf_counter()

    logger.info(
        "=== START INGESTION PIPELINE | mode=%s | snapshot_id=%s | max_pages=%s | workers=%d ===",
        normalized_mode,
        snapshot_id,
        max_pages,
        max_workers,
    )

    with TwitchHelixClient(max_workers=max_workers) as client:
        # 1. Collect Streams (default 30 pages = ~3,000 live streams including long-tail)
        t0 = time.perf_counter()
        logger.info("[1/%d] Collecting live streams (max_pages=%s)...", total_steps, max_pages)
        streams_df = collect_streams(max_pages=max_pages, client=client)
        save_dataset(
            streams_df,
            "streams",
            snapshot_dir,
            "streams.csv",
            "twitch_streams.csv",
            snapshot_id,
            table_metrics,
            write_csv=write_csv,
            logger=logger,
        )
        logger.info(
            "[1/%d] Done: %d streams in %.1fs",
            total_steps,
            len(streams_df),
            time.perf_counter() - t0,
        )

        if streams_df.empty:
            logger.warning("No live streams returned. Stopping pipeline early.")
            return snapshot_id

        all_user_ids = list(
            dict.fromkeys(
                str(uid).strip()
                for uid in streams_df["user_id"]
                if pd.notna(uid) and str(uid).strip()
            )
        )

        # 2. Collect Creators (100% batch)
        t0 = time.perf_counter()
        logger.info("[2/%d] Collecting creators metadata (100%% batch)...", total_steps)
        try:
            creators_df = collect_creators(all_user_ids, client=client)
            save_dataset(
                creators_df,
                "creators",
                snapshot_dir,
                "creators.csv",
                "twitch_creators.csv",
                snapshot_id,
                table_metrics,
                write_csv=write_csv,
                logger=logger,
            )
            logger.info(
                "[2/%d] Done: %d creators in %.1fs",
                total_steps,
                len(creators_df),
                time.perf_counter() - t0,
            )
        except Exception as exc:
            logger.exception("[2/%d] Failed to collect creators: %s", total_steps, exc)

        # 3. Collect Games / Categories (100% batch)
        t0 = time.perf_counter()
        logger.info("[3/%d] Collecting games/categories metadata (100%% batch)...", total_steps)
        try:
            games_df = collect_games(streams_df["game_id"], client=client)
            save_dataset(
                games_df,
                "games",
                snapshot_dir,
                "games.csv",
                "twitch_games.csv",
                snapshot_id,
                table_metrics,
                write_csv=write_csv,
                logger=logger,
            )
            logger.info(
                "[3/%d] Done: %d games in %.1fs",
                total_steps,
                len(games_df),
                time.perf_counter() - t0,
            )
        except Exception as exc:
            logger.exception("[3/%d] Failed to collect games: %s", total_steps, exc)

        # 4. Collect Channels Metadata (100% batch) + Optional 100% Followers (mode='full')
        target_enrichment_ids = (
            all_user_ids[:max_video_users]
            if max_video_users is not None and max_video_users > 0
            else all_user_ids
        )
        t0 = time.perf_counter()
        logger.info(
            "[4/%d] Collecting channels metadata (all_channels=%d, fetch_followers=%s, follower_targets=%d)...",
            total_steps,
            len(all_user_ids),
            do_followers,
            len(target_enrichment_ids) if do_followers else 0,
        )
        try:
            channels_df = collect_channels(
                all_user_ids,
                follower_user_ids=target_enrichment_ids if do_followers else None,
                fetch_followers=do_followers,
                client=client,
            )
            save_dataset(
                channels_df,
                "channels",
                snapshot_dir,
                "channels.csv",
                "twitch_channels.csv",
                snapshot_id,
                table_metrics,
                write_csv=write_csv,
                logger=logger,
            )
            logger.info(
                "[4/%d] Done: %d enriched channels in %.1fs",
                total_steps,
                len(channels_df),
                time.perf_counter() - t0,
            )
        except Exception as exc:
            logger.exception("[4/%d] Failed to collect channels enrichment: %s", total_steps, exc)

        # 5. Collect Videos / VODs (mode='full' only -> 100% of live creators)
        if do_videos:
            t0 = time.perf_counter()
            logger.info(
                "[5/5] Collecting VODs for %d creators (videos_per_user=%d, workers=%d)...",
                len(target_enrichment_ids),
                videos_per_user,
                max_workers,
            )
            try:
                videos_df = collect_videos(
                    target_enrichment_ids,
                    videos_per_user=videos_per_user,
                    video_type="archive",
                    client=client,
                )
                save_dataset(
                    videos_df,
                    "videos",
                    snapshot_dir,
                    "videos.csv",
                    "twitch_videos.csv",
                    snapshot_id,
                    table_metrics,
                    write_csv=write_csv,
                    logger=logger,
                )
                logger.info(
                    "[5/5] Done: %d videos across %d creators in %.1fs",
                    len(videos_df),
                    len(target_enrichment_ids),
                    time.perf_counter() - t0,
                )
            except Exception as exc:
                logger.exception("[5/5] Failed to collect videos: %s", exc)
        else:
            logger.info(
                "Skipped per-user /followers & /videos in mode='%s' (run '--mode full' for 100%% daily enrichment).",
                normalized_mode,
            )

    total_elapsed = time.perf_counter() - pipeline_start
    if table_metrics:
        manifest_path = write_bronze_manifest(
            snapshot_id=snapshot_id,
            table_metrics=table_metrics,
            elapsed_seconds=total_elapsed,
            source=f"live_api_{normalized_mode}",
            bronze_root=BRONZE_DIR,
        )
        logger.info(
            "Committed Bronze Parquet partition: %s (tables=%d, manifest=%s)",
            bronze_part_dir,
            len(table_metrics),
            manifest_path.name,
        )

    logger.info(
        "=== FINISHED PIPELINE | mode=%s | snapshot_id=%s | total_time=%.1fs ===",
        normalized_mode,
        snapshot_id,
        total_elapsed,
    )
    return snapshot_id


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Production Multi-Cadence Twitch Data Ingestion Pipeline"
    )
    parser.add_argument(
        "--mode",
        type=str,
        choices=("fast", "full"),
        default=DEFAULT_MODE,
        help="'fast' (~20s intraday 100%% batch tables) or 'full' (100%% followers + VODs across all creators).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=DEFAULT_MAX_PAGES,
        help="Max pages of live streams (100 streams/page, default: 30 = ~3,000 streams). Set 0 for unlimited.",
    )
    parser.add_argument(
        "--max-video-users",
        type=int,
        default=0,
        help="Optional cap on creators queried in '--mode full' for quick smoke tests (0 = 100%% of live creators).",
    )
    parser.add_argument(
        "--videos-per-user",
        type=int,
        default=20,
        help="Number of recent VODs per creator in '--mode full' (1-100).",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help="Max concurrent threads for per-user endpoints (default: 8).",
    )
    parser.add_argument(
        "--skip-followers",
        action="store_true",
        help="In '--mode full', skip per-user follower_count requests.",
    )
    parser.add_argument(
        "--skip-videos",
        action="store_true",
        help="In '--mode full', skip per-user VOD requests.",
    )
    parser.add_argument(
        "--no-csv",
        action="store_true",
        help="Write only Bronze Parquet partitions and skip legacy data/raw CSV files.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    overall_cap = None if args.max_video_users <= 0 else args.max_video_users

    run_pipeline(
        mode=args.mode,
        max_pages=None if args.max_pages <= 0 else args.max_pages,
        max_video_users=overall_cap,
        videos_per_user=args.videos_per_user,
        skip_followers=args.skip_followers,
        skip_videos=args.skip_videos,
        write_csv=not args.no_csv,
        max_workers=args.max_workers,
    )
