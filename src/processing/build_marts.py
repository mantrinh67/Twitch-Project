from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

try:
    from src.ingestion.twitch_client import setup_logger
    from src.processing.clean_data import PROCESSED_DIR
    from src.processing.quality_checks import assert_quality_gate, load_processed_tables
except ImportError:
    from twitch_client import setup_logger  # type: ignore[no-redef]
    from clean_data import PROCESSED_DIR  # type: ignore[no-redef]
    from quality_checks import assert_quality_gate, load_processed_tables  # type: ignore[no-redef]

logger = logging.getLogger("twitch_ingestion.processing.marts")


def compute_gini(values: pd.Series | list[float | int]) -> float:
    """Compute exact Gini coefficient in [0, 1] for non-negative array."""
    s = pd.to_numeric(pd.Series(values), errors="coerce").dropna()
    s = s[s >= 0].sort_values().reset_index(drop=True)
    n = len(s)
    if n <= 1:
        return 0.0
    total = float(s.sum())
    if total <= 0.0:
        return 0.0
    ranks = pd.Series(range(1, n + 1), dtype="float64")
    gini = (2.0 * float((ranks * s).sum())) / (n * total) - (n + 1.0) / n
    return round(max(0.0, min(1.0, gini)), 4)


def compute_hhi_pct_squared(values: pd.Series | list[float | int]) -> float:
    """Compute Herfindahl-Hirschman Index in [0, 10000] from viewer counts."""
    s = pd.to_numeric(pd.Series(values), errors="coerce").dropna()
    s = s[s > 0]
    total = float(s.sum())
    if total <= 0.0:
        return 0.0
    shares_pct = (s / total) * 100.0
    hhi = float((shares_pct * shares_pct).sum())
    return round(min(10000.0, max(0.0, hhi)), 1)


def build_mart_stream_sessions(
    fact_streams: pd.DataFrame,
    dim_creators: pd.DataFrame,
    dim_games: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate multi-snapshot stream rows into 1 row per unique stream_id session."""
    if fact_streams.empty:
        return pd.DataFrame()

    fs = fact_streams.copy()
    fs["stream_id"] = fs["stream_id"].astype(str)
    fs["user_id"] = fs["user_id"].astype(str)
    fs["game_id"] = fs["game_id"].astype(str)

    creator_lookup = (
        dim_creators.set_index(dim_creators["user_id"].astype(str))[
            ["broadcaster_type", "follower_tier", "account_age_days"]
        ]
        if not dim_creators.empty
        else pd.DataFrame(columns=["broadcaster_type", "follower_tier", "account_age_days"])
    )
    game_lookup = (
        dim_games.set_index(dim_games["game_id"].astype(str))["is_gaming_category"].to_dict()
        if not dim_games.empty
        else {}
    )

    fs = fs.sort_values(["stream_id", "collected_at"])
    grouped = (
        fs.groupby("stream_id", as_index=False)
        .agg(
            user_id=("user_id", "last"),
            user_login=("user_login", "last"),
            user_name=("user_name", "last"),
            primary_game_id=("game_id", "last"),
            primary_game_name=("game_name", "last"),
            language=("language", "last"),
            title=("title", "last"),
            observed_snapshots=("snapshot_id", "nunique"),
            peak_viewers=("viewer_count", "max"),
            avg_viewers=("viewer_count", "mean"),
            min_viewers=("viewer_count", "min"),
            log_avg_viewers=("log_viewer_count", "mean"),
            follower_count=("follower_count", "max"),
            follower_sampled=("follower_sampled", "any"),
            live_engagement_rate=("live_engagement_rate", "max"),
            has_drops=("has_drops", "any"),
            is_branded_content=("is_branded_content", "any"),
            is_esports_broadcast=("is_esports_broadcast", "any"),
            has_bot_commands=("has_bot_commands", "any"),
            is_mature=("is_mature", "any"),
            emoji_count=("emoji_count", "max"),
            uppercase_ratio=("uppercase_ratio", "max"),
            tag_count=("tag_count", "max"),
            max_uptime_minutes=("uptime_minutes", "max"),
            started_at=("started_at", "first"),
            last_observed_at=("collected_at", "last"),
        )
    )

    grouped["avg_viewers"] = grouped["avg_viewers"].round(1)
    grouped["log_avg_viewers"] = grouped["log_avg_viewers"].round(4)
    grouped["viewer_retention_ratio"] = [
        round(avg_v / peak_v, 4) if peak_v > 0 else 1.0
        for avg_v, peak_v in zip(grouped["avg_viewers"], grouped["peak_viewers"])
    ]

    if not creator_lookup.empty:
        grouped = grouped.merge(
            creator_lookup.reset_index().rename(columns={"index": "user_id"}),
            on="user_id",
            how="left",
        )
    else:
        grouped["broadcaster_type"] = "normal"
        grouped["follower_tier"] = "unsampled"
        grouped["account_age_days"] = pd.NA

    grouped["broadcaster_type"] = grouped["broadcaster_type"].fillna("normal")
    grouped["follower_tier"] = grouped["follower_tier"].fillna("unsampled")
    grouped["is_gaming_category"] = grouped["primary_game_id"].map(
        lambda gid: bool(game_lookup.get(gid, gid != "0"))
    )

    return grouped.sort_values("peak_viewers", ascending=False).reset_index(drop=True)


def build_mart_game_market_structure(
    fact_streams: pd.DataFrame,
    dim_games: pd.DataFrame,
) -> pd.DataFrame:
    """Compute Supply-Demand (Viewers/Channel) and HHI concentration per game."""
    if fact_streams.empty:
        return pd.DataFrame()

    fs = fact_streams.copy()
    fs["game_id"] = fs["game_id"].astype(str)
    game_lookup = (
        dim_games.set_index(dim_games["game_id"].astype(str))["is_gaming_category"].to_dict()
        if not dim_games.empty
        else {}
    )

    # Step 1: Compute exact metrics WITHIN each snapshot first (prevents multi-snapshot bias!)
    snap_rows: list[dict[str, object]] = []
    for (snap_id, gid), grp in fs.groupby(["snapshot_id", "game_id"]):
        active_ch = grp["stream_id"].nunique()
        tot_viewers = int(grp["viewer_count"].sum())
        top1_viewers = int(grp["viewer_count"].max())
        snap_rows.append(
            {
                "snapshot_id": snap_id,
                "game_id": gid,
                "game_name": grp["game_name"].iloc[-1],
                "active_channels": active_ch,
                "total_viewers": tot_viewers,
                "viewers_per_channel": round(tot_viewers / active_ch, 2) if active_ch > 0 else 0.0,
                "hhi_index": compute_hhi_pct_squared(grp["viewer_count"]),
                "top1_share": round(top1_viewers / tot_viewers, 4) if tot_viewers > 0 else 0.0,
            }
        )

    per_snap_df = pd.DataFrame(snap_rows)
    agg = (
        per_snap_df.groupby("game_id", as_index=False)
        .agg(
            game_name=("game_name", "last"),
            snapshots_observed=("snapshot_id", "nunique"),
            avg_active_channels=("active_channels", "mean"),
            avg_total_viewers=("total_viewers", "mean"),
            avg_viewers_per_channel=("viewers_per_channel", "mean"),
            avg_hhi_index=("hhi_index", "mean"),
            avg_top1_share=("top1_share", "mean"),
        )
    )
    agg["avg_active_channels"] = agg["avg_active_channels"].round(1)
    agg["avg_total_viewers"] = agg["avg_total_viewers"].round(1)
    agg["avg_viewers_per_channel"] = agg["avg_viewers_per_channel"].round(2)
    agg["avg_hhi_index"] = agg["avg_hhi_index"].round(1)
    agg["avg_top1_share"] = agg["avg_top1_share"].round(4)

    grand_total = float(agg["avg_total_viewers"].sum())
    agg["market_viewer_share_pct"] = (
        ((agg["avg_total_viewers"] / grand_total) * 100.0).round(3)
        if grand_total > 0
        else 0.0
    )
    agg["is_gaming_category"] = agg["game_id"].map(
        lambda gid: bool(game_lookup.get(gid, gid != "0"))
    )

    # Classify games into 4 Strategic Market Quadrants (using U.S. DOJ HHI=2500 high-concentration cutoff & median demand)
    multi_ch = agg[agg["avg_active_channels"] >= 3]
    demand_benchmark = (
        float(multi_ch["avg_viewers_per_channel"].median())
        if not multi_ch.empty
        else float(agg["avg_viewers_per_channel"].median())
    )

    def _classify_quadrant(row: pd.Series) -> str:
        high_demand = row["avg_viewers_per_channel"] >= demand_benchmark
        high_concentration = row["avg_hhi_index"] >= 2500.0
        if high_demand and not high_concentration:
            return "blue_ocean_opportunity"
        if high_demand and high_concentration:
            return "superstar_monopoly"
        if not high_demand and not high_concentration:
            return "red_ocean_competitive"
        return "niche_concentrated"

    agg["market_quadrant"] = agg.apply(_classify_quadrant, axis=1)
    return agg.sort_values("avg_total_viewers", ascending=False).reset_index(drop=True)


def build_mart_creator_live_vs_vod(
    mart_sessions: pd.DataFrame,
    fact_videos: pd.DataFrame,
) -> pd.DataFrame:
    """Combine deduplicated Live session metrics, Engagement Rate & Valid Completed VODs."""
    if mart_sessions.empty:
        return pd.DataFrame()

    live = (
        mart_sessions.groupby("user_id", as_index=False)
        .agg(
            user_login=("user_login", "last"),
            user_name=("user_name", "last"),
            broadcaster_type=("broadcaster_type", "last"),
            follower_count=("follower_count", "max"),
            follower_tier=("follower_tier", "last"),
            account_age_days=("account_age_days", "max"),
            primary_language=("language", "last"),
            unique_live_sessions=("stream_id", "nunique"),
            max_peak_viewers=("peak_viewers", "max"),
            mean_live_viewers=("avg_viewers", "mean"),
            avg_live_engagement_rate=("live_engagement_rate", "mean"),
            uses_drops=("has_drops", "any"),
            has_branded_content=("is_branded_content", "any"),
            is_esports_creator=("is_esports_broadcast", "any"),
        )
    )
    live["mean_live_viewers"] = live["mean_live_viewers"].round(1)
    live["avg_live_engagement_rate"] = pd.to_numeric(
        live["avg_live_engagement_rate"], errors="coerce"
    ).round(6)

    if not fact_videos.empty:
        fv = fact_videos.copy()
        fv["user_id"] = fv["user_id"].astype(str)
        fv["video_id"] = fv["video_id"].astype(str)
        # Filter strictly to valid completed VODs & deduplicate video_id across snapshots
        valid_vods = (
            fv[fv["is_valid_completed_vod"].astype(bool)]
            .sort_values("collected_at")
            .drop_duplicates(subset=["video_id"], keep="last")
        )
        vod_agg = (
            valid_vods.groupby("user_id", as_index=False)
            .agg(
                completed_vod_count=("video_id", "nunique"),
                avg_vod_views=("view_count", "mean"),
                median_vod_views=("view_count", "median"),
                avg_vod_duration_hours=("duration_hours", "mean"),
                avg_vod_views_per_content_hour=("views_per_content_hour", "mean"),
                avg_vod_views_per_day_online=("views_per_day_online", "mean"),
            )
        )
        vod_agg["avg_vod_views"] = vod_agg["avg_vod_views"].round(1)
        vod_agg["median_vod_views"] = vod_agg["median_vod_views"].round(1)
        vod_agg["avg_vod_duration_hours"] = vod_agg["avg_vod_duration_hours"].round(2)
        vod_agg["avg_vod_views_per_content_hour"] = vod_agg[
            "avg_vod_views_per_content_hour"
        ].round(1)
        vod_agg["avg_vod_views_per_day_online"] = vod_agg[
            "avg_vod_views_per_day_online"
        ].round(1)

        merged = live.merge(vod_agg, on="user_id", how="left")
    else:
        merged = live.copy()
        merged["completed_vod_count"] = 0
        merged["avg_vod_views"] = pd.NA
        merged["median_vod_views"] = pd.NA
        merged["avg_vod_duration_hours"] = pd.NA
        merged["avg_vod_views_per_content_hour"] = pd.NA
        merged["avg_vod_views_per_day_online"] = pd.NA

    merged["completed_vod_count"] = (
        pd.to_numeric(merged["completed_vod_count"], errors="coerce")
        .fillna(0)
        .astype(int)
    )
    merged["vod_to_live_multiplier"] = [
        round(float(vod_v) / float(live_v), 2)
        if pd.notna(vod_v) and pd.notna(live_v) and float(live_v) > 0
        else pd.NA
        for vod_v, live_v in zip(merged["avg_vod_views"], merged["mean_live_viewers"])
    ]

    return merged.sort_values("mean_live_viewers", ascending=False).reset_index(drop=True)


def run_build_marts(processed_dir: Path = PROCESSED_DIR) -> dict[str, pd.DataFrame]:
    """Validate Silver datasets via Quality Gate, then compute & export Gold Marts."""
    setup_logger()
    tables = load_processed_tables(processed_dir=processed_dir)
    assert_quality_gate(tables)

    mart_sessions = build_mart_stream_sessions(
        tables["fact_streams"],
        tables["dim_creators"],
        tables["dim_games"],
    )
    mart_games = build_mart_game_market_structure(
        tables["fact_streams"],
        tables["dim_games"],
    )
    mart_creators = build_mart_creator_live_vs_vod(
        mart_sessions,
        tables["fact_videos"],
    )

    marts = {
        "mart_stream_sessions": mart_sessions,
        "mart_game_market_structure": mart_games,
        "mart_creator_live_vs_vod": mart_creators,
    }
    for name, df in marts.items():
        out_path = processed_dir / f"{name}.csv"
        df.to_csv(out_path, index=False, encoding="utf-8")
        logger.info("Saved Gold Mart %s -> %d rows x %d cols", out_path.name, len(df), len(df.columns))

    return marts


if __name__ == "__main__":
    run_build_marts()
