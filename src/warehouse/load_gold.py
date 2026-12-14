from __future__ import annotations

import hashlib
import logging
from pathlib import Path
from typing import Any

import pandas as pd

try:
    from src.ingestion.twitch_client import setup_logger
    from src.processing.clean_data import clean_all_datasets, load_all_raw_tables
    from src.warehouse.db import connect_postgres, init_warehouse_schemas
except ImportError:
    from twitch_client import setup_logger  # type: ignore[no-redef]
    from clean_data import clean_all_datasets, load_all_raw_tables  # type: ignore[no-redef]
    from db import connect_postgres, init_warehouse_schemas  # type: ignore[no-redef]

PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_DDL_PATH = PROJECT_ROOT / "sql" / "init" / "02_init_gold_kimball.sql"

logger = logging.getLogger("twitch_ingestion.warehouse.load_gold")


def compute_creator_scd_hash(
    broadcaster_type: str,
    display_name: str,
    follower_tier: str,
) -> str:
    """Compute SHA-256 fingerprint of SCD Type 2 tracked creator attributes."""
    payload = f"{broadcaster_type.strip().lower()}|{display_name.strip()}|{follower_tier.strip().lower()}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def classify_prime_window(hour_utc: int) -> str:
    if 0 <= hour_utc < 5:
        return "americas_prime"
    if 5 <= hour_utc < 11:
        return "apac_cis_daytime"
    if 11 <= hour_utc < 16:
        return "apac_evening_eu_afternoon"
    if 16 <= hour_utc < 22:
        return "eu_prime_us_daytime"
    return "eu_late_americas_early"


def build_scd2_creator_history(
    creator_snapshots_df: pd.DataFrame,
) -> pd.DataFrame:
    """Pure SCD Type 2 engine building versioned creator rows across chronological snapshots.

    Whenever broadcaster_type, display_name, or follower_tier changes for a user_id,
    expires the previous active record (valid_to = new_collected_at, is_current = False)
    and inserts a new active record (valid_from = new_collected_at, is_current = True).
    """
    cols = [
        "creator_sk",
        "user_id",
        "login",
        "display_name",
        "broadcaster_type",
        "follower_count",
        "follower_tier",
        "account_created_at",
        "profile_image_url",
        "scd_hash",
        "valid_from",
        "valid_to",
        "is_current",
    ]
    if creator_snapshots_df.empty:
        return pd.DataFrame(columns=cols)

    ordered = creator_snapshots_df.sort_values(["collected_at", "user_id"]).reset_index(
        drop=True
    )
    history: list[dict[str, Any]] = []
    active_idx_by_user: dict[str, int] = {}
    next_sk = 1

    for row in ordered.to_dict("records"):
        uid = str(row["user_id"]).strip()
        if not uid:
            continue
        btype = str(row.get("broadcaster_type") or "normal").strip().lower() or "normal"
        dname = str(row.get("display_name") or "").strip()
        ftier = str(row.get("follower_tier") or "unsampled").strip().lower()
        obs_ts = pd.to_datetime(row.get("collected_at"), utc=True)
        row_hash = compute_creator_scd_hash(btype, dname, ftier)

        if uid not in active_idx_by_user:
            history.append(
                {
                    "creator_sk": next_sk,
                    "user_id": uid,
                    "login": row.get("login", ""),
                    "display_name": dname,
                    "broadcaster_type": btype,
                    "follower_count": row.get("follower_count"),
                    "follower_tier": ftier,
                    "account_created_at": row.get("created_at"),
                    "profile_image_url": row.get("profile_image_url", ""),
                    "scd_hash": row_hash,
                    "valid_from": obs_ts,
                    "valid_to": pd.NaT,
                    "is_current": True,
                }
            )
            active_idx_by_user[uid] = len(history) - 1
            next_sk += 1
        else:
            cur_pos = active_idx_by_user[uid]
            cur_rec = history[cur_pos]
            if cur_rec["scd_hash"] != row_hash:
                # SCD Type 2 Transition: expire old record & open new version
                cur_rec["valid_to"] = obs_ts
                cur_rec["is_current"] = False

                history.append(
                    {
                        "creator_sk": next_sk,
                        "user_id": uid,
                        "login": row.get("login", ""),
                        "display_name": dname,
                        "broadcaster_type": btype,
                        "follower_count": (
                            row.get("follower_count")
                            if pd.notna(row.get("follower_count"))
                            else cur_rec["follower_count"]
                        ),
                        "follower_tier": ftier,
                        "account_created_at": row.get("created_at"),
                        "profile_image_url": row.get("profile_image_url", ""),
                        "scd_hash": row_hash,
                        "valid_from": obs_ts,
                        "valid_to": pd.NaT,
                        "is_current": True,
                    }
                )
                active_idx_by_user[uid] = len(history) - 1
                next_sk += 1
            else:
                # SCD Type 1 in-place update for non-tracked numeric follower_count refresh
                if pd.notna(row.get("follower_count")):
                    cur_rec["follower_count"] = row.get("follower_count")

    return pd.DataFrame(history, columns=cols)


def _scalar(val: Any) -> Any:
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(val, "item") and callable(val.item):
        return val.item()
    return val


def load_gold_star_schema(conn: Any) -> dict[str, int]:
    """Initialize and populate PostgreSQL gold.* Kimball Star Schema idempotently."""
    from psycopg2.extras import execute_values

    init_warehouse_schemas(conn, GOLD_DDL_PATH)
    raw_tables = load_all_raw_tables()
    cleaned = clean_all_datasets(raw_tables)

    fact_streams = cleaned["fact_streams"]
    fact_videos = cleaned["fact_videos"]
    dim_games = cleaned["dim_games"]
    dim_tags = cleaned["dim_tags"]
    bridge_tags = cleaned["bridge_stream_tags"]

    with conn.cursor() as cur:
        # 1. Populate dim_time (24 UTC hours)
        time_rows = [
            (
                h,
                h,
                (h + 7) % 24,
                (h - 5) % 24,
                (h + 1) % 24,
                classify_prime_window(h),
            )
            for h in range(24)
        ]
        execute_values(
            cur,
            """
            INSERT INTO gold.dim_time (
                time_key, hour_utc, hour_ict_vn, hour_us_east, hour_eu_central, prime_region_window
            ) VALUES %s
            ON CONFLICT (time_key) DO UPDATE SET
                prime_region_window = EXCLUDED.prime_region_window;
            """,
            time_rows,
        )

        # 2. Populate dim_date from observed collected_at dates
        timestamps = pd.concat(
            [
                fact_streams["collected_at"] if not fact_streams.empty else pd.Series(dtype="datetime64[ns, UTC]"),
                fact_videos["collected_at"] if not fact_videos.empty else pd.Series(dtype="datetime64[ns, UTC]"),
            ],
            ignore_index=True,
        ).dropna()
        unique_dates = sorted({ts.date() for ts in pd.to_datetime(timestamps, utc=True)})
        if unique_dates:
            date_rows = [
                (
                    int(d.strftime("%Y%m%d")),
                    d,
                    d.weekday(),
                    d.strftime("%A"),
                    d.weekday() >= 5,
                    d.month,
                    d.year,
                )
                for d in unique_dates
            ]
            execute_values(
                cur,
                """
                INSERT INTO gold.dim_date (
                    date_key, full_date, day_of_week, day_name, is_weekend, month_num, year_num
                ) VALUES %s
                ON CONFLICT (date_key) DO NOTHING;
                """,
                date_rows,
            )

        # 3. Upsert dim_games & fetch game_id -> game_sk map
        if not dim_games.empty:
            game_rows = [
                (
                    str(r.game_id),
                    str(r.game_name),
                    str(r.igdb_id) if r.igdb_id else None,
                    bool(r.is_gaming_category),
                    str(r.box_art_url) if r.box_art_url else None,
                )
                for r in dim_games.itertuples(index=False)
            ]
            execute_values(
                cur,
                """
                INSERT INTO gold.dim_games (game_id, game_name, igdb_id, is_gaming_category, box_art_url)
                VALUES %s
                ON CONFLICT (game_id) DO UPDATE SET
                    game_name = EXCLUDED.game_name,
                    igdb_id = EXCLUDED.igdb_id,
                    is_gaming_category = EXCLUDED.is_gaming_category,
                    box_art_url = EXCLUDED.box_art_url,
                    updated_at = NOW();
                """,
                game_rows,
            )
        cur.execute("SELECT game_id, game_sk FROM gold.dim_games;")
        game_sk_map = {str(gid): int(gsk) for gid, gsk in cur.fetchall()}

        # 4. Upsert SCD Type 2 dim_creators across chronological creator snapshots
        raw_cr = raw_tables["creators"]
        raw_ch = raw_tables["channels"]
        creator_snaps = cleaned["dim_creators"].copy()
        if not raw_cr.empty:
            # Build per-snapshot creator states so real promotions across snapshots create SCD2 versions
            per_snap_cleaned = clean_all_datasets(
                {
                    "streams": pd.DataFrame(),
                    "games": pd.DataFrame(),
                    "videos": pd.DataFrame(),
                    "creators": raw_cr,
                    "channels": raw_ch,
                }
            )
            # Re-extract chronological snapshot-level creators
            cr_tmp = raw_cr.copy().rename(columns={"id": "user_id"})
            cr_tmp["user_id"] = cr_tmp["user_id"].astype(str).str.strip()
            cr_tmp["broadcaster_type"] = (
                cr_tmp["broadcaster_type"].fillna("").astype(str).str.strip().str.lower().replace("", "normal")
            )
            cr_tmp["collected_at"] = pd.to_datetime(cr_tmp["collected_at"], utc=True, errors="coerce")
            cr_tmp["created_at"] = pd.to_datetime(cr_tmp["created_at"], utc=True, errors="coerce")
            ft_map = dict(
                zip(
                    per_snap_cleaned["dim_creators"]["user_id"],
                    per_snap_cleaned["dim_creators"]["follower_tier"],
                )
            )
            fc_map = dict(
                zip(
                    per_snap_cleaned["dim_creators"]["user_id"],
                    per_snap_cleaned["dim_creators"]["follower_count"],
                )
            )
            cr_tmp["follower_tier"] = cr_tmp["user_id"].map(lambda u: ft_map.get(u, "unsampled"))
            cr_tmp["follower_count"] = cr_tmp["user_id"].map(fc_map)
            creator_snaps = cr_tmp

        # Bulk SCD Type 2 Sync (replaces row-by-row N+1 SQL round-trips with 3 bulk queries)
        cur.execute(
            "SELECT user_id, creator_sk, scd_hash FROM gold.dim_creators WHERE is_current = TRUE;"
        )
        db_current: dict[str, tuple[int, str]] = {
            str(uid): (int(csk), str(shash)) for uid, csk, shash in cur.fetchall()
        }

        scd2_history = build_scd2_creator_history(creator_snaps)
        rows_to_expire: list[tuple[Any, int]] = []
        rows_to_insert: list[tuple[Any, ...]] = []

        if not scd2_history.empty:
            for uid, grp in scd2_history.groupby("user_id", sort=False):
                uid_str = str(uid)
                if uid_str not in db_current:
                    for rec in grp.to_dict("records"):
                        rows_to_insert.append(
                            (
                                uid_str,
                                _scalar(rec.get("login")),
                                _scalar(rec.get("display_name")) or "",
                                str(rec["broadcaster_type"]),
                                _scalar(rec.get("follower_count")),
                                str(rec["follower_tier"]),
                                _scalar(rec.get("account_created_at")),
                                _scalar(rec.get("profile_image_url")),
                                str(rec["scd_hash"]),
                                _scalar(rec.get("valid_from")),
                                _scalar(rec.get("valid_to")),
                                bool(rec["is_current"]),
                            )
                        )
                else:
                    existing_sk, existing_hash = db_current[uid_str]
                    latest = grp.iloc[-1].to_dict()
                    if str(latest["scd_hash"]) != existing_hash:
                        rows_to_expire.append((_scalar(latest.get("valid_from")), existing_sk))
                        rows_to_insert.append(
                            (
                                uid_str,
                                _scalar(latest.get("login")),
                                _scalar(latest.get("display_name")) or "",
                                str(latest["broadcaster_type"]),
                                _scalar(latest.get("follower_count")),
                                str(latest["follower_tier"]),
                                _scalar(latest.get("account_created_at")),
                                _scalar(latest.get("profile_image_url")),
                                str(latest["scd_hash"]),
                                _scalar(latest.get("valid_from")),
                                None,
                                True,
                            )
                        )

        if rows_to_expire:
            execute_values(
                cur,
                """
                UPDATE gold.dim_creators AS d
                SET valid_to = v.valid_to::timestamptz,
                    is_current = FALSE
                FROM (VALUES %s) AS v(valid_to, creator_sk)
                WHERE d.creator_sk = v.creator_sk::bigint;
                """,
                rows_to_expire,
                page_size=1000,
            )

        if rows_to_insert:
            execute_values(
                cur,
                """
                INSERT INTO gold.dim_creators (
                    user_id, login, display_name, broadcaster_type, follower_count,
                    follower_tier, account_created_at, profile_image_url,
                    scd_hash, valid_from, valid_to, is_current
                ) VALUES %s;
                """,
                rows_to_insert,
                page_size=1000,
            )

        cur.execute("SELECT user_id, creator_sk FROM gold.dim_creators WHERE is_current = TRUE;")
        creator_sk_map = {str(uid): int(csk) for uid, csk in cur.fetchall()}

        # 5. Upsert dim_tags
        if not dim_tags.empty:
            tag_rows = [
                (str(r.tag_slug), str(r.tag_display), bool(r.is_drops_tag))
                for r in dim_tags.itertuples(index=False)
            ]
            execute_values(
                cur,
                """
                INSERT INTO gold.dim_tags (tag_slug, tag_display, is_drops_tag)
                VALUES %s
                ON CONFLICT (tag_slug) DO NOTHING;
                """,
                tag_rows,
            )
        cur.execute("SELECT tag_slug, tag_sk FROM gold.dim_tags;")
        tag_sk_map = {str(slug): int(tsk) for slug, tsk in cur.fetchall()}

        # 6. Upsert fact_stream_snapshots
        stream_loaded = 0
        if not fact_streams.empty:
            fs_rows = []
            for r in fact_streams.to_dict("records"):
                ts = pd.to_datetime(r["collected_at"], utc=True)
                fs_rows.append(
                    (
                        str(r["snapshot_id"]),
                        str(r["stream_id"]),
                        creator_sk_map.get(str(r["user_id"])),
                        game_sk_map.get(str(r["game_id"]), game_sk_map.get("0")),
                        int(ts.strftime("%Y%m%d")),
                        int(ts.hour),
                        str(r["user_id"]),
                        str(r["game_id"]),
                        str(r["language"]),
                        int(r["viewer_count"]),
                        float(r["log_viewer_count"]),
                        _scalar(r["follower_count"]),
                        bool(r["follower_sampled"]),
                        _scalar(r["live_engagement_rate"]),
                        float(r["uptime_minutes"]),
                        bool(r["is_mature"]),
                        bool(r["is_branded_content"]),
                        int(r["delay"]),
                        bool(r["has_drops"]),
                        bool(r["is_esports_broadcast"]),
                        bool(r["has_bot_commands"]),
                        int(r["emoji_count"]),
                        float(r["uppercase_ratio"]),
                        int(r["tag_count"]),
                        _scalar(r["title"]),
                        _scalar(r["started_at"]),
                        _scalar(r["collected_at"]),
                    )
                )
            execute_values(
                cur,
                """
                INSERT INTO gold.fact_stream_snapshots (
                    snapshot_id, stream_id, creator_sk, game_sk, date_key, time_key,
                    user_id, game_id, language, viewer_count, log_viewer_count,
                    follower_count, follower_sampled, live_engagement_rate, uptime_minutes,
                    is_mature, is_branded_content, delay_seconds, has_drops,
                    is_esports_broadcast, has_bot_commands, emoji_count, uppercase_ratio,
                    tag_count, title, started_at, collected_at
                ) VALUES %s
                ON CONFLICT (snapshot_id, stream_id) DO UPDATE SET
                    viewer_count = EXCLUDED.viewer_count,
                    follower_count = EXCLUDED.follower_count,
                    live_engagement_rate = EXCLUDED.live_engagement_rate;
                """,
                fs_rows,
                page_size=1000,
            )
            stream_loaded = len(fs_rows)

        # 7. Upsert bridge_stream_tags
        bridge_loaded = 0
        if not bridge_tags.empty:
            b_rows = [
                (str(r.snapshot_id), str(r.stream_id), tag_sk_map[str(r.tag_slug)])
                for r in bridge_tags.itertuples(index=False)
                if str(r.tag_slug) in tag_sk_map
            ]
            if b_rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO gold.bridge_stream_tags (snapshot_id, stream_id, tag_sk)
                    VALUES %s
                    ON CONFLICT (snapshot_id, stream_id, tag_sk) DO NOTHING;
                    """,
                    b_rows,
                    page_size=2000,
                )
                bridge_loaded = len(b_rows)

        # 8. Upsert fact_videos
        video_loaded = 0
        if not fact_videos.empty:
            fv_rows = [
                (
                    str(r["snapshot_id"]),
                    str(r["video_id"]),
                    _scalar(r["stream_id"]),
                    creator_sk_map.get(str(r["user_id"])),
                    str(r["user_id"]),
                    str(r["language"]),
                    int(r["view_count"]),
                    int(r["duration_seconds"]),
                    float(r["duration_hours"]),
                    float(r["views_per_content_hour"]),
                    float(r["vod_age_days"]),
                    float(r["views_per_day_online"]),
                    bool(r["is_live_recording"]),
                    bool(r["is_short_fragment"]),
                    bool(r["is_valid_completed_vod"]),
                    bool(r["has_drops"]),
                    bool(r["is_esports_broadcast"]),
                    bool(r["has_bot_commands"]),
                    int(r["emoji_count"]),
                    _scalar(r["published_at"]),
                    _scalar(r["collected_at"]),
                )
                for r in fact_videos.to_dict("records")
            ]
            execute_values(
                cur,
                """
                INSERT INTO gold.fact_videos (
                    snapshot_id, video_id, stream_id, creator_sk, user_id, language,
                    view_count, duration_seconds, duration_hours, views_per_content_hour,
                    vod_age_days, views_per_day_online, is_live_recording,
                    is_short_fragment, is_valid_completed_vod, has_drops,
                    is_esports_broadcast, has_bot_commands, emoji_count,
                    published_at, collected_at
                ) VALUES %s
                ON CONFLICT (snapshot_id, video_id) DO UPDATE SET
                    view_count = EXCLUDED.view_count,
                    is_live_recording = EXCLUDED.is_live_recording,
                    is_valid_completed_vod = EXCLUDED.is_valid_completed_vod;
                """,
                fv_rows,
                page_size=1000,
            )
            video_loaded = len(fv_rows)

    conn.commit()
    summary = {
        "dim_creators": len(creator_sk_map),
        "dim_games": len(game_sk_map),
        "dim_tags": len(tag_sk_map),
        "fact_stream_snapshots": stream_loaded,
        "bridge_stream_tags": bridge_loaded,
        "fact_videos": video_loaded,
    }
    logger.info("Loaded Gold Kimball Star Schema -> %s", summary)
    return summary


if __name__ == "__main__":
    setup_logger()
    connection = connect_postgres()
    try:
        load_gold_star_schema(connection)
    finally:
        connection.close()
