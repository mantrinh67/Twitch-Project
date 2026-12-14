from __future__ import annotations

import ast
import logging
import math
from pathlib import Path
import re

import numpy as np
import pandas as pd

try:
    from src.ingestion.bronze_storage import (
        BRONZE_DIR,
        RAW_SNAPSHOTS_DIR,
        detect_parquet_engine,
    )
    from src.ingestion.twitch_client import setup_logger
    from src.warehouse.load_bronze import SnapshotSource, discover_available_snapshots
except ImportError:
    from bronze_storage import (  # type: ignore[no-redef]
        BRONZE_DIR,
        RAW_SNAPSHOTS_DIR,
        detect_parquet_engine,
    )
    from twitch_client import setup_logger  # type: ignore[no-redef]
    from load_bronze import SnapshotSource, discover_available_snapshots  # type: ignore[no-redef]

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

DURATION_RE = re.compile(r"^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$")
BOT_CMD_RE = re.compile(r"(?:^|\s)![a-zA-Z0-9_]{2,}")
EMOJI_RE = re.compile(
    "["
    "\U0001F300-\U0001F9FF"
    "\U0001FA00-\U0001FAFF"
    "\U00002600-\U000027BF"
    "]"
)

DROPS_KEYWORDS = frozenset(
    {"dropsenabled", "drops有効", "drops", "drop", "!drops", "twitchdrops"}
)
ESPORTS_PATTERN = re.compile(
    r"\b(?:esports|e-sports|major|iem|esl|pgl|blast|vct|lck|lpl|lec|lcs|"
    r"worlds|ti\d+|bo1|bo3|bo5|playoffs|qualifier|grand\s*final|tournament|championship)\b"
    r"|киберспорт|대회|大会",
    re.IGNORECASE,
)

NON_GAMING_CATEGORY_NAMES = frozenset(
    {
        "uncategorized",
        "just chatting",
        "irl",
        "music",
        "art",
        "asmr",
        "talk shows & podcasts",
        "pools, hot tubs, and beaches",
        "special events",
        "sports",
        "animals, aquariums, and zoos",
        "makers & crafting",
        "food & drink",
        "science & technology",
        "travel & outdoors",
        "fitness & health",
        "politics",
        "dj",
        "djs",
    }
)

SHORT_VOD_THRESHOLD_SECONDS = 300  # < 5 minutes treated as broken/fragmented VOD

logger = logging.getLogger("twitch_ingestion.processing.clean")


def clean_id(series: pd.Series, default: str = "") -> pd.Series:
    cleaned = (
        series.fillna("")
        .astype(str)
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
    )
    return cleaned.replace({"": default, "nan": default, "None": default, "<NA>": default})


def clean_text(series: pd.Series) -> pd.Series:
    return (
        series.fillna("")
        .astype(str)
        .replace({"nan": "", "None": "", "<NA>": ""})
        .str.replace(r"[\r\n]+", " ", regex=True)
        .str.strip()
    )


def parse_tag_list(val: object) -> list[str]:
    if isinstance(val, (list, tuple, np.ndarray)):
        return [str(t).strip() for t in val if t is not None and str(t).strip()]
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return []
    raw = str(val).strip()
    if not raw or raw in ("nan", "None", "[]", "<NA>"):
        return []
    if raw.startswith("[") and raw.endswith("]"):
        try:
            parsed = ast.literal_eval(raw)
            if isinstance(parsed, list):
                return [str(t).strip() for t in parsed if str(t).strip()]
        except (ValueError, SyntaxError):
            pass
    return [t.strip() for t in raw.split(",") if t.strip()]


def parse_duration_seconds(val: object) -> int:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return 0
    match = DURATION_RE.match(str(val).strip())
    if not match:
        return 0
    h = int(match.group(1) or 0)
    m = int(match.group(2) or 0)
    s = int(match.group(3) or 0)
    return h * 3600 + m * 60 + s


def count_emojis(text: str) -> int:
    if not text:
        return 0
    return len(EMOJI_RE.findall(text))


def compute_uppercase_ratio(text: str) -> float:
    if not text:
        return 0.0
    letters = [ch for ch in text if ch.isalpha()]
    if not letters:
        return 0.0
    upper = sum(1 for ch in letters if ch.isupper())
    return round(upper / len(letters), 3)


def detect_has_drops(title: str, tags: list[str]) -> bool:
    lower_tags = {t.lower().strip() for t in tags}
    if lower_tags & DROPS_KEYWORDS or any("drop" in t for t in lower_tags):
        return True
    lower_title = title.lower()
    return "!drop" in lower_title or "[drops]" in lower_title or "drops enabled" in lower_title


def detect_is_esports(title: str, tags: list[str], delay_sec: int = 0) -> bool:
    if delay_sec and delay_sec >= 30:
        return True
    combined = f"{title} {' '.join(tags)}"
    return bool(ESPORTS_PATTERN.search(combined))


def classify_follower_tier(follower_count: object) -> str:
    if follower_count is None or pd.isna(follower_count):
        return "unsampled"
    cnt = int(follower_count)
    if cnt >= 1_000_000:
        return "mega_1m+"
    if cnt >= 100_000:
        return "macro_100k_1m"
    if cnt >= 10_000:
        return "mid_10k_100k"
    if cnt >= 1_000:
        return "micro_1k_10k"
    return "nano_<1k"


def _load_table_across_sources(
    sources: list[SnapshotSource],
    dataset_name: str,
    raw_snapshots_dir: Path = RAW_SNAPSHOTS_DIR,
) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    pq_engine = detect_parquet_engine()
    for src in sources:
        if src.source_type == "bronze_parquet" and pq_engine is not None:
            pq_path = src.directory / f"{dataset_name}.parquet"
            if pq_path.exists():
                df = pd.read_parquet(pq_path, engine=pq_engine)
                df["snapshot_id"] = src.snapshot_id
                frames.append(df)
                continue
        csv_path = (
            src.directory / f"{dataset_name}.csv"
            if src.source_type == "raw_csv"
            else raw_snapshots_dir / src.snapshot_id / f"{dataset_name}.csv"
        )
        if csv_path.exists():
            df = pd.read_csv(csv_path, dtype=str)
            df["snapshot_id"] = src.snapshot_id
            frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def load_all_raw_tables(
    bronze_root: Path = BRONZE_DIR,
    raw_snapshots_dir: Path = RAW_SNAPSHOTS_DIR,
) -> dict[str, pd.DataFrame]:
    """Load all discovered snapshots (preferring Bronze Parquet over Raw CSV)."""
    sources = discover_available_snapshots(
        bronze_root=bronze_root,
        raw_snapshots_dir=raw_snapshots_dir,
    )
    return {
        name: _load_table_across_sources(sources, name)
        for name in ("streams", "creators", "games", "channels", "videos")
    }


def clean_all_datasets(
    raw_tables: dict[str, pd.DataFrame],
) -> dict[str, pd.DataFrame]:
    """Execute full business cleaning, VOD noise filtering, tag explosion & feature engineering."""
    raw_streams = raw_tables.get("streams", pd.DataFrame())
    raw_creators = raw_tables.get("creators", pd.DataFrame())
    raw_games = raw_tables.get("games", pd.DataFrame())
    raw_channels = raw_tables.get("channels", pd.DataFrame())
    raw_videos = raw_tables.get("videos", pd.DataFrame())

    # --- 0. Prepare Channels Enrichment Lookup per (snapshot_id, broadcaster_id) ---
    if not raw_channels.empty:
        ch = raw_channels.copy()
        ch["broadcaster_id"] = clean_id(ch["broadcaster_id"])
        ch["snapshot_id"] = clean_text(ch["snapshot_id"]).replace("", "latest")
        ch["delay"] = pd.to_numeric(ch.get("delay", 0), errors="coerce").fillna(0).astype(int)
        ch["is_branded_content"] = (
            ch.get("is_branded_content", False)
            .astype(str)
            .str.lower()
            .isin(["true", "1"])
        )
        ch["follower_count"] = pd.to_numeric(
            ch.get("follower_count"), errors="coerce"
        ).astype("Int64")
        ch["follower_sampled"] = ch["follower_count"].notna()
        ch["classification_labels"] = (
            ch["content_classification_labels"].map(
                lambda x: ", ".join(parse_tag_list(x))
            )
            if "content_classification_labels" in ch.columns
            else ""
        )
        ch_dedup = ch.drop_duplicates(
            subset=["snapshot_id", "broadcaster_id"], keep="last"
        )[
            [
                "snapshot_id",
                "broadcaster_id",
                "delay",
                "is_branded_content",
                "follower_count",
                "follower_sampled",
                "classification_labels",
            ]
        ]
    else:
        ch_dedup = pd.DataFrame(
            columns=[
                "snapshot_id",
                "broadcaster_id",
                "delay",
                "is_branded_content",
                "follower_count",
                "follower_sampled",
                "classification_labels",
            ]
        )

    # --- 1. Clean Streams + Feature Engineering + Explode Tags ---
    if not raw_streams.empty:
        st = raw_streams.copy().rename(columns={"id": "stream_id"})
        st["stream_id"] = clean_id(st["stream_id"])
        st["user_id"] = clean_id(st["user_id"])
        st["game_id"] = clean_id(st["game_id"], default="0")
        st["game_name"] = clean_text(st["game_name"]).replace("", "Uncategorized")
        st["title"] = clean_text(st["title"])
        st["language"] = clean_text(st["language"]).str.lower().replace("", "other")
        st["snapshot_id"] = (
            clean_text(st["snapshot_id"]).replace("", "latest")
            if "snapshot_id" in st.columns
            else "latest"
        )

        st["viewer_count"] = (
            pd.to_numeric(st["viewer_count"], errors="coerce")
            .fillna(0)
            .clip(lower=0)
            .astype(int)
        )
        st["log_viewer_count"] = st["viewer_count"].map(lambda v: round(math.log1p(v), 4))
        st["is_mature"] = st["is_mature"].astype(str).str.lower().isin(["true", "1"])

        st["started_at"] = pd.to_datetime(st["started_at"], utc=True, errors="coerce")
        st["collected_at"] = pd.to_datetime(st["collected_at"], utc=True, errors="coerce")
        st["uptime_minutes"] = (
            ((st["collected_at"] - st["started_at"]).dt.total_seconds() / 60.0)
            .fillna(0.0)
            .round(1)
            .clip(lower=0.0)
        )

        # Merge channel enrichment (followers, branded content, delay, labels)
        st = st.merge(
            ch_dedup,
            left_on=["snapshot_id", "user_id"],
            right_on=["snapshot_id", "broadcaster_id"],
            how="left",
        )
        st["delay"] = pd.to_numeric(st["delay"], errors="coerce").fillna(0).astype(int)
        st["is_branded_content"] = (
            st["is_branded_content"].astype("boolean").fillna(False).astype(bool)
        )
        st["follower_count"] = pd.to_numeric(
            st["follower_count"], errors="coerce"
        ).astype("Int64")
        st["follower_sampled"] = st["follower_count"].notna()
        st["classification_labels"] = clean_text(st["classification_labels"])

        # Live Engagement Rate = viewer_count / follower_count (only when follower_count > 0)
        valid_followers = st["follower_count"].where(st["follower_count"] > 0, pd.NA)
        st["live_engagement_rate"] = (
            (st["viewer_count"].astype("Float64") / valid_followers.astype("Float64"))
            .round(6)
        )

        tag_lists = st["tags"].map(parse_tag_list) if "tags" in st.columns else pd.Series([[]] * len(st))
        st["tag_list"] = tag_lists
        st["tags_clean"] = tag_lists.map(lambda items: ", ".join(items))
        st["tag_count"] = tag_lists.map(len)

        # Deep DA text & behavioral features
        st["has_drops"] = [
            detect_has_drops(title, tags)
            for title, tags in zip(st["title"], tag_lists)
        ]
        st["is_esports_broadcast"] = [
            detect_is_esports(title, tags, dly)
            for title, tags, dly in zip(st["title"], tag_lists, st["delay"])
        ]
        st["has_bot_commands"] = st["title"].map(lambda t: bool(BOT_CMD_RE.search(t)))
        st["emoji_count"] = st["title"].map(count_emojis)
        st["uppercase_ratio"] = st["title"].map(compute_uppercase_ratio)
        st["thumbnail_url"] = (
            clean_text(st["thumbnail_url"])
            .str.replace("{width}x{height}", "1280x720", regex=False)
        )

        st = (
            st.drop_duplicates(subset=["stream_id", "snapshot_id"], keep="last")
            .reset_index(drop=True)
        )

        # Build 1NF normalized Bridge & Dim Tags tables
        bridge_rows: list[dict[str, str]] = []
        tag_display_lookup: dict[str, str] = {}
        for sid, snap_id, tlist in zip(st["stream_id"], st["snapshot_id"], st["tag_list"]):
            seen_slugs: set[str] = set()
            for raw_tag in tlist:
                slug = raw_tag.strip().lower()
                if not slug or slug in seen_slugs:
                    continue
                seen_slugs.add(slug)
                bridge_rows.append(
                    {
                        "snapshot_id": snap_id,
                        "stream_id": sid,
                        "tag_slug": slug,
                        "tag_raw": raw_tag.strip(),
                    }
                )
                tag_display_lookup.setdefault(slug, raw_tag.strip())

        bridge_stream_tags = pd.DataFrame(
            bridge_rows, columns=["snapshot_id", "stream_id", "tag_slug", "tag_raw"]
        )
        dim_tags = pd.DataFrame(
            [
                {
                    "tag_slug": slug,
                    "tag_display": disp,
                    "is_drops_tag": slug in DROPS_KEYWORDS or "drop" in slug,
                }
                for slug, disp in sorted(tag_display_lookup.items())
            ],
            columns=["tag_slug", "tag_display", "is_drops_tag"],
        )

        stream_cols = [
            "stream_id",
            "snapshot_id",
            "user_id",
            "user_login",
            "user_name",
            "game_id",
            "game_name",
            "title",
            "viewer_count",
            "log_viewer_count",
            "follower_count",
            "follower_sampled",
            "live_engagement_rate",
            "language",
            "is_mature",
            "is_branded_content",
            "delay",
            "classification_labels",
            "has_drops",
            "is_esports_broadcast",
            "has_bot_commands",
            "emoji_count",
            "uppercase_ratio",
            "tags_clean",
            "tag_count",
            "started_at",
            "collected_at",
            "uptime_minutes",
            "thumbnail_url",
        ]
        fact_streams = st[stream_cols].copy()
    else:
        fact_streams = pd.DataFrame()
        bridge_stream_tags = pd.DataFrame(
            columns=["snapshot_id", "stream_id", "tag_slug", "tag_raw"]
        )
        dim_tags = pd.DataFrame(columns=["tag_slug", "tag_display", "is_drops_tag"])

    # --- 2. Clean Creators (with latest follower enrichment + follower_tier) ---
    if not raw_creators.empty:
        cr = raw_creators.copy().rename(columns={"id": "user_id"})
        cr["user_id"] = clean_id(cr["user_id"])
        cr["snapshot_id"] = (
            clean_text(cr["snapshot_id"]).replace("", "latest")
            if "snapshot_id" in cr.columns
            else "latest"
        )
        cr["broadcaster_type"] = (
            clean_text(cr["broadcaster_type"]).str.lower().replace("", "normal")
        )
        cr["type"] = clean_text(cr["type"]).str.lower().replace("", "user")
        cr["description"] = clean_text(cr["description"])
        cr["created_at"] = pd.to_datetime(cr["created_at"], utc=True, errors="coerce")
        cr["collected_at"] = pd.to_datetime(cr["collected_at"], utc=True, errors="coerce")
        cr["account_age_days"] = (
            ((cr["collected_at"] - cr["created_at"]).dt.total_seconds() / 86400.0)
            .round(0)
            .astype("Int64")
        )

        # Attach latest observed follower_count per user_id across snapshots
        if not ch_dedup.empty:
            latest_followers = (
                ch_dedup[ch_dedup["follower_count"].notna()]
                .sort_values("snapshot_id")
                .drop_duplicates(subset=["broadcaster_id"], keep="last")[
                    ["broadcaster_id", "follower_count"]
                ]
            )
            cr = cr.merge(
                latest_followers,
                left_on="user_id",
                right_on="broadcaster_id",
                how="left",
            )
        else:
            cr["follower_count"] = pd.Series([pd.NA] * len(cr), dtype="Int64")

        cr["follower_count"] = pd.to_numeric(
            cr["follower_count"], errors="coerce"
        ).astype("Int64")
        cr["follower_tier"] = cr["follower_count"].map(classify_follower_tier)

        creator_cols = [
            "user_id",
            "login",
            "display_name",
            "broadcaster_type",
            "type",
            "follower_count",
            "follower_tier",
            "description",
            "created_at",
            "account_age_days",
            "profile_image_url",
            "offline_image_url",
            "collected_at",
        ]
        dim_creators = (
            cr.sort_values("collected_at")
            .drop_duplicates(subset=["user_id"], keep="last")[creator_cols]
            .reset_index(drop=True)
        )
    else:
        dim_creators = pd.DataFrame()

    # --- 3. Clean Games + Distinguish Gaming vs Non-Gaming / IRL ---
    if not raw_games.empty:
        gm = raw_games.copy().rename(columns={"id": "game_id", "name": "game_name"})
        gm["game_id"] = clean_id(gm["game_id"], default="0")
        gm["game_name"] = clean_text(gm["game_name"]).replace("", "Uncategorized")
        gm["igdb_id"] = clean_id(gm["igdb_id"])
        gm["box_art_url"] = (
            clean_text(gm["box_art_url"])
            .str.replace("{width}x{height}", "285x380", regex=False)
        )
        gm["collected_at"] = pd.to_datetime(gm["collected_at"], utc=True, errors="coerce")

        dim_games = (
            gm.sort_values("collected_at")
            .drop_duplicates(subset=["game_id"], keep="last")[
                ["game_id", "game_name", "igdb_id", "box_art_url", "collected_at"]
            ]
            .copy()
        )
        if "0" not in set(dim_games["game_id"]):
            uncat = pd.DataFrame(
                [
                    {
                        "game_id": "0",
                        "game_name": "Uncategorized",
                        "igdb_id": "",
                        "box_art_url": "",
                        "collected_at": pd.Timestamp.now(tz="UTC"),
                    }
                ]
            )
            dim_games = pd.concat([uncat, dim_games], ignore_index=True)

        dim_games["is_gaming_category"] = [
            (gid != "0") and (gname.strip().lower() not in NON_GAMING_CATEGORY_NAMES)
            for gid, gname in zip(dim_games["game_id"], dim_games["game_name"])
        ]
        dim_games = dim_games[
            [
                "game_id",
                "game_name",
                "igdb_id",
                "is_gaming_category",
                "box_art_url",
                "collected_at",
            ]
        ].reset_index(drop=True)
    else:
        dim_games = pd.DataFrame()

    # --- 4. Clean Videos + Isolate Live-Recording Noise & Short Broken Fragments ---
    if not raw_videos.empty:
        vd = raw_videos.copy().rename(columns={"id": "video_id"})
        vd["video_id"] = clean_id(vd["video_id"])
        vd["stream_id"] = clean_id(vd["stream_id"])
        vd["user_id"] = clean_id(vd["user_id"])
        vd["snapshot_id"] = (
            clean_text(vd["snapshot_id"]).replace("", "latest")
            if "snapshot_id" in vd.columns
            else "latest"
        )
        vd["title"] = clean_text(vd["title"])
        vd["language"] = clean_text(vd["language"]).str.lower().replace("", "other")
        vd["view_count"] = (
            pd.to_numeric(vd["view_count"], errors="coerce")
            .fillna(0)
            .clip(lower=0)
            .astype(int)
        )
        vd["duration_seconds"] = vd["duration"].map(parse_duration_seconds)
        vd["duration_hours"] = (vd["duration_seconds"] / 3600.0).round(3)

        # Exact views per 1 hour of content duration (computed from unrounded seconds!)
        exact_hours = vd["duration_seconds"] / 3600.0
        vd["views_per_content_hour"] = [
            round(vc / hrs, 1) if hrs > 0 else 0.0
            for vc, hrs in zip(vd["view_count"], exact_hours)
        ]
        # Keep backward-compatible alias views_per_hour pointing to exact metric
        vd["views_per_hour"] = vd["views_per_content_hour"]

        vd["created_at"] = pd.to_datetime(vd["created_at"], utc=True, errors="coerce")
        vd["published_at"] = pd.to_datetime(vd["published_at"], utc=True, errors="coerce")
        vd["collected_at"] = pd.to_datetime(vd["collected_at"], utc=True, errors="coerce")

        # VOD age since publication + daily view accumulation velocity
        vd["vod_age_days"] = (
            ((vd["collected_at"] - vd["published_at"]).dt.total_seconds() / 86400.0)
            .fillna(0.0)
            .clip(lower=0.0)
            .round(3)
        )
        vd["views_per_day_online"] = [
            round(vc / max(age, 1.0 / 24.0), 1)
            for vc, age in zip(vd["view_count"], vd["vod_age_days"])
        ]

        raw_thumb = clean_text(vd["thumbnail_url"])
        active_stream_pairs: set[tuple[str, str]] = (
            set(zip(fact_streams["snapshot_id"], fact_streams["stream_id"]))
            if not fact_streams.empty
            else set()
        )
        vd["is_live_recording"] = [
            ("404_processing" in thumb)
            or (bool(sid) and (snap_id, sid) in active_stream_pairs)
            for thumb, snap_id, sid in zip(raw_thumb, vd["snapshot_id"], vd["stream_id"])
        ]
        vd["is_short_fragment"] = vd["duration_seconds"] < SHORT_VOD_THRESHOLD_SECONDS
        vd["is_valid_completed_vod"] = (~vd["is_live_recording"]) & (~vd["is_short_fragment"])

        vd["has_drops"] = vd["title"].map(lambda t: detect_has_drops(t, []))
        vd["is_esports_broadcast"] = vd["title"].map(lambda t: detect_is_esports(t, [], 0))
        vd["has_bot_commands"] = vd["title"].map(lambda t: bool(BOT_CMD_RE.search(t)))
        vd["emoji_count"] = vd["title"].map(count_emojis)

        vd["thumbnail_url"] = raw_thumb.str.replace(
            "%{width}x%{height}", "640x360", regex=False
        )

        video_cols = [
            "video_id",
            "snapshot_id",
            "stream_id",
            "user_id",
            "user_login",
            "user_name",
            "title",
            "type",
            "viewable",
            "language",
            "view_count",
            "duration",
            "duration_seconds",
            "duration_hours",
            "views_per_content_hour",
            "views_per_hour",
            "vod_age_days",
            "views_per_day_online",
            "is_live_recording",
            "is_short_fragment",
            "is_valid_completed_vod",
            "has_drops",
            "is_esports_broadcast",
            "has_bot_commands",
            "emoji_count",
            "created_at",
            "published_at",
            "collected_at",
            "url",
            "thumbnail_url",
        ]
        fact_videos = (
            vd.sort_values("collected_at")
            .drop_duplicates(subset=["snapshot_id", "video_id"], keep="last")[video_cols]
            .reset_index(drop=True)
        )
    else:
        fact_videos = pd.DataFrame()

    return {
        "fact_streams": fact_streams,
        "fact_videos": fact_videos,
        "dim_creators": dim_creators,
        "dim_games": dim_games,
        "dim_tags": dim_tags,
        "bridge_stream_tags": bridge_stream_tags,
    }


def run_clean_pipeline(
    bronze_root: Path = BRONZE_DIR,
    raw_snapshots_dir: Path = RAW_SNAPSHOTS_DIR,
    output_dir: Path = PROCESSED_DIR,
) -> dict[str, pd.DataFrame]:
    """Load all local snapshots, clean & engineer features, and save Silver tables."""
    setup_logger()
    raw_tables = load_all_raw_tables(
        bronze_root=bronze_root,
        raw_snapshots_dir=raw_snapshots_dir,
    )
    cleaned = clean_all_datasets(raw_tables)
    output_dir.mkdir(parents=True, exist_ok=True)

    for table_name, df in cleaned.items():
        if df.empty:
            continue
        out_csv = output_dir / f"{table_name}.csv"
        df.to_csv(out_csv, index=False, encoding="utf-8")
        logger.info("Saved %s -> %d rows x %d cols", out_csv.name, len(df), len(df.columns))

    if not cleaned["fact_videos"].empty:
        fv = cleaned["fact_videos"]
        logger.info(
            "VOD cleaning diagnostics: total=%d | live_recording=%d | short_fragment=%d | valid_completed=%d",
            len(fv),
            int(fv["is_live_recording"].sum()),
            int(fv["is_short_fragment"].sum()),
            int(fv["is_valid_completed_vod"].sum()),
        )

    return cleaned


if __name__ == "__main__":
    run_clean_pipeline()
