from __future__ import annotations

import os
from pathlib import Path
import sys

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.processing.build_marts import compute_gini
from src.processing.clean_data import PROCESSED_DIR
from src.warehouse.db import connect_postgres


def load_dashboard_data(
    prefer_postgres: bool = True,
    processed_dir: Path = PROCESSED_DIR,
) -> tuple[dict[str, pd.DataFrame], str]:
    """Load Gold Analytical Marts from PostgreSQL when active, with local CSV fallback."""
    if prefer_postgres and os.getenv("DISABLE_DASHBOARD_PG", "0") != "1":
        try:
            conn = connect_postgres()
            try:
                sessions = pd.read_sql("SELECT * FROM gold.vw_mart_stream_sessions;", conn)
                games = pd.read_sql("SELECT * FROM gold.vw_mart_game_market_structure;", conn)
                videos = pd.read_sql("SELECT * FROM gold.fact_videos;", conn)
            finally:
                conn.close()
            creators_csv = processed_dir / "mart_creator_live_vs_vod.csv"
            creators = pd.read_csv(creators_csv, low_memory=False) if creators_csv.exists() else pd.DataFrame()
            if not sessions.empty and not games.empty:
                return (
                    {
                        "sessions": sessions,
                        "games": games,
                        "creators": creators,
                        "videos": videos,
                    },
                    "PostgreSQL 16 (gold.*)",
                )
        except Exception:
            pass

    return (
        {
            "sessions": pd.read_csv(processed_dir / "mart_stream_sessions.csv", low_memory=False),
            "games": pd.read_csv(processed_dir / "mart_game_market_structure.csv", low_memory=False),
            "creators": pd.read_csv(processed_dir / "mart_creator_live_vs_vod.csv", low_memory=False),
            "videos": pd.read_csv(processed_dir / "fact_videos.csv", low_memory=False),
        },
        "Local Gold Marts (data/processed/)",
    )


def compute_lorenz_curve(values: pd.Series) -> pd.DataFrame:
    s = pd.to_numeric(values, errors="coerce").dropna()
    s = s[s >= 0].sort_values().to_numpy(dtype=float)
    if len(s) == 0 or s.sum() == 0:
        return pd.DataFrame({"cum_channels_pct": [0.0, 100.0], "cum_viewers_pct": [0.0, 100.0]})
    cum_pop = np.linspace(0.0, 100.0, len(s) + 1)
    cum_val = np.concatenate([[0.0], np.cumsum(s) / s.sum() * 100.0])
    # Downsample to 200 points for snappy interactive rendering
    idx = np.unique(np.linspace(0, len(s), min(200, len(s) + 1), dtype=int))
    return pd.DataFrame(
        {
            "cum_channels_pct": np.round(cum_pop[idx], 2),
            "cum_viewers_pct": np.round(cum_val[idx], 2),
            "equality_line": np.round(cum_pop[idx], 2),
        }
    )


def render_app() -> None:
    import streamlit as st

    st.set_page_config(
        page_title="Twitch Creator Economy & Market Intelligence",
        layout="wide",
    )

    data, source_label = load_dashboard_data()
    sessions = data["sessions"]
    games = data["games"]
    creators = data["creators"]
    videos = data["videos"]

    st.title("Twitch Creator Economy & Game Market Warehouse")
    st.caption(f"Connected Data Source: **{source_label}** | Anti-Double-Counting Session Grain")

    # Sidebar Filters
    st.sidebar.header("Global Analytical Filters")
    all_tiers = ["partner", "affiliate", "normal"]
    selected_tiers = st.sidebar.multiselect("Broadcaster Tier", all_tiers, default=all_tiers)
    top_langs = sessions["language"].value_counts().head(12).index.tolist()
    selected_langs = st.sidebar.multiselect("Languages", top_langs, default=top_langs[:6])
    only_drops = st.sidebar.checkbox("Only Drops-Enabled Streams", value=False)

    filtered_sessions = sessions[
        sessions["broadcaster_type"].isin(selected_tiers)
        & sessions["language"].isin(selected_langs)
    ]
    if only_drops and "has_drops" in filtered_sessions.columns:
        filtered_sessions = filtered_sessions[filtered_sessions["has_drops"] == True]

    # Top KPI Strip
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Unique Live Sessions", f"{len(filtered_sessions):,}")
    c2.metric("Concurrent Peak Viewers Sum", f"{int(filtered_sessions['peak_viewers'].sum()):,}")
    c3.metric("Attention Gini Coefficient", f"{compute_gini(filtered_sessions['avg_viewers']):.4f}")
    valid_vod_cnt = int(videos["is_valid_completed_vod"].sum()) if "is_valid_completed_vod" in videos.columns else len(videos)
    c4.metric("Clean Completed VODs", f"{valid_vod_cnt:,}")

    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "1. Attention Inequality (Lorenz & Gini)",
            "2. Game Opportunity Matrix (HHI vs Demand)",
            "3. KOL & Creator Scouting",
            "4. Live vs. Completed VOD Retention",
        ]
    )

    with tab1:
        st.subheader("Lorenz Curve of Viewer Concentration")
        lorenz_df = compute_lorenz_curve(filtered_sessions["avg_viewers"])
        st.line_chart(lorenz_df.set_index("cum_channels_pct")[["cum_viewers_pct", "equality_line"]])

        lang_rows = []
        for lg, grp in sessions[sessions["language"].isin(top_langs)].groupby("language"):
            lang_rows.append(
                {
                    "language": lg,
                    "unique_sessions": len(grp),
                    "total_avg_viewers": int(grp["avg_viewers"].sum()),
                    "median_viewers": round(float(grp["avg_viewers"].median()), 1),
                    "gini_coefficient": compute_gini(grp["avg_viewers"]),
                }
            )
        st.dataframe(
            pd.DataFrame(lang_rows).sort_values("total_avg_viewers", ascending=False),
            use_container_width=True,
        )

    with tab2:
        st.subheader("Blue-Ocean Game Discovery (High Viewers/Channel & Low Monopoly HHI < 2,500)")
        min_ch = st.slider("Minimum Active Channels", min_value=2, max_value=30, value=5)
        gaming_only = st.checkbox("Exclude Non-Gaming / IRL Categories (Just Chatting, Music, etc.)", value=True)
        g_sub = games[games["avg_active_channels"] >= min_ch].copy()
        if gaming_only and "is_gaming_category" in g_sub.columns:
            g_sub = g_sub[g_sub["is_gaming_category"] == True]
        st.scatter_chart(
            g_sub,
            x="avg_hhi_index",
            y="avg_viewers_per_channel",
            size="avg_total_viewers",
            color="market_quadrant" if "market_quadrant" in g_sub.columns else None,
        )
        st.dataframe(
            g_sub.sort_values("avg_viewers_per_channel", ascending=False),
            use_container_width=True,
        )

    with tab3:
        st.subheader("KOL Scouting — Live Engagement Rate (Viewers / Followers)")
        cr_sub = creators[creators["broadcaster_type"].isin(selected_tiers)].copy()
        only_sampled = st.checkbox("Show creators with sampled Follower Count & Engagement Rate", value=True)
        if only_sampled:
            cr_sub = cr_sub[cr_sub["avg_live_engagement_rate"].notna()]
        st.dataframe(
            cr_sub.sort_values("avg_live_engagement_rate", ascending=False).head(100),
            use_container_width=True,
        )

    with tab4:
        st.subheader("Completed VOD Retention & Noise Quarantine Diagnostics")
        if "is_live_recording" in videos.columns:
            diag = pd.DataFrame(
                [
                    {"Segment": "Valid Completed VODs (>=5m)", "Count": int(videos["is_valid_completed_vod"].sum())},
                    {"Segment": "Quarantined Live Recordings (404_processing)", "Count": int(videos["is_live_recording"].sum())},
                    {"Segment": "Quarantined Broken Fragments (<5m)", "Count": int(videos["is_short_fragment"].sum())},
                ]
            )
            st.bar_chart(diag.set_index("Segment"))
        vod_creators = creators[creators["completed_vod_count"] > 0].sort_values(
            "avg_vod_views_per_content_hour", ascending=False
        )
        st.dataframe(vod_creators.head(100), use_container_width=True)


if __name__ == "__main__":
    render_app()
