-- ============================================================================
-- PostgreSQL Gold Analytical Data Mart Views (TW-09)
-- Directly queryable by Streamlit / Power BI / Metabase without dbt runtime
-- ============================================================================

CREATE OR REPLACE VIEW gold.vw_mart_stream_sessions AS
SELECT
    fs.stream_id,
    MAX(fs.user_id) AS user_id,
    MAX(dc.login) AS user_login,
    MAX(dc.display_name) AS user_name,
    MAX(dc.broadcaster_type) AS broadcaster_type,
    MAX(dc.follower_tier) AS follower_tier,
    MAX(fs.game_id) AS primary_game_id,
    MAX(dg.game_name) AS primary_game_name,
    BOOL_OR(dg.is_gaming_category) AS is_gaming_category,
    MAX(fs.language) AS language,
    COUNT(DISTINCT fs.snapshot_id) AS observed_snapshots,
    MAX(fs.viewer_count) AS peak_viewers,
    ROUND(AVG(fs.viewer_count)::numeric, 1) AS avg_viewers,
    MIN(fs.viewer_count) AS min_viewers,
    MAX(fs.follower_count) AS follower_count,
    MAX(fs.live_engagement_rate) AS live_engagement_rate,
    BOOL_OR(fs.has_drops) AS has_drops,
    BOOL_OR(fs.is_branded_content) AS is_branded_content,
    BOOL_OR(fs.is_esports_broadcast) AS is_esports_broadcast,
    MAX(fs.tag_count) AS tag_count,
    MAX(fs.uptime_minutes) AS max_uptime_minutes,
    MIN(fs.started_at) AS started_at,
    MAX(fs.collected_at) AS last_observed_at
FROM gold.fact_stream_snapshots fs
LEFT JOIN gold.dim_creators dc ON fs.creator_sk = dc.creator_sk
LEFT JOIN gold.dim_games dg ON fs.game_sk = dg.game_sk
GROUP BY fs.stream_id;

CREATE OR REPLACE VIEW gold.vw_mart_game_market_structure AS
WITH snap_game AS (
    SELECT
        fs.snapshot_id,
        fs.game_id,
        MAX(dg.game_name) AS game_name,
        BOOL_OR(dg.is_gaming_category) AS is_gaming_category,
        COUNT(DISTINCT fs.stream_id) AS active_channels,
        SUM(fs.viewer_count) AS total_viewers,
        MAX(fs.viewer_count) AS top1_viewers
    FROM gold.fact_stream_snapshots fs
    LEFT JOIN gold.dim_games dg ON fs.game_sk = dg.game_sk
    GROUP BY fs.snapshot_id, fs.game_id
),
shares AS (
    SELECT
        fs.snapshot_id,
        fs.game_id,
        sg.game_name,
        sg.is_gaming_category,
        sg.active_channels,
        sg.total_viewers,
        sg.top1_viewers,
        CASE
            WHEN sg.total_viewers > 0
            THEN POWER((fs.viewer_count::numeric / sg.total_viewers::numeric) * 100.0, 2)
            ELSE 0.0
        END AS sq_share
    FROM gold.fact_stream_snapshots fs
    INNER JOIN snap_game sg
        ON fs.snapshot_id = sg.snapshot_id AND fs.game_id = sg.game_id
),
per_snap_hhi AS (
    SELECT
        snapshot_id,
        game_id,
        MAX(game_name) AS game_name,
        BOOL_OR(is_gaming_category) AS is_gaming_category,
        MAX(active_channels) AS active_channels,
        MAX(total_viewers) AS total_viewers,
        MAX(total_viewers)::numeric / NULLIF(MAX(active_channels), 0) AS viewers_per_channel,
        LEAST(SUM(sq_share), 10000.0) AS hhi_index,
        MAX(top1_viewers)::numeric / NULLIF(MAX(total_viewers), 0) AS top1_share
    FROM shares
    GROUP BY snapshot_id, game_id
)
SELECT
    game_id,
    MAX(game_name) AS game_name,
    BOOL_OR(is_gaming_category) AS is_gaming_category,
    COUNT(DISTINCT snapshot_id) AS snapshots_observed,
    ROUND(AVG(active_channels)::numeric, 1) AS avg_active_channels,
    ROUND(AVG(total_viewers)::numeric, 1) AS avg_total_viewers,
    ROUND(AVG(viewers_per_channel)::numeric, 2) AS avg_viewers_per_channel,
    ROUND(AVG(hhi_index)::numeric, 1) AS avg_hhi_index,
    ROUND(AVG(top1_share)::numeric, 4) AS avg_top1_share
FROM per_snap_hhi
GROUP BY game_id;
