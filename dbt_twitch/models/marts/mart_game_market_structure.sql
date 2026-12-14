-- Game Supply-Demand & Herfindahl-Hirschman Concentration Index (HHI) per snapshot & overall
WITH per_snapshot_game AS (
    SELECT
        snapshot_id,
        game_id,
        MAX(game_name) AS game_name,
        BOOL_OR(is_gaming_category) AS is_gaming_category,
        COUNT(DISTINCT stream_id) AS active_channels,
        SUM(viewer_count) AS total_viewers,
        MAX(viewer_count) AS top_channel_viewers
    FROM {{ ref('int_streams_enriched') }}
    GROUP BY snapshot_id, game_id
),
channel_shares AS (
    SELECT
        e.snapshot_id,
        e.game_id,
        g.active_channels,
        g.total_viewers,
        g.top_channel_viewers,
        g.game_name,
        g.is_gaming_category,
        CASE
            WHEN g.total_viewers > 0
            THEN POWER((e.viewer_count::numeric / g.total_viewers::numeric) * 100.0, 2)
            ELSE 0.0
        END AS squared_share_pct
    FROM {{ ref('int_streams_enriched') }} e
    INNER JOIN per_snapshot_game g
        ON e.snapshot_id = g.snapshot_id AND e.game_id = g.game_id
),
snapshot_hhi AS (
    SELECT
        snapshot_id,
        game_id,
        MAX(game_name) AS game_name,
        BOOL_OR(is_gaming_category) AS is_gaming_category,
        MAX(active_channels) AS active_channels,
        MAX(total_viewers) AS total_viewers,
        ROUND(MAX(total_viewers)::numeric / NULLIF(MAX(active_channels), 0), 2) AS viewers_per_channel,
        ROUND(LEAST(SUM(squared_share_pct), 10000.0), 1) AS hhi_index,
        CASE
            WHEN MAX(total_viewers) > 0
            THEN ROUND(MAX(top_channel_viewers)::numeric / MAX(total_viewers)::numeric, 4)
            ELSE 0.0
        END AS top1_concentration_share
    FROM channel_shares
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
    ROUND(AVG(top1_concentration_share)::numeric, 4) AS avg_top1_share
FROM snapshot_hhi
GROUP BY game_id
