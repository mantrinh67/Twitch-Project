-- Anti-Double-Counting Mart: 1 row per unique stream_id session across snapshots
WITH enriched AS (
    SELECT * FROM {{ ref('int_streams_enriched') }}
)

SELECT
    stream_id,
    MAX(user_id) AS user_id,
    MAX(user_login) AS user_login,
    MAX(user_name) AS user_name,
    MAX(broadcaster_type) AS broadcaster_type,
    MAX(game_id) AS primary_game_id,
    MAX(game_name) AS primary_game_name,
    BOOL_OR(is_gaming_category) AS is_gaming_category,
    MAX(language) AS language,
    COUNT(DISTINCT snapshot_id) AS observed_snapshots,
    MAX(viewer_count) AS peak_viewers,
    ROUND(AVG(viewer_count)::numeric, 1) AS avg_viewers,
    MIN(viewer_count) AS min_viewers,
    CASE
        WHEN MAX(viewer_count) > 0
        THEN ROUND(AVG(viewer_count)::numeric / MAX(viewer_count)::numeric, 4)
        ELSE 1.0
    END AS viewer_retention_ratio,
    MAX(follower_count) AS follower_count,
    MAX(live_engagement_rate) AS peak_engagement_rate,
    BOOL_OR(has_drops) AS has_drops,
    BOOL_OR(is_branded_content) AS is_branded_content,
    BOOL_OR(is_mature) AS is_mature,
    MAX(tag_count) AS max_tag_count,
    MAX(uptime_minutes) AS max_uptime_minutes,
    MIN(started_at) AS started_at,
    MAX(collected_at) AS last_observed_at
FROM enriched
GROUP BY stream_id
