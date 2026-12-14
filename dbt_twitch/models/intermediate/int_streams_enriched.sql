WITH streams AS (
    SELECT * FROM {{ ref('stg_streams') }}
),
channels AS (
    SELECT * FROM {{ ref('stg_channels') }}
),
creators AS (
    SELECT DISTINCT ON (user_id)
        user_id,
        login,
        display_name,
        broadcaster_type,
        account_age_days
    FROM {{ ref('stg_creators') }}
    ORDER BY user_id, collected_at DESC
),
games AS (
    SELECT * FROM {{ ref('stg_games') }}
)

SELECT
    s.snapshot_id,
    s.stream_id,
    s.user_id,
    s.user_login,
    s.user_name,
    COALESCE(cr.broadcaster_type, 'normal') AS broadcaster_type,
    cr.account_age_days,
    s.game_id,
    s.game_name,
    COALESCE(g.is_gaming_category, s.game_id <> '0') AS is_gaming_category,
    s.title,
    s.viewer_count,
    s.log_viewer_count,
    ch.follower_count,
    COALESCE(ch.follower_sampled, FALSE) AS follower_sampled,
    CASE
        WHEN ch.follower_count IS NOT NULL AND ch.follower_count > 0
        THEN ROUND(s.viewer_count::numeric / ch.follower_count::numeric, 6)
        ELSE NULL
    END AS live_engagement_rate,
    s.language,
    s.is_mature,
    COALESCE(ch.is_branded_content, FALSE) AS is_branded_content,
    COALESCE(ch.delay_seconds, 0) AS delay_seconds,
    (
        LOWER(s.tags_json::text) LIKE '%drop%'
        OR LOWER(s.title) LIKE '%!drop%'
        OR LOWER(s.title) LIKE '%[drops]%'
    ) AS has_drops,
    s.tag_count,
    s.uptime_minutes,
    s.started_at,
    s.collected_at
FROM streams s
LEFT JOIN channels ch
    ON s.snapshot_id = ch.snapshot_id AND s.user_id = ch.broadcaster_id
LEFT JOIN creators cr
    ON s.user_id = cr.user_id
LEFT JOIN games g
    ON s.game_id = g.game_id
