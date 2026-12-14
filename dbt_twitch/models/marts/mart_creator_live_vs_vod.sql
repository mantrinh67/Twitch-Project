-- Creator-level Live Performance + Engagement Rate + Valid Completed VOD Retention
WITH live_sessions AS (
    SELECT
        user_id,
        MAX(user_login) AS user_login,
        MAX(user_name) AS user_name,
        MAX(broadcaster_type) AS broadcaster_type,
        MAX(language) AS primary_language,
        COUNT(DISTINCT stream_id) AS unique_live_sessions,
        MAX(peak_viewers) AS max_peak_viewers,
        ROUND(AVG(avg_viewers)::numeric, 1) AS mean_live_viewers,
        MAX(follower_count) AS follower_count,
        ROUND(AVG(peak_engagement_rate)::numeric, 6) AS avg_live_engagement_rate,
        BOOL_OR(has_drops) AS uses_drops,
        BOOL_OR(is_branded_content) AS has_branded_content
    FROM {{ ref('mart_stream_sessions') }}
    GROUP BY user_id
),
valid_vods AS (
    SELECT
        user_id,
        COUNT(DISTINCT video_id) AS completed_vod_count,
        ROUND(AVG(view_count)::numeric, 1) AS avg_vod_views,
        ROUND(AVG(duration_hours)::numeric, 2) AS avg_vod_duration_hours,
        ROUND(AVG(views_per_content_hour)::numeric, 1) AS avg_vod_views_per_content_hour
    FROM {{ ref('stg_videos') }}
    WHERE NOT is_live_recording
      AND NOT is_short_fragment
    GROUP BY user_id
)

SELECT
    l.*,
    COALESCE(v.completed_vod_count, 0) AS completed_vod_count,
    v.avg_vod_views,
    v.avg_vod_duration_hours,
    v.avg_vod_views_per_content_hour,
    CASE
        WHEN l.mean_live_viewers > 0 AND v.avg_vod_views IS NOT NULL
        THEN ROUND(v.avg_vod_views / l.mean_live_viewers, 2)
        ELSE NULL
    END AS vod_to_live_audience_multiplier
FROM live_sessions l
LEFT JOIN valid_vods v
    ON l.user_id = v.user_id
