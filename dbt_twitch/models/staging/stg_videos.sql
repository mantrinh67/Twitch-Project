WITH source AS (
    SELECT * FROM {{ source('bronze', 'raw_videos') }}
),
parsed AS (
    SELECT
        snapshot_id,
        TRIM(id) AS video_id,
        NULLIF(TRIM(COALESCE(stream_id, '')), '') AS stream_id,
        TRIM(user_id) AS user_id,
        TRIM(user_login) AS user_login,
        TRIM(user_name) AS user_name,
        COALESCE(TRIM(title), '') AS title,
        LOWER(COALESCE(NULLIF(TRIM(language), ''), 'other')) AS language,
        GREATEST(COALESCE(view_count, 0), 0) AS view_count,
        duration,
        (
            COALESCE((REGEXP_MATCH(duration, '(\d+)h'))[1]::int, 0) * 3600 +
            COALESCE((REGEXP_MATCH(duration, '(\d+)m'))[1]::int, 0) * 60 +
            COALESCE((REGEXP_MATCH(duration, '(\d+)s'))[1]::int, 0)
        ) AS duration_seconds,
        published_at,
        collected_at,
        COALESCE(thumbnail_url, '') AS thumbnail_url
    FROM source
    WHERE id IS NOT NULL AND TRIM(id) <> ''
)

SELECT
    p.*,
    ROUND(p.duration_seconds::numeric / 3600.0, 3) AS duration_hours,
    CASE
        WHEN p.duration_seconds > 0
        THEN ROUND((p.view_count::numeric / (p.duration_seconds::numeric / 3600.0)), 1)
        ELSE 0.0
    END AS views_per_content_hour,
    GREATEST(
        ROUND(EXTRACT(EPOCH FROM (p.collected_at - p.published_at))::numeric / 86400.0, 3),
        0.0
    ) AS vod_age_days,
    (
        p.thumbnail_url LIKE '%404_processing%'
        OR EXISTS (
            SELECT 1
            FROM {{ ref('stg_streams') }} s
            WHERE s.snapshot_id = p.snapshot_id
              AND s.stream_id = p.stream_id
        )
    ) AS is_live_recording,
    (p.duration_seconds < 300) AS is_short_fragment
FROM parsed p
