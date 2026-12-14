WITH source AS (
    SELECT * FROM {{ source('bronze', 'raw_streams') }}
)

SELECT
    snapshot_id,
    TRIM(id) AS stream_id,
    TRIM(user_id) AS user_id,
    TRIM(user_login) AS user_login,
    TRIM(user_name) AS user_name,
    COALESCE(NULLIF(REGEXP_REPLACE(TRIM(game_id), '\.0$', ''), ''), '0') AS game_id,
    COALESCE(NULLIF(TRIM(game_name), ''), 'Uncategorized') AS game_name,
    COALESCE(TRIM(title), '') AS title,
    GREATEST(COALESCE(viewer_count, 0), 0) AS viewer_count,
    LN(1.0 + GREATEST(COALESCE(viewer_count, 0), 0)) AS log_viewer_count,
    LOWER(COALESCE(NULLIF(TRIM(language), ''), 'other')) AS language,
    COALESCE(is_mature, FALSE) AS is_mature,
    COALESCE(tags, '[]'::jsonb) AS tags_json,
    JSONB_ARRAY_LENGTH(COALESCE(tags, '[]'::jsonb)) AS tag_count,
    started_at,
    collected_at,
    GREATEST(
        ROUND(EXTRACT(EPOCH FROM (collected_at - started_at))::numeric / 60.0, 1),
        0
    ) AS uptime_minutes
FROM source
WHERE id IS NOT NULL AND TRIM(id) <> ''
