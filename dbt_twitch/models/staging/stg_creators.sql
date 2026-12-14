WITH source AS (
    SELECT * FROM {{ source('bronze', 'raw_creators') }}
)

SELECT
    snapshot_id,
    TRIM(id) AS user_id,
    TRIM(login) AS login,
    TRIM(display_name) AS display_name,
    COALESCE(NULLIF(LOWER(TRIM(broadcaster_type)), ''), 'normal') AS broadcaster_type,
    COALESCE(NULLIF(LOWER(TRIM(type)), ''), 'user') AS account_type,
    COALESCE(TRIM(description), '') AS description,
    created_at,
    collected_at,
    ROUND(EXTRACT(EPOCH FROM (collected_at - created_at))::numeric / 86400.0, 0)::bigint AS account_age_days,
    profile_image_url
FROM source
WHERE id IS NOT NULL AND TRIM(id) <> ''
