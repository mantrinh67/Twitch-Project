WITH source AS (
    SELECT * FROM {{ source('bronze', 'raw_channels') }}
)

SELECT
    snapshot_id,
    TRIM(broadcaster_id) AS broadcaster_id,
    TRIM(broadcaster_login) AS broadcaster_login,
    TRIM(broadcaster_name) AS broadcaster_name,
    COALESCE(delay, 0) AS delay_seconds,
    COALESCE(is_branded_content, FALSE) AS is_branded_content,
    follower_count,
    COALESCE(follower_sampled, follower_count IS NOT NULL) AS follower_sampled,
    COALESCE(content_classification_labels, '[]'::jsonb) AS classification_labels_json,
    collected_at
FROM source
WHERE broadcaster_id IS NOT NULL AND TRIM(broadcaster_id) <> ''
