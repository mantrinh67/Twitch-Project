-- Fail if any stream session reports negative viewers
SELECT stream_id, peak_viewers, avg_viewers
FROM {{ ref('mart_stream_sessions') }}
WHERE peak_viewers < 0 OR avg_viewers < 0
