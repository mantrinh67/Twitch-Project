WITH source AS (
    SELECT * FROM {{ source('bronze', 'raw_games') }}
),
dedup AS (
    SELECT DISTINCT ON (TRIM(id))
        COALESCE(NULLIF(REGEXP_REPLACE(TRIM(id), '\.0$', ''), ''), '0') AS game_id,
        COALESCE(NULLIF(TRIM(name), ''), 'Uncategorized') AS game_name,
        NULLIF(REGEXP_REPLACE(TRIM(COALESCE(igdb_id, '')), '\.0$', ''), '') AS igdb_id,
        box_art_url,
        collected_at
    FROM source
    WHERE id IS NOT NULL AND TRIM(id) <> ''
    ORDER BY TRIM(id), collected_at DESC
)

SELECT
    game_id,
    game_name,
    igdb_id,
    (
        game_id <> '0'
        AND LOWER(game_name) NOT IN (
            'uncategorized', 'just chatting', 'irl', 'music', 'art', 'asmr',
            'talk shows & podcasts', 'pools, hot tubs, and beaches',
            'special events', 'sports', 'animals, aquariums, and zoos',
            'makers & crafting', 'food & drink', 'science & technology',
            'travel & outdoors', 'fitness & health', 'politics', 'dj', 'djs'
        )
    ) AS is_gaming_category,
    box_art_url,
    collected_at
FROM dedup
