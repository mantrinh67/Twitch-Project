-- Fail if Herfindahl-Hirschman Index falls outside theoretical [0, 10000] bounds
SELECT game_id, avg_hhi_index
FROM {{ ref('mart_game_market_structure') }}
WHERE avg_hhi_index < 0 OR avg_hhi_index > 10000.1
