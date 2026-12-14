-- ============================================================================
-- Twitch Gold Kimball Star Schema DDL (PostgreSQL 16)
-- Includes SCD Type 2 dim_creators, 1NF bridge_stream_tags, dim_date/time & Facts
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Dimension: Date
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key        INTEGER PRIMARY KEY,  -- YYYYMMDD
    full_date       DATE UNIQUE NOT NULL,
    day_of_week     SMALLINT NOT NULL,    -- 0=Mon .. 6=Sun
    day_name        VARCHAR(16) NOT NULL,
    is_weekend      BOOLEAN NOT NULL,
    month_num       SMALLINT NOT NULL,
    year_num        SMALLINT NOT NULL
);

-- 2. Dimension: Time of Day (Hourly UTC + Global Regional Windows)
CREATE TABLE IF NOT EXISTS gold.dim_time (
    time_key            SMALLINT PRIMARY KEY, -- 0..23 UTC hour
    hour_utc            SMALLINT NOT NULL,
    hour_ict_vn         SMALLINT NOT NULL,    -- UTC+7
    hour_us_east        SMALLINT NOT NULL,    -- UTC-5
    hour_eu_central     SMALLINT NOT NULL,    -- UTC+1
    prime_region_window VARCHAR(64) NOT NULL
);

-- 3. Dimension: Games & Categories
CREATE TABLE IF NOT EXISTS gold.dim_games (
    game_sk             BIGSERIAL PRIMARY KEY,
    game_id             VARCHAR(64) UNIQUE NOT NULL,
    game_name           TEXT NOT NULL,
    igdb_id             VARCHAR(64),
    is_gaming_category  BOOLEAN NOT NULL DEFAULT TRUE,
    box_art_url         TEXT,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Dimension: Creators (Slowly Changing Dimension Type 2)
CREATE TABLE IF NOT EXISTS gold.dim_creators (
    creator_sk          BIGSERIAL PRIMARY KEY,
    user_id             VARCHAR(64) NOT NULL,
    login               VARCHAR(128),
    display_name        VARCHAR(256),
    broadcaster_type    VARCHAR(32) NOT NULL,
    follower_count      BIGINT,
    follower_tier       VARCHAR(32) NOT NULL,
    account_created_at  TIMESTAMPTZ,
    profile_image_url   TEXT,
    scd_hash            VARCHAR(64) NOT NULL,
    valid_from          TIMESTAMPTZ NOT NULL,
    valid_to            TIMESTAMPTZ,
    is_current          BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_gold_dim_creators_current
    ON gold.dim_creators (user_id) WHERE is_current = TRUE;
CREATE INDEX IF NOT EXISTS idx_gold_dim_creators_userid
    ON gold.dim_creators (user_id);

-- 5. Dimension: Normalized Stream Tags
CREATE TABLE IF NOT EXISTS gold.dim_tags (
    tag_sk          BIGSERIAL PRIMARY KEY,
    tag_slug        VARCHAR(256) UNIQUE NOT NULL,
    tag_display     VARCHAR(256) NOT NULL,
    is_drops_tag    BOOLEAN NOT NULL DEFAULT FALSE
);

-- 6. Fact: Stream Snapshots
CREATE TABLE IF NOT EXISTS gold.fact_stream_snapshots (
    snapshot_id             VARCHAR(32) NOT NULL,
    stream_id               VARCHAR(64) NOT NULL,
    creator_sk              BIGINT REFERENCES gold.dim_creators(creator_sk),
    game_sk                 BIGINT REFERENCES gold.dim_games(game_sk),
    date_key                INTEGER REFERENCES gold.dim_date(date_key),
    time_key                SMALLINT REFERENCES gold.dim_time(time_key),
    user_id                 VARCHAR(64) NOT NULL,
    game_id                 VARCHAR(64) NOT NULL,
    language                VARCHAR(32) NOT NULL,
    viewer_count            INTEGER NOT NULL CHECK (viewer_count >= 0),
    log_viewer_count        NUMERIC(10, 4) NOT NULL,
    follower_count          BIGINT,
    follower_sampled        BOOLEAN NOT NULL DEFAULT FALSE,
    live_engagement_rate    NUMERIC(12, 6),
    uptime_minutes          NUMERIC(10, 1) NOT NULL DEFAULT 0,
    is_mature               BOOLEAN NOT NULL DEFAULT FALSE,
    is_branded_content      BOOLEAN NOT NULL DEFAULT FALSE,
    delay_seconds           INTEGER NOT NULL DEFAULT 0,
    has_drops               BOOLEAN NOT NULL DEFAULT FALSE,
    is_esports_broadcast    BOOLEAN NOT NULL DEFAULT FALSE,
    has_bot_commands        BOOLEAN NOT NULL DEFAULT FALSE,
    emoji_count             INTEGER NOT NULL DEFAULT 0,
    uppercase_ratio         NUMERIC(6, 3) NOT NULL DEFAULT 0,
    tag_count               INTEGER NOT NULL DEFAULT 0,
    title                   TEXT,
    started_at              TIMESTAMPTZ,
    collected_at            TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_id, stream_id)
);

CREATE INDEX IF NOT EXISTS idx_gold_fact_streams_creator ON gold.fact_stream_snapshots (creator_sk);
CREATE INDEX IF NOT EXISTS idx_gold_fact_streams_game ON gold.fact_stream_snapshots (game_sk);
CREATE INDEX IF NOT EXISTS idx_gold_fact_streams_date ON gold.fact_stream_snapshots (date_key, time_key);

-- 7. Bridge: Many-to-Many Stream <-> Tags (1NF Compliant)
CREATE TABLE IF NOT EXISTS gold.bridge_stream_tags (
    snapshot_id     VARCHAR(32) NOT NULL,
    stream_id       VARCHAR(64) NOT NULL,
    tag_sk          BIGINT NOT NULL REFERENCES gold.dim_tags(tag_sk),
    PRIMARY KEY (snapshot_id, stream_id, tag_sk),
    FOREIGN KEY (snapshot_id, stream_id)
        REFERENCES gold.fact_stream_snapshots (snapshot_id, stream_id)
        ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_gold_bridge_tag_sk ON gold.bridge_stream_tags (tag_sk);

-- 8. Fact: Videos / VODs
CREATE TABLE IF NOT EXISTS gold.fact_videos (
    snapshot_id             VARCHAR(32) NOT NULL,
    video_id                VARCHAR(64) NOT NULL,
    stream_id               VARCHAR(64),
    creator_sk              BIGINT REFERENCES gold.dim_creators(creator_sk),
    user_id                 VARCHAR(64) NOT NULL,
    language                VARCHAR(32) NOT NULL,
    view_count              BIGINT NOT NULL CHECK (view_count >= 0),
    duration_seconds        INTEGER NOT NULL CHECK (duration_seconds >= 0),
    duration_hours          NUMERIC(10, 3) NOT NULL,
    views_per_content_hour  NUMERIC(14, 1) NOT NULL,
    vod_age_days            NUMERIC(10, 3) NOT NULL,
    views_per_day_online    NUMERIC(14, 1) NOT NULL,
    is_live_recording       BOOLEAN NOT NULL DEFAULT FALSE,
    is_short_fragment       BOOLEAN NOT NULL DEFAULT FALSE,
    is_valid_completed_vod  BOOLEAN NOT NULL DEFAULT TRUE,
    has_drops               BOOLEAN NOT NULL DEFAULT FALSE,
    is_esports_broadcast    BOOLEAN NOT NULL DEFAULT FALSE,
    has_bot_commands        BOOLEAN NOT NULL DEFAULT FALSE,
    emoji_count             INTEGER NOT NULL DEFAULT 0,
    published_at            TIMESTAMPTZ,
    collected_at            TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_id, video_id)
);

CREATE INDEX IF NOT EXISTS idx_gold_fact_videos_creator ON gold.fact_videos (creator_sk);
CREATE INDEX IF NOT EXISTS idx_gold_fact_videos_valid ON gold.fact_videos (is_valid_completed_vod);
