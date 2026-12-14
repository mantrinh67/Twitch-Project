-- ============================================================================
-- Twitch Data Warehouse Initialization (PostgreSQL 16)
-- Medallion Architecture Schemas + Incremental Watermark + Bronze Landing DDL
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ----------------------------------------------------------------------------
-- 1. Pipeline Watermark & Audit Table (meta.ingestion_runs)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS meta.ingestion_runs (
    snapshot_id     VARCHAR(32) PRIMARY KEY,
    partition_date  DATE NOT NULL,
    source_type     VARCHAR(32) NOT NULL,
    status          VARCHAR(20) NOT NULL CHECK (status IN ('running', 'completed', 'failed')),
    streams_rows    INTEGER NOT NULL DEFAULT 0,
    creators_rows   INTEGER NOT NULL DEFAULT 0,
    games_rows      INTEGER NOT NULL DEFAULT 0,
    channels_rows   INTEGER NOT NULL DEFAULT 0,
    videos_rows     INTEGER NOT NULL DEFAULT 0,
    error_message   TEXT,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_ingestion_runs_status_date
    ON meta.ingestion_runs (status, partition_date);

-- ----------------------------------------------------------------------------
-- 2. Bronze Landing Tables (Idempotent Composite PK per snapshot_id)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS bronze.raw_streams (
    snapshot_id     VARCHAR(32) NOT NULL,
    id              VARCHAR(64) NOT NULL,
    user_id         VARCHAR(64),
    user_login      VARCHAR(128),
    user_name       VARCHAR(256),
    game_id         VARCHAR(64),
    game_name       TEXT,
    type            VARCHAR(32),
    title           TEXT,
    viewer_count    BIGINT,
    started_at      TIMESTAMPTZ,
    language        VARCHAR(32),
    thumbnail_url   TEXT,
    tag_ids         JSONB,
    tags            JSONB,
    is_mature       BOOLEAN,
    collected_at    TIMESTAMPTZ,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_id, id)
);

CREATE INDEX IF NOT EXISTS idx_bronze_streams_user_id ON bronze.raw_streams (user_id);
CREATE INDEX IF NOT EXISTS idx_bronze_streams_game_id ON bronze.raw_streams (game_id);

CREATE TABLE IF NOT EXISTS bronze.raw_creators (
    snapshot_id         VARCHAR(32) NOT NULL,
    id                  VARCHAR(64) NOT NULL,
    login               VARCHAR(128),
    display_name        VARCHAR(256),
    type                VARCHAR(64),
    broadcaster_type    VARCHAR(64),
    description         TEXT,
    profile_image_url   TEXT,
    offline_image_url   TEXT,
    view_count          BIGINT,
    created_at          TIMESTAMPTZ,
    collected_at        TIMESTAMPTZ,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_id, id)
);

CREATE TABLE IF NOT EXISTS bronze.raw_games (
    snapshot_id     VARCHAR(32) NOT NULL,
    id              VARCHAR(64) NOT NULL,
    name            TEXT,
    box_art_url     TEXT,
    igdb_id         VARCHAR(64),
    collected_at    TIMESTAMPTZ,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_id, id)
);

CREATE TABLE IF NOT EXISTS bronze.raw_channels (
    snapshot_id                     VARCHAR(32) NOT NULL,
    broadcaster_id                  VARCHAR(64) NOT NULL,
    broadcaster_login               VARCHAR(128),
    broadcaster_name                VARCHAR(256),
    broadcaster_language            VARCHAR(32),
    game_id                         VARCHAR(64),
    game_name                       TEXT,
    title                           TEXT,
    delay                           INTEGER,
    tags                            JSONB,
    content_classification_labels   JSONB,
    is_branded_content              BOOLEAN,
    follower_count                  BIGINT,
    follower_sampled                BOOLEAN,
    collected_at                    TIMESTAMPTZ,
    loaded_at                       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_id, broadcaster_id)
);

CREATE TABLE IF NOT EXISTS bronze.raw_videos (
    snapshot_id     VARCHAR(32) NOT NULL,
    id              VARCHAR(64) NOT NULL,
    stream_id       VARCHAR(64),
    user_id         VARCHAR(64),
    user_login      VARCHAR(128),
    user_name       VARCHAR(256),
    title           TEXT,
    description     TEXT,
    created_at      TIMESTAMPTZ,
    published_at    TIMESTAMPTZ,
    url             TEXT,
    thumbnail_url   TEXT,
    viewable        VARCHAR(64),
    view_count      BIGINT,
    language        VARCHAR(32),
    type            VARCHAR(64),
    duration        VARCHAR(64),
    muted_segments  JSONB,
    collected_at    TIMESTAMPTZ,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_id, id)
);

CREATE INDEX IF NOT EXISTS idx_bronze_videos_user_id ON bronze.raw_videos (user_id);
CREATE INDEX IF NOT EXISTS idx_bronze_videos_stream_id ON bronze.raw_videos (stream_id);
