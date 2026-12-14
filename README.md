# Twitch Creator Economy — End-to-End Data Engineering & Quantitative Research Warehouse

An end-to-end **Medallion + Kimball Data Warehouse & Quantitative Creator Economy Research** platform ingesting live time-series snapshots from the **Twitch Helix API**, storing Hive-partitioned **Bronze Parquet**, modeling **SCD Type 2** and **1NF Many-to-Many Bridge Schemas** in **PostgreSQL 16 (Docker)** with **`dbt-postgres`**, and serving econometric market intelligence via **Jupyter Research** and **Streamlit BI**.

---

## 1. System Architecture (Medallion + Kimball Star Schema) 

```mermaid
flowchart LR
    API["Twitch Helix API (/streams, /users, /games, /channels, /followers, /videos)"]
    ING["Pooled Multi-Threaded Client (Retry 5xx + Rate-Limit + Multi-Cadence fast/full)"]
    BRZ["Bronze Lake (data/bronze/dt=YYYY-MM-DD/snapshot_id=.../*.parquet + _manifest.json)"]
    PG_BRZ["PostgreSQL 16 (meta.ingestion_runs Watermark + bronze.raw_*)"]
    SLV["Silver Processing & dbt Staging (VOD Noise Quarantine + Text/Tag Feature Engineering)"]
    GLD["Gold Kimball Star Schema (SCD Type 2 dim_creators + 1NF bridge_stream_tags + Facts)"]
    MRT["Analytical Data Marts (Session Anti-Double-Count, Game HHI Matrix, Live-vs-VOD)"]
    OUT["Outputs: Econometric Research Notebook + Interactive Streamlit BI Dashboard"]

    API --> ING --> BRZ --> PG_BRZ --> SLV --> GLD --> MRT --> OUT
```

---

## 2. Gold Kimball Star Schema (ERD)

```mermaid
erDiagram
    DIM_CREATORS_SCD2 ||--o{ FACT_STREAM_SNAPSHOTS : "creator_sk"
    DIM_CREATORS_SCD2 ||--o{ FACT_VIDEOS : "creator_sk"
    DIM_GAMES ||--o{ FACT_STREAM_SNAPSHOTS : "game_sk"
    DIM_DATE ||--o{ FACT_STREAM_SNAPSHOTS : "date_key"
    DIM_TIME ||--o{ FACT_STREAM_SNAPSHOTS : "time_key"
    FACT_STREAM_SNAPSHOTS ||--o{ BRIDGE_STREAM_TAGS : "snapshot_id, stream_id"
    DIM_TAGS ||--o{ BRIDGE_STREAM_TAGS : "tag_sk"

    DIM_CREATORS_SCD2 {
        bigint creator_sk PK
        varchar user_id
        varchar broadcaster_type
        bigint follower_count
        varchar follower_tier
        varchar scd_hash
        timestamptz valid_from
        timestamptz valid_to
        boolean is_current
    }
    DIM_GAMES {
        bigint game_sk PK
        varchar game_id UK
        text game_name
        boolean is_gaming_category
    }
    DIM_TAGS {
        bigint tag_sk PK
        varchar tag_slug UK
        boolean is_drops_tag
    }
    BRIDGE_STREAM_TAGS {
        varchar snapshot_id PK
        varchar stream_id PK
        bigint tag_sk PK
    }
    FACT_STREAM_SNAPSHOTS {
        varchar snapshot_id PK
        varchar stream_id PK
        bigint creator_sk FK
        bigint game_sk FK
        integer viewer_count
        numeric live_engagement_rate
        boolean has_drops
        boolean is_branded_content
        boolean is_esports_broadcast
    }
    FACT_VIDEOS {
        varchar snapshot_id PK
        varchar video_id PK
        bigint creator_sk FK
        bigint view_count
        integer duration_seconds
        numeric views_per_content_hour
        boolean is_live_recording
        boolean is_short_fragment
        boolean is_valid_completed_vod
    }
```

---

## 3. Data Engineering & Statistical Highlights

### Engineering Benchmarks
- **11x Per-Creator API Throughput:** Pooled `ThreadPoolExecutor(workers=8)` with double-checked OAuth2 token locking and proactive `Ratelimit-Remaining` pacing cut full pipeline latency from **`97.7s` down to `38.6s`** while scaling live stream depth **3x** (`999` $\rightarrow$ `2,998` streams/snapshot).
- **Production Multi-Cadence Full-Fidelity Ingestion:** Decoupled high-frequency intraday snapshots (`--mode fast`, ~20s for 100% of 3,000 live streams + batch creators/games/channels) from daily deep enrichment (`--mode full`, 100% followers & VODs across all creators without losing long-tail tiers).
- **Transactional Watermark Idempotency:** `meta.ingestion_runs` tracks snapshot states (`running` / `completed` / `failed`), executing 5-table Bronze loads inside atomic PostgreSQL transactions with automatic rollback on partial failures.

### Key Quantitative Research Findings (`notebook/research_analysis.ipynb`)
1. **Attention Inequality (`N = 4,283` unique sessions):** Platform-wide **Gini = `0.6378`** — Top `1%` of streams capture **`21.39%`** of concurrent viewers (Top `10%` capture **`54.54%`**), peaking at **Gini = `0.7843`** in Japanese (`ja`) broadcasts.
2. **VOD Business Noise Quarantine (`N = 12,650` VODs):** Identified and quarantined **`690` in-progress live recordings (`404_processing`, median `0.6` views/hr)** and **`196` broken `< 5m` stream fragments**, eliminating a **14% downward bias** in completed VOD performance (`792.2` $\rightarrow$ `903.2` median views/content-hour).
3. **Inverse KOL Engagement Scale Law:** While `Partner` channels lead in raw VOD velocity (`1,647.6` vs `317.9` views/hr, Kruskal-Wallis $p = 5.88 \times 10^{-34}$), emerging channels achieve **7x higher Live Engagement Rate (`viewers / followers`)** (`5.0%` vs `0.7%` for Partners, $p = 5.45 \times 10^{-21}$).
4. **Multivariate Log-Linear OLS Drivers:** Controlling for tier and stream metadata, enabling **Twitch Drops** yields **`+9.5%` concurrent viewers ($p = 0.0029$)** and **Esports tournament feeds** yield **`+64.3%` ($p = 1.9 \times 10^{-7}$)**, whereas excessive tag stuffing negatively correlates with audience size (`-5.6%` per extra tag, $p < 10^{-38}$).

---

## 4. Quickstart Guide

```powershell
# 1. Install dependencies & configure .env (TWITCH_CLIENT_ID, TWITCH_CLIENT_SECRET, POSTGRES_*)
pip install -r requirements.txt

# 2. Start PostgreSQL 16 Data Warehouse on Docker
docker compose up -d

# 3. Run End-to-End Orchestration DAG (Ingest -> Bronze Parquet -> Clean -> DQ Gate -> Marts -> Postgres)
python -m src.orchestration.pipeline_flow

# 4. (Optional) Run Multi-Timezone 6x/Day Scheduler or Register Windows Task
python -m src.ingestion.scheduler
powershell -ExecutionPolicy Bypass -File scripts\register_windows_task.ps1

# 5. (Optional) Run dbt Transformations & Data Quality Tests
cd dbt_twitch && dbt build --profiles-dir . && cd ..

# 6. Launch Interactive Streamlit BI Dashboard
streamlit run src/dashboard/app.py

# 7. Run Automated Unit & Integration Test Suite
python -m unittest discover -s tests -v
```
