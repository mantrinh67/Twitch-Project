# Twitch Data Engineering & Deep Analytics — Project Backlog

## 1. Cấu Hình Kiến Trúc Đã Chốt (Architecture Decisions)

| Hạng mục | Quyết định kỹ thuật | Ghi chú |
| :--- | :--- | :--- |
| **Data Lake (Bronze)** | Local Partitioned **Parquet** | Đường dẫn `data/bronze/dt=YYYY-MM-DD/snapshot_id=.../*.parquet` |
| **Data Warehouse (Silver/Gold)** | **PostgreSQL 16** trên **Docker** | Quản lý qua `docker-compose.yml`, hỗ trợ Indexing, Upsert & SCD Type 2 |
| **Transformation & Testing** | **Python (`src/processing`) + `dbt-postgres` + `pytest`** | Chuẩn hóa `staging -> intermediate -> marts` & kiểm định chất lượng dữ liệu |
| **Chiến lược thu thập (`TW-02/03`)** | **Production Multi-Cadence (`--mode fast` / `--mode full`)** | `fast` (~20s, 5 lần/ngày): 100% batch 3.000 streams/creators/games/channels; `full` (1 lần/ngày lúc `00:00`): 100% Followers & VODs không cắt mẫu |

---

## 2. Bảng Tổng Hợp Kiểm Tra Tiến Độ (Master Ticket Table)

> Quy ước trạng thái: `⬜ Todo` | `🔄 In Progress` | `✅ Done` | `⏸️ Blocked`

| Mã | Trạng thái | Sprint | Ưu tiên | Phân hệ | Tên Ticket | Phụ thuộc | Effort | Đầu ra chính (Deliverables) |
| :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: | :--- |
| **TW-01** | `✅ Done` | Sprint 1 | **P0** | `DE` | Refactor Package Ingestion, Retry Session & Đa luồng Rate-Limit | — | 2–3h | `src/ingestion/twitch_client.py` (ThreadPool + Retry + Logging) |
| **TW-02** | `✅ Done` | Sprint 1 | **P0** | `DE+DA` | Mở rộng 3.000 Streams (Long-tail) & Kiến trúc Multi-Cadence (`fast`/`full`) | `TW-01` | 2h | Cập nhật `collect_streams.py`, `collect_videos.py`, `run_ingestion.py` |
| **TW-03** | `✅ Done` | Sprint 1 | **P0** | `DE+DA` | API Enrichment: Thu thập `follower_count` & `is_branded_content` | `TW-01` | 3h | `src/ingestion/collect_channels.py` (`/channels` & `/followers`) |
| **TW-04** | `✅ Done` | Sprint 1 | **P0** | `DE` | Lưu trữ tầng Bronze chuẩn Parquet phân vùng & Lập lịch đa khung giờ | `TW-02`, `TW-03` | 2h | `bronze_storage.py`, `scheduler.py`, `register_windows_task.ps1` |
| **TW-05** | `✅ Done` | Sprint 2 | **P1** | `DE` | Dựng PostgreSQL trên Docker & Bảng Watermark Incremental | `TW-04` | 3h | `docker-compose.yml`, `01_init_schemas_and_bronze.sql`, `load_bronze.py` |
| **TW-06** | `✅ Done` | Sprint 2 | **P1** | `DE+DA` | Module Làm sạch Nghiệp vụ (Lọc VOD live/ngắn) & Feature Engineering | `TW-04` | 4h | `src/processing/clean_data.py` (cờ VOD, Drops, Esports, Emoji, IRL) |
| **TW-07** | `✅ Done` | Sprint 2 | **P1** | `DE` | Thiết kế & Nạp Gold Kimball Schema (SCD Type 2 & Bridge Tags) | `TW-05`, `TW-06` | 4–5h | `02_init_gold_kimball.sql`, `src/warehouse/load_gold.py` |
| **TW-08** | `✅ Done` | Sprint 3 | **P1** | `DE` | Tích hợp `dbt-postgres` & Bộ Kiểm định Chất lượng Dữ liệu (`pytest`) | `TW-07` | 4h | `dbt_twitch/`, `quality_checks.py`, `tests/test_tw06_to_tw12.py` |
| **TW-09** | `✅ Done` | Sprint 3 | **P1** | `DA+DE` | Xây dựng Analytical Data Marts (Khử trùng phiên, HHI, Engagement, VOD) | `TW-08` | 3–4h | `src/processing/build_marts.py`, `03_init_analytical_marts.sql` |
| **TW-10** | `✅ Done` | Sprint 4 | **P2** | `DA` | Notebook Nghiên cứu Định lượng (Gini/Lorenz, HHI Clustering, Kiểm định) | `TW-09` | 5–6h | `notebook/research_analysis.ipynb`, `src/processing/research_stats.py` |
| **TW-11** | `✅ Done` | Sprint 4 | **P2** | `DE` | Đóng gói DAG Điều phối Tự động khép kín (Prefect / Dagster) | `TW-08` | 3–4h | `src/orchestration/pipeline_flow.py` |
| **TW-12** | `✅ Done` | Sprint 4 | **P3** | `DE+DA` | Interactive BI Dashboard & Hoàn thiện Hồ sơ GitHub Portfolio | `TW-09`, `TW-10` | 4h | `src/dashboard/app.py`, `README.md`, ERD, `requirements.txt` |

---

## 3. Lý Do Phải Ưu Tiên Nhóm P0 (Sprint 1) Trước Tiên

1. **Chống mất mát dữ liệu thời gian thực (Irreversible Time-Series Loss):** Dữ liệu livestream là thoáng qua — không thể gọi API ngày mai để lấy lại `viewer_count` của các khung giờ hôm nay. Sửa xong nhóm `P0` sớm để máy tự động chạy gom snapshot đa múi giờ trong lúc xây dựng PostgreSQL Warehouse ở Sprint 2.
2. **Khử thiên lệch mẫu (Selection & Survivorship Bias):** Kéo 30 trang (`~3.000` kênh) giúp lấy được nhóm kênh nhỏ (`< 30` viewers) cho bài toán bất bình đẳng Gini; lấy mẫu phân tầng `150` kênh mỗi hạng (`partner` / `affiliate` / `normal`) giải quyết triệt để lỗi nhóm `affiliate` chỉ có 4 kênh có VOD.
3. **Mở khóa chỉ số KOL cốt lõi (`Live Engagement Rate`):** Thu thập thêm `follower_count` và `is_branded_content` ngay từ nguồn giúp đo được tỷ lệ chuyển đổi `viewer_count / follower_count` và tốc độ tăng follower qua các ngày.
4. **Khả năng chạy lại 100% (Replayability):** Lưu tầng Bronze bằng Parquet bảo toàn nguyên vẹn kiểu dữ liệu gốc để nạp vào PostgreSQL bất kỳ lúc nào không sợ lỗi ép kiểu CSV.

---

## 4. Chi Tiết Nghiệm Thu Từng Ticket (Acceptance Criteria)

### Sprint 1 — Ingestion, Enrichment & Bronze Lake (P0)

#### `TW-01`: Refactor Package Ingestion, Retry Session & Đa luồng Rate-Limit (`✅ Done`)
- [x] Thêm `__init__.py` chuẩn hóa package `src/` để chạy thống nhất bằng `python -m src.ingestion.run_ingestion`.
- [x] Hợp nhất `create_session()` (Retry `500/502/503/504`), tự động làm mới OAuth Token khi `401` và kiểm soát quota `800 req/phút` vào `src/ingestion/twitch_client.py`.
- [x] Hỗ trợ gọi bất đồng bộ / đa luồng (`ThreadPoolExecutor`) cho các endpoint truy vấn theo từng user, thay toàn bộ `print()` bằng `logging`.

#### `TW-02`: Mở rộng 3.000 Streams (Long-tail) & Lấy mẫu VOD phân tầng (`✅ Done`)
- [x] Nâng mặc định `max_pages=30` (~3.000 streams/snapshot) trong `collect_streams.py` và `run_ingestion.py`.
- [x] Cập nhật thứ tự pipeline: Sau khi lấy `streams` và `creators` (có cột `broadcaster_type`), thực hiện **lấy mẫu phân tầng (Stratified Sampling)** tối đa `150` creators cho mỗi nhóm `partner`, `affiliate`, `normal` trước khi gọi `collect_videos.py` (vẫn hỗ trợ cờ `--all-users` nếu muốn quét 100%).

#### `TW-03`: API Enrichment — `follower_count`, `is_branded_content` & Classification Labels (`✅ Done`)
- [x] Tạo `src/ingestion/collect_channels.py`:
  - Gọi `/helix/channels` theo batch 100 `broadcaster_id`/request cho toàn bộ creators đang live để lấy `is_branded_content`, `content_classification_labels`, `delay`.
  - Gọi đa luồng `/helix/channels/followers?broadcaster_id=...&first=1` để lấy tổng `follower_count` (`total`).

#### `TW-04`: Lưu trữ Tầng Bronze chuẩn Parquet & Lập lịch đa khung giờ (`✅ Done`)
- [x] Ghi toàn bộ bảng thô ra Parquet phân vùng tại `data/bronze/dt=YYYY-MM-DD/snapshot_id=YYYYMMDD_HHMMSSZ/` (`streams.parquet`, `creators.parquet`, `channels.parquet`, `games.parquet`, `videos.parquet` + `_manifest.json` & công cụ backfill CSV cũ).
- [x] Tạo script lập lịch Windows Task Scheduler (`scripts/register_windows_task.ps1`) & Python runner (`src/ingestion/scheduler.py`) chạy định kỳ 6 khung giờ/ngày để xóa bỏ thiên lệch múi giờ.

---

### Sprint 2 — PostgreSQL Warehouse & Feature Engineering (P1)

#### `TW-05`: Dựng PostgreSQL trên Docker & Bảng Watermark Incremental (`✅ Done`)
- [x] Tạo `docker-compose.yml` khởi chạy PostgreSQL 16 (lưu volume bền vững, cấu hình biến môi trường qua `.env`).
- [x] Khởi tạo các schema `meta`, `bronze`, `silver`, `gold`, bảng `meta.ingestion_runs` và trình nạp Incremental/Idempotent `src/warehouse/load_bronze.py` theo dõi các `snapshot_id` đã nạp (chạy lại không nhân đôi bản ghi, tự rollback khi lỗi).

#### `TW-06`: Module Làm sạch Nghiệp vụ & Feature Engineering (`src/processing/clean_data.py`) (`✅ Done`)
- [x] Chuyển code từ `notebook/clean_data.ipynb` sang `src/processing/clean_data.py`, dọn thư mục rỗng thừa `src/ingestion/processing/` và `notebook/data/`.
- [x] Gắn cờ VOD `is_live_recording` (thumbnail `404_processing` hoặc trùng `stream_id` đang live) và `is_short_fragment` (`duration_seconds < 300`).
- [x] Tính chuẩn `views_per_content_hour` (từ `duration_seconds`), thêm `vod_age_days` và `views_per_day_online`.
- [x] Bóc tách đặc trưng: `has_drops` (từ tags `DropsEnabled`/`Drops有効` & tiêu đề), `is_esports_broadcast`, `has_bot_commands`, `emoji_count`, `uppercase_ratio`, `is_gaming_category`.

#### `TW-07`: Thiết kế & Nạp Tầng Gold Kimball Schema trên PostgreSQL (`✅ Done`)
- [x] Xây dựng `dim_creators` theo chuẩn **SCD Type 2** (`creator_sk`, `user_id`, `broadcaster_type`, `valid_from`, `valid_to`, `is_current`).
- [x] Xây dựng `dim_games`, `dim_date`, `dim_time`, và tách chuẩn 1NF với `dim_tags` + `bridge_stream_tags`.
- [x] Xây dựng bảng `fact_stream_snapshots` và `fact_videos` kèm Indexes & Foreign Keys (`sql/init/02_init_gold_kimball.sql` & `src/warehouse/load_gold.py`).

---

### Sprint 3 — `dbt-postgres`, Data Quality & Analytical Marts (P1)

#### `TW-08`: Tích hợp `dbt-postgres` & Kiểm định Chất lượng Dữ liệu (`✅ Done`)
- [x] Khởi tạo project `dbt_twitch` kết nối PostgreSQL, tổ chức mô hình `staging -> intermediate -> marts`.
- [x] Thiết lập `dbt test` (kiểm tra khóa chính, khóa ngoại, miền giá trị hợp lệ, custom HHI/viewers tests), cổng `src/processing/quality_checks.py` và bộ `19` unit/integration tests trong `tests/`.

#### `TW-09`: Xây dựng Tầng Analytical Data Marts cho DA/BI (`✅ Done`)
- [x] `mart_stream_sessions`: Tổng hợp các snapshot theo `stream_id` (chống lỗi Double-Counting, tính `peak_viewers`, `avg_viewers`, `observed_snapshots`).
- [x] `mart_game_market_structure`: Tính tỷ lệ Cung–Cầu (`viewers_per_channel`), thị phần, chỉ số độc quyền **HHI** và phân nhóm 4 góc phần tư thị trường.
- [x] `mart_creator_live_vs_vod`: Kết hợp hiệu suất Live, `live_engagement_rate` (`viewer_count / follower_count`) và hiệu suất VOD đã hoàn tất (`src/processing/build_marts.py` & `sql/init/03_init_analytical_marts.sql`).

---

### Sprint 4 — Deep Research, Orchestration & Portfolio Polish (P2/P3)

#### `TW-10`: Notebook Nghiên cứu Định lượng Chuyên sâu (`notebook/research_analysis.ipynb`) (`✅ Done`)
- [x] Phân tích bất bình đẳng sự chú ý: Đường cong **Lorenz** & hệ số **Gini** toàn sàn (`0.6378`) / theo ngôn ngữ.
- [x] Phân cụm ma trận cơ hội tựa game (**HHI × Viewers-per-Channel**, phát hiện `30` game Đại dương xanh).
- [x] Kiểm định thống kê phi tham số (**Mann-Whitney U / Kruskal-Wallis**) và mô hình hồi quy đa biến Log-Linear OLS đánh giá tác động của `broadcaster_type`, `has_drops`, `is_esports_broadcast`, `is_branded_content`, `tag_count`.

#### `TW-11`: Tự động hóa Điều phối Pipeline (Prefect / Native DAG Runner) (`✅ Done`)
- [x] Đóng gói toàn bộ luồng `API Ingestion -> Bronze Parquet -> Clean Silver -> DQ Gate -> Gold Marts & Research -> PostgreSQL Sync -> dbt build` thành DAG tự động có retry & JSONL telemetry tại `src/orchestration/pipeline_flow.py`.

#### `TW-12`: Interactive Dashboard & Hồ sơ GitHub Portfolio (`✅ Done`)
- [x] Xây dựng Streamlit BI Dashboard tương tác (`src/dashboard/app.py`) tự động kết nối PostgreSQL `gold.*` (kèm fallback offline `data/processed/`).
- [x] Hoàn thiện `requirements.txt` và `README.md` (kèm sơ đồ Kiến trúc Mermaid, sơ đồ ERD Star Schema, benchmark kỹ thuật và tóm tắt kết quả nghiên cứu).
