# Từ điển Dữ liệu (Data Dictionary) — Twitch Data Warehouse

Tài liệu này mô tả chi tiết cấu trúc bảng, kiểu dữ liệu, khóa chính/ngoại, ý nghĩa nghiệp vụ và các **Business Rules / Quy tắc làm sạch** cho toàn bộ hệ thống `twitch_warehouse` (PostgreSQL 16).

---

## Tổng quan Kiến trúc (Medallion Architecture)

| Tầng (Schema) | Số lượng bảng/view | Mục đích chính | Đối tượng sử dụng |
| :--- | :---: | :--- | :--- |
| **`meta`** | 1 bảng | Quản lý watermark, nhật ký nạp dữ liệu (Audit & Idempotency). | Data Engineer |
| **`bronze`** | 5 bảng (`raw_*`) | Lưu trữ dữ liệu thô từ Twitch Helix API theo từng `snapshot_id`. | Data Engineer / DA (thực hành làm sạch trên Power Query) |
| **`gold`** (Star Schema) | 8 bảng (`dim_*`, `fact_*`, `bridge_*`) | Mô hình Kimball Star Schema chuẩn hóa (SCD Type 2, 1NF), đã làm sạch và tạo feature. | Data Analyst / BI / Data Scientist |
| **`gold`** (Analytical Views) | 2 views (`vw_mart_*`) | Các bảng tổng hợp sẵn ở cấp phiên live và thị trường game (HHI, Viewers/Channel). | Power BI / Streamlit Dashboard |

---

## Phần 1: Tầng Bronze (`bronze.raw_*`) — Dữ liệu thô từ Twitch API

> **Lưu ý chung cho tầng Bronze:**
> - Toàn bộ 5 bảng tầng Bronze đều có khóa chính tổ hợp `(snapshot_id, <entity_id>)` để lưu lịch sử nhiều lần quét mà không bị ghi đè.
> - Nếu bạn làm sạch trên **Power BI Power Query** và muốn bỏ `snapshot_id`, hãy **lọc/gom nhóm hoặc Sort theo `collected_at DESC` rồi Remove Duplicates** trên Business Key trước khi xóa cột `snapshot_id`.

---

### 1.1. `bronze.raw_streams`
- **Mô tả:** Danh sách các phiên livestream đang phát trực tiếp tại thời điểm gọi API (`/helix/streams`).
- **Mức độ chi tiết (Grain):** 1 dòng = 1 phiên livestream tại 1 thời điểm quét (`snapshot_id`, `id`).

| Tên cột | Kiểu dữ liệu | Key / Nullable | Ý nghĩa nghiệp vụ | Business Rule & Lưu ý làm sạch (Power BI) |
| :--- | :--- | :--- | :--- | :--- |
| `snapshot_id` | `VARCHAR(32)` | **PK**, NOT NULL | Mã định danh lần quét (VD: `20261209_100741Z`). | Xác định thời điểm chụp dữ liệu. Cần xử lý trước khi xóa trên Power Query. |
| `id` | `VARCHAR(64)` | **PK**, NOT NULL | `stream_id` — Mã định danh duy nhất của phiên livestream. | Giữ kiểu `Text` (không đổi sang số để tránh tràn/mất độ chính xác). |
| `user_id` | `VARCHAR(64)` | FK (logic), NULL | Mã định danh Creator đang phát live. | Dùng để nối với `raw_creators.id` và `raw_channels.broadcaster_id`. |
| `user_login` | `VARCHAR(128)` | NULL | Tên đăng nhập (handle viết thường, VD: `shroud`). | Dùng cho URL `twitch.tv/<user_login>`. |
| `user_name` | `VARCHAR(256)` | NULL | Tên hiển thị của kênh (có thể chứa tiếng Nhật/Hàn/ký tự đặc biệt). | Dùng hiển thị trên biểu đồ Power BI. |
| `game_id` | `VARCHAR(64)` | FK (logic), NULL | Mã danh mục/tựa game đang phát. | Nối với `raw_games.id`. Giá trị `""` hoặc `"0"` = Uncategorized (chưa chọn game). |
| `game_name` | `TEXT` | NULL | Tên tựa game hoặc danh mục (VD: `Just Chatting`, `League of Legends`). | Bao gồm cả **Gaming** và **Non-Gaming/IRL**. |
| `type` | `VARCHAR(32)` | NULL | Trạng thái luồng phát (`live`). | Luôn là `"live"` với dữ liệu từ endpoint này. |
| `title` | `TEXT` | NULL | Tiêu đề buổi livestream do streamer đặt. | Chứa tín hiệu marketing: `[DROPS]`, `!commands`, giải đấu Esports, emoji. |
| `viewer_count` | `BIGINT` | NULL | Số người xem đồng thời (CCV — Concurrent Viewers) tại thời điểm quét. | Bắt buộc `>= 0`. Phân phối lệch phải mạnh (Power-Law). |
| `started_at` | `TIMESTAMPTZ` | NULL | Thời điểm phiên livestream bắt đầu (UTC). | Dùng tính thời lượng phát live: `collected_at - started_at`. |
| `language` | `VARCHAR(32)` | NULL | Mã ngôn ngữ ISO-639-1 (VD: `en`, `ja`, `es`, `other`). | Chuẩn hóa viết thường; giá trị null thay bằng `"other"`. |
| `thumbnail_url` | `TEXT` | NULL | Đường dẫn ảnh thu nhỏ live (có placeholder `{width}x{height}`). | Ít dùng trong phân tích số liệu; có thể bỏ khi load vào Power BI. |
| `tag_ids` | `JSONB` | NULL | Danh sách mã tag cũ của Twitch (đã deprecated). | Thường là mảng rỗng `[]`. Nên bỏ qua, dùng cột `tags`. |
| `tags` | `JSONB` | NULL | Mảng JSON các tag tùy chỉnh của buổi live (VD: `["English", "DropsEnabled"]`). | Cần tách thành bảng cầu 1NF (`bridge_stream_tags`) nếu muốn đếm theo từng tag. |
| `is_mature` | `BOOLEAN` | NULL | Cờ nội dung giới hạn độ tuổi 18+ (`true`/`false`). | Dùng so sánh phân bổ người xem nội dung người lớn vs phổ thông. |
| `collected_at` | `TIMESTAMPTZ` | NULL | Thời điểm hệ thống thu thập dữ liệu (UTC). | Dùng để sắp xếp lấy bản ghi mới nhất khi khử trùng lặp. |
| `loaded_at` | `TIMESTAMPTZ` | NOT NULL | Thời điểm nạp dữ liệu vào PostgreSQL. | Cột kỹ thuật (Audit), không dùng phân tích nghiệp vụ. |

---

### 1.2. `bronze.raw_creators`
- **Mô tả:** Hồ sơ tài khoản của các Streamer/Creator (`/helix/users`).
- **Mức độ chi tiết (Grain):** 1 dòng = 1 Creator tại 1 lần quét (`snapshot_id`, `id`).

| Tên cột | Kiểu dữ liệu | Key / Nullable | Ý nghĩa nghiệp vụ | Business Rule & Lưu ý làm sạch (Power BI) |
| :--- | :--- | :--- | :--- | :--- |
| `snapshot_id` | `VARCHAR(32)` | **PK**, NOT NULL | Mã lần quét. | Khử trùng lặp theo `id` (giữ `collected_at` mới nhất) để tạo bảng `Dim_Creators`. |
| `id` | `VARCHAR(64)` | **PK**, NOT NULL | `user_id` — Mã định danh vĩnh viễn của Creator. | Khóa chính nghiệp vụ (Natural Key). Giữ kiểu `Text`. |
| `login` | `VARCHAR(128)` | NULL | Tên đăng nhập kênh (viết thường). | Có thể thay đổi theo thời gian (được theo dõi bằng SCD Type 2 ở tầng Gold). |
| `display_name` | `VARCHAR(256)` | NULL | Tên hiển thị chính thức của Creator. | Dùng làm nhãn trên dashboard. |
| `type` | `VARCHAR(64)` | NULL | Loại tài khoản hệ thống (`staff`, `admin`, `global_mod`, hoặc `""`). | Đa số là `""` (người dùng thường), không phải lỗi dữ liệu. |
| `broadcaster_type` | `VARCHAR(64)` | NULL | Cấp bậc đối tác kiếm tiền: `partner`, `affiliate`, hoặc `""`. | **Business Rule quan trọng:** Chuỗi rỗng `""` / `NULL` mang nghĩa là **`normal`** (kênh thường, chưa bật kiếm tiền) — cần Replace thành `"normal"`. |
| `description` | `TEXT` | NULL | Phần giới thiệu (Bio) của kênh. | Có thể chứa null hoặc chuỗi rỗng nếu streamer không viết bio. |
| `profile_image_url` | `TEXT` | NULL | Ảnh đại diện (Avatar). | Có thể dùng trong Power BI Table/Card (Data Category = Image URL). |
| `offline_image_url` | `TEXT` | NULL | Ảnh nền khi kênh offline. | Cột phụ, có thể bỏ trong Power BI để tiết kiệm RAM. |
| `view_count` | `BIGINT` | NULL | Tổng lượt xem kênh tích lũy (trường cũ của Twitch API, đã ngừng cập nhật). | **Lưu ý:** Twitch đã deprecate cột này (thường trả về `0`). Không dùng làm KPI chính. |
| `created_at` | `TIMESTAMPTZ` | NULL | Ngày tạo tài khoản Twitch (UTC). | Dùng tính tuổi nghề (Account Age) của Creator. |
| `collected_at` | `TIMESTAMPTZ` | NULL | Thời điểm thu thập dữ liệu. | Dùng để sắp xếp khi Deduplicate. |
| `loaded_at` | `TIMESTAMPTZ` | NOT NULL | Thời điểm nạp vào PostgreSQL. | Cột kỹ thuật. |

---

### 1.3. `bronze.raw_games`
- **Mô tả:** Danh mục tựa game và chuyên mục nội dung (`/helix/games`).
- **Mức độ chi tiết (Grain):** 1 dòng = 1 danh mục game tại 1 lần quét (`snapshot_id`, `id`).

| Tên cột | Kiểu dữ liệu | Key / Nullable | Ý nghĩa nghiệp vụ | Business Rule & Lưu ý làm sạch (Power BI) |
| :--- | :--- | :--- | :--- | :--- |
| `snapshot_id` | `VARCHAR(32)` | **PK**, NOT NULL | Mã lần quét. | Khử trùng lặp theo `id` để tạo bảng `Dim_Games`. |
| `id` | `VARCHAR(64)` | **PK**, NOT NULL | `game_id` — Mã định danh danh mục game. | Khóa chính nghiệp vụ. Giữ kiểu `Text`. |
| `name` | `TEXT` | NULL | Tên tựa game hoặc chuyên mục (VD: `VALORANT`, `Just Chatting`, `Art`). | **Business Rule:** Twitch gộp chung game và Non-Gaming (`Just Chatting`, `IRL`, `Music`, `ASMR`, `Special Events`...). Nên tạo cờ `is_gaming_category` để tách riêng khi phân tích thị trường game. |
| `box_art_url` | `TEXT` | NULL | Đường dẫn ảnh bìa game. | Có thể bỏ nếu không hiển thị ảnh bìa trên Power BI. |
| `igdb_id` | `VARCHAR(64)` | NULL | Mã liên kết với cơ sở dữ liệu game IGDB. | Thường `NULL`/rỗng với các danh mục Non-Gaming (như `Just Chatting`). |
| `collected_at` | `TIMESTAMPTZ` | NULL | Thời điểm thu thập dữ liệu. | Dùng sắp xếp khi Deduplicate. |
| `loaded_at` | `TIMESTAMPTZ` | NOT NULL | Thời điểm nạp vào PostgreSQL. | Cột kỹ thuật. |

---

### 1.4. `bronze.raw_channels`
- **Mô tả:** Thông tin cấu hình kênh, quảng cáo/tài trợ và số lượng người theo dõi (`/helix/channels` + `/helix/channels/followers`).
- **Mức độ chi tiết (Grain):** 1 dòng = 1 kênh tại 1 lần quét (`snapshot_id`, `broadcaster_id`).
- **Lưu ý dữ liệu hiện tại:** Chỉ các snapshot chạy từ phiên bản có `TW-03` trở đi (VD: `20261209_100741Z`) mới có dữ liệu ở bảng này (`2,974` dòng).

| Tên cột | Kiểu dữ liệu | Key / Nullable | Ý nghĩa nghiệp vụ | Business Rule & Lưu ý làm sạch (Power BI) |
| :--- | :--- | :--- | :--- | :--- |
| `snapshot_id` | `VARCHAR(32)` | **PK**, NOT NULL | Mã lần quét. | Khử trùng lặp theo `broadcaster_id` (ưu tiên dòng mới nhất có `follower_count` không null). |
| `broadcaster_id` | `VARCHAR(64)` | **PK**, NOT NULL | Mã định danh kênh (trùng khớp 1:1 với `user_id`). | Có thể **Merge (Left Join)** trực tiếp vào `Dim_Creators` trên Power Query. |
| `broadcaster_login` | `VARCHAR(128)` | NULL | Tên đăng nhập kênh. | Trùng ngữ nghĩa với `raw_creators.login`. |
| `broadcaster_name` | `VARCHAR(256)` | NULL | Tên hiển thị kênh. | Trùng ngữ nghĩa với `raw_creators.display_name`. |
| `broadcaster_language` | `VARCHAR(32)` | NULL | Ngôn ngữ mặc định của kênh. | Có thể khác với ngôn ngữ của 1 phiên stream cụ thể. |
| `game_id` | `VARCHAR(64)` | NULL | Game mặc định đang gắn trên kênh. | Nối với `raw_games.id`. |
| `game_name` | `TEXT` | NULL | Tên game gắn trên kênh. | Trùng ngữ nghĩa với `raw_streams.game_name`. |
| `title` | `TEXT` | NULL | Tiêu đề hiện tại của kênh. | Trùng ngữ nghĩa với `raw_streams.title`. |
| `delay` | `INTEGER` | NULL | Độ trễ luồng phát tính bằng giây (thường dùng trong Esports chống gian lận). | Mặc định `0`. Giá trị `> 0` thường là kênh giải đấu hoặc thi đấu xếp hạng cao. |
| `tags` | `JSONB` | NULL | Danh sách tag mặc định của kênh. | Định dạng mảng JSON. |
| `content_classification_labels` | `JSONB` | NULL | Nhãn phân loại nội dung nhạy cảm (VD: `Gambling`, `ProfanityVulgarity`, `ViolentGraphic`). | Mảng JSON; rỗng `[]` nghĩa là không gắn nhãn hạn chế. |
| `is_branded_content` | `BOOLEAN` | NULL | Cờ xác nhận buổi phát có tài trợ / quảng cáo thương hiệu (`#ad`, Sponsored). | `NULL` chuẩn hóa thành `FALSE`. Dùng đo lường tác động của nội dung tài trợ lên view. |
| `follower_count` | `BIGINT` | NULL | Tổng số người theo dõi (Followers) của kênh. | **Business Rule quan trọng:** `NULL` nghĩa là *chưa được lấy mẫu* (chế độ `fast`), **KHÔNG ĐƯỢC** điền thành `0` vì sẽ làm sai lệch trung bình và `live_engagement_rate`. |
| `follower_sampled` | `BOOLEAN` | NULL | Cờ xác nhận kênh này đã được gọi API lấy `follower_count` hay chưa (`true`/`false`). | Dùng làm bộ lọc trước khi tính `CCV / Followers`. |
| `collected_at` | `TIMESTAMPTZ` | NULL | Thời điểm thu thập dữ liệu. | Dùng sắp xếp khi Deduplicate. |
| `loaded_at` | `TIMESTAMPTZ` | NOT NULL | Thời điểm nạp vào PostgreSQL. | Cột kỹ thuật. |

---

### 1.5. `bronze.raw_videos`
- **Mô tả:** Danh sách video lưu lại sau livestream (VOD — Video On Demand) (`/helix/videos?type=archive`).
- **Mức độ chi tiết (Grain):** 1 dòng = 1 video VOD tại 1 lần quét (`snapshot_id`, `id`).

| Tên cột | Kiểu dữ liệu | Key / Nullable | Ý nghĩa nghiệp vụ | Business Rule & Lưu ý làm sạch (Power BI) |
| :--- | :--- | :--- | :--- | :--- |
| `snapshot_id` | `VARCHAR(32)` | **PK**, NOT NULL | Mã lần quét. | Khử trùng lặp theo `id` (giữ bản ghi mới nhất để lấy `view_count` cập nhật nhất). |
| `id` | `VARCHAR(64)` | **PK**, NOT NULL | `video_id` — Mã định danh duy nhất của VOD. | Khóa chính nghiệp vụ. Giữ kiểu `Text`. |
| `stream_id` | `VARCHAR(64)` | FK (tùy chọn), NULL | Mã phiên livestream gốc tạo ra VOD này. | Có thể không tồn tại trong `raw_streams` nếu là VOD của phiên live từ tuần/tháng trước. |
| `user_id` | `VARCHAR(64)` | FK (logic), NULL | Mã định danh Creator sở hữu VOD. | Nối với `raw_creators.id`. |
| `user_login` | `VARCHAR(128)` | NULL | Tên đăng nhập Creator. | Thông tin bổ trợ. |
| `user_name` | `VARCHAR(256)` | NULL | Tên hiển thị Creator. | Thông tin bổ trợ. |
| `title` | `TEXT` | NULL | Tiêu đề của VOD. | Thường kế thừa từ tiêu đề livestream. |
| `description` | `TEXT` | NULL | Mô tả video. | Đa số rỗng `""` với VOD lưu tự động. |
| `created_at` | `TIMESTAMPTZ` | NULL | Thời điểm tạo bản ghi VOD (UTC). | Gần trùng với `started_at` của buổi live. |
| `published_at` | `TIMESTAMPTZ` | NULL | Thời điểm VOD được xuất bản công khai (UTC). | Dùng tính tuổi thọ video (`vod_age_days`). |
| `url` | `TEXT` | NULL | Đường dẫn trực tiếp tới VOD trên Twitch. | Có thể dùng làm Web URL link trên Power BI. |
| `thumbnail_url` | `TEXT` | NULL | Đường dẫn ảnh thu nhỏ VOD. | **Business Rule cực kỳ quan trọng:** Nếu chứa chuỗi `404_processing`, đây là **VOD đang ghi dở** (streamer đang live) -> Cần gắn cờ `is_live_recording = TRUE` và loại khỏi phân tích hiệu suất VOD hoàn chỉnh. |
| `viewable` | `VARCHAR(64)` | NULL | Quyền xem video (`public`). | Thường là `"public"`. |
| `view_count` | `BIGINT` | NULL | Tổng lượt xem VOD tích lũy đến thời điểm quét. | Bắt buộc `>= 0`. |
| `language` | `VARCHAR(32)` | NULL | Ngôn ngữ của VOD. | Chuẩn hóa viết thường. |
| `type` | `VARCHAR(64)` | NULL | Loại video (`archive`, `highlight`, `upload`). | Dự án thu thập loại `archive` (bản lưu đầy đủ của livestream). |
| `duration` | `VARCHAR(64)` | NULL | Thời lượng dạng chuỗi Twitch (VD: `"3h25m10s"`, `"45m12s"`). | **Cần parse ra giây (`duration_seconds`).** Video `< 300` giây (5 phút) là đoạn lỗi/rớt mạng (`is_short_fragment = TRUE`), cần lọc bỏ khi tính tỷ suất view/giờ. |
| `muted_segments` | `JSONB` | NULL | Các đoạn âm thanh bị tắt tiếng do bản quyền nhạc (DMCA). | `NULL` nếu không bị tắt tiếng; mảng JSON `[{duration, offset}]` nếu có vi phạm bản quyền âm thanh. |
| `collected_at` | `TIMESTAMPTZ` | NULL | Thời điểm thu thập dữ liệu. | Dùng tính `vod_age_days = collected_at - published_at`. |
| `loaded_at` | `TIMESTAMPTZ` | NOT NULL | Thời điểm nạp vào PostgreSQL. | Cột kỹ thuật. |

---

## Phần 2: Tầng Gold (`gold.*`) — Kimball Star Schema (Đã làm sạch & Chuẩn hóa)

> **Gợi ý cho Power BI:** Nếu bạn muốn làm báo cáo nhanh, chuẩn xác mà không phải viết lại công thức làm sạch (regex `duration`, lọc `404_processing`, chuẩn hóa tag 1NF, tính `live_engagement_rate`), hãy kết nối trực tiếp vào các bảng `gold.*` dưới đây.

### 2.1. Các bảng Dimension (`gold.dim_*`)

#### `gold.dim_creators` (Slowly Changing Dimension Type 2)
Lưu lịch sử thay đổi thuộc tính của Creator (tên hiển thị, hạng `broadcaster_type`, bậc `follower_tier`).

| Tên cột | Kiểu dữ liệu | Key / Ràng buộc | Ý nghĩa & Logic xử lý |
| :--- | :--- | :--- | :--- |
| `creator_sk` | `BIGSERIAL` | **PK** (Surrogate Key) | Khóa thay thế dùng để nối với `fact_stream_snapshots` và `fact_videos`. |
| `user_id` | `VARCHAR(64)` | NOT NULL (Natural Key) | Mã Creator gốc từ Twitch. Có thể xuất hiện nhiều dòng nếu thuộc tính thay đổi qua thời gian. |
| `login` | `VARCHAR(128)` | NULL | Tên đăng nhập kênh. |
| `display_name` | `VARCHAR(256)` | NULL | Tên hiển thị. |
| `broadcaster_type` | `VARCHAR(32)` | NOT NULL | Đã chuẩn hóa: `partner`, `affiliate`, `normal` (không còn chuỗi rỗng). |
| `follower_count` | `BIGINT` | NULL | Số người theo dõi gần nhất (giữ `NULL` nếu chưa lấy mẫu). |
| `follower_tier` | `VARCHAR(32)` | NOT NULL | Phân khúc quy mô kênh: `Unknown` (null), `Nano (<1k)`, `Micro (1k-10k)`, `Mid (10k-100k)`, `Macro (100k-1M)`, `Mega (>1M)`. |
| `account_created_at` | `TIMESTAMPTZ` | NULL | Ngày lập tài khoản. |
| `profile_image_url` | `TEXT` | NULL | URL ảnh đại diện. |
| `scd_hash` | `VARCHAR(64)` | NOT NULL | Mã băm SHA-256 của các thuộc tính theo dõi để phát hiện thay đổi SCD Type 2. |
| `valid_from` | `TIMESTAMPTZ` | NOT NULL | Thời điểm phiên bản hồ sơ này bắt đầu có hiệu lực. |
| `valid_to` | `TIMESTAMPTZ` | NULL | Thời điểm hết hiệu lực (`NULL` nếu là bản ghi hiện hành). |
| `is_current` | `BOOLEAN` | NOT NULL | `TRUE` = bản ghi mới nhất (Unique Index trên `user_id WHERE is_current = TRUE`). |

#### `gold.dim_games`
| Tên cột | Kiểu dữ liệu | Key / Ràng buộc | Ý nghĩa & Logic xử lý |
| :--- | :--- | :--- | :--- |
| `game_sk` | `BIGSERIAL` | **PK** | Khóa thay thế cho bảng Fact. |
| `game_id` | `VARCHAR(64)` | UNIQUE, NOT NULL | Mã game gốc (`"0"` = Uncategorized). |
| `game_name` | `TEXT` | NOT NULL | Tên game/danh mục đã điền khuyết. |
| `igdb_id` | `VARCHAR(64)` | NULL | Mã IGDB. |
| `is_gaming_category` | `BOOLEAN` | NOT NULL | `FALSE` với các chuyên mục Non-Gaming (`Just Chatting`, `IRL`, `Music`, `Art`, `ASMR`, `Talk Shows & Podcasts`, `Sports`, `Uncategorized`...), `TRUE` với Video Games. |
| `box_art_url` | `TEXT` | NULL | Ảnh bìa game. |
| `updated_at` | `TIMESTAMPTZ` | NOT NULL | Thời điểm cập nhật gần nhất. |

#### `gold.dim_date` & `gold.dim_time`
| Bảng | Các cột chính | Ý nghĩa & Logic xử lý |
| :--- | :--- | :--- |
| **`gold.dim_date`** | `date_key` (**PK**, `YYYYMMDD`), `full_date`, `day_of_week` (`0=Mon..6=Sun`), `day_name`, `is_weekend`, `month_num`, `year_num` | Chiều ngày chuẩn hóa để phân tích xu hướng ngày thường vs cuối tuần. |
| **`gold.dim_time`** | `time_key` (**PK**, `0..23`), `hour_utc`, `hour_ict_vn` (UTC+7), `hour_us_east` (UTC-5), `hour_eu_central` (UTC+1), `prime_region_window` | Quy đổi khung giờ vàng toàn cầu (Asia/VN, EU, US East) từ giờ UTC. |

#### `gold.dim_tags` & `gold.bridge_stream_tags` (Chuẩn hóa 1NF Many-to-Many)
| Bảng | Tên cột | Kiểu dữ liệu | Key | Ý nghĩa |
| :--- | :--- | :--- | :--- | :--- |
| **`gold.dim_tags`** | `tag_sk` | `BIGSERIAL` | **PK** | Khóa thay thế của Tag. |
| | `tag_slug` | `VARCHAR(256)` | UNIQUE | Tag đã chuẩn hóa viết thường, xóa khoảng trắng thừa. |
| | `tag_display` | `VARCHAR(256)` | NOT NULL | Tên tag hiển thị gốc. |
| | `is_drops_tag` | `BOOLEAN` | NOT NULL | `TRUE` nếu tag liên quan đến sự kiện nhận quà (`drops`, `dropsenabled`). |
| **`gold.bridge_stream_tags`** | `snapshot_id`, `stream_id`, `tag_sk` | `VARCHAR`, `VARCHAR`, `BIGINT` | **PK**, **FK** | Bảng cầu tách mảng JSON `tags` thành từng dòng chuẩn 1NF, nối `fact_stream_snapshots` với `dim_tags`. |

---

### 2.2. Các bảng Fact (`gold.fact_*`)

#### `gold.fact_stream_snapshots`
- **Grain:** 1 dòng = 1 phiên livestream tại 1 thời điểm quét `(snapshot_id, stream_id)`.

| Tên cột | Kiểu dữ liệu | Key / Ràng buộc | Ý nghĩa & Công thức Feature Engineering |
| :--- | :--- | :--- | :--- |
| `snapshot_id`, `stream_id` | `VARCHAR(32)`, `VARCHAR(64)` | **PK** | Khóa chính tổ hợp. |
| `creator_sk`, `game_sk`, `date_key`, `time_key` | `BIGINT` / `INT` / `SMALLINT` | **FK** | Khóa ngoại trỏ tới 4 bảng Dimension tương ứng. |
| `user_id`, `game_id`, `language` | `VARCHAR` | NOT NULL | Khóa tự nhiên và ngôn ngữ đã chuẩn hóa. |
| `viewer_count` | `INTEGER` | `>= 0` | Số người xem đồng thời (CCV). |
| `log_viewer_count` | `NUMERIC(10,4)` | NOT NULL | $\ln(1 + \text{viewer\_count})$ — Dùng cho hồi quy OLS và trực quan hóa phân phối lệch. |
| `follower_count` | `BIGINT` | NULL | Số người theo dõi (lấy từ `raw_channels`, giữ nguyên `NULL` nếu chưa lấy mẫu). |
| `follower_sampled` | `BOOLEAN` | NOT NULL | Cờ xác nhận đã lấy mẫu follower. |
| `live_engagement_rate` | `NUMERIC(12,6)` | NULL | $\frac{\text{viewer\_count}}{\text{follower\_count}}$ (chỉ tính khi `follower_count > 0`, còn lại `NULL`). Đo lường tỷ lệ chuyển đổi người theo dõi thành người xem trực tiếp. |
| `uptime_minutes` | `NUMERIC(10,1)` | NOT NULL | Thời gian đã phát live tính đến lúc quét: `(collected_at - started_at) / 60`. |
| `is_mature`, `is_branded_content` | `BOOLEAN` | NOT NULL | Cờ 18+ và cờ nội dung tài trợ/quảng cáo. |
| `delay_seconds` | `INTEGER` | NOT NULL | Độ trễ phát sóng (giây). |
| `has_drops` | `BOOLEAN` | NOT NULL | `TRUE` nếu tiêu đề hoặc tag có chứa từ khóa Drops/quà tặng ingame. |
| `is_esports_broadcast` | `BOOLEAN` | NOT NULL | `TRUE` nếu tiêu đề/tag có tín hiệu giải đấu (`LCS`, `LCK`, `VCT`, `Major`, `Tournament`...). |
| `has_bot_commands` | `BOOLEAN` | NOT NULL | `TRUE` nếu tiêu đề có chứa lệnh chat bot dạng `!socials`, `!discord`, `!drops`. |
| `emoji_count` | `INTEGER` | NOT NULL | Số lượng ký tự Emoji trong tiêu đề. |
| `uppercase_ratio` | `NUMERIC(6,3)` | `[0.0, 1.0]` | Tỷ lệ chữ viết HOA trong tiêu đề (đo lường mức độ "clickbait"/nhấn mạnh). |
| `tag_count` | `INTEGER` | NOT NULL | Số lượng tag gắn trên phiên live. |
| `title`, `started_at`, `collected_at` | `TEXT`, `TIMESTAMPTZ` | NULL / NOT NULL | Tiêu đề và các mốc thời gian UTC. |

#### `gold.fact_videos`
- **Grain:** 1 dòng = 1 VOD tại 1 lần quét `(snapshot_id, video_id)`.

| Tên cột | Kiểu dữ liệu | Key / Ràng buộc | Ý nghĩa & Công thức Feature Engineering |
| :--- | :--- | :--- | :--- |
| `snapshot_id`, `video_id` | `VARCHAR(32)`, `VARCHAR(64)` | **PK** | Khóa chính tổ hợp. |
| `stream_id`, `creator_sk`, `user_id` | `VARCHAR` / `BIGINT` | **FK** | Liên kết tới phiên live gốc và `dim_creators`. |
| `language` | `VARCHAR(32)` | NOT NULL | Ngôn ngữ VOD. |
| `view_count` | `BIGINT` | `>= 0` | Tổng lượt xem VOD. |
| `duration_seconds` | `INTEGER` | `>= 0` | Thời lượng video đã parse từ chuỗi `"XhYmZs"` sang tổng số giây. |
| `duration_hours` | `NUMERIC(10,3)` | NOT NULL | `duration_seconds / 3600.0`. |
| `views_per_content_hour` | `NUMERIC(14,1)` | NOT NULL | $\frac{\text{view\_count}}{\text{duration\_hours}}$ — Hiệu suất hút view trên mỗi giờ nội dung. |
| `vod_age_days` | `NUMERIC(10,3)` | NOT NULL | Tuổi thọ VOD tính theo ngày (`collected_at - published_at`). |
| `views_per_day_online` | `NUMERIC(14,1)` | NOT NULL | Tốc độ tích lũy view trung bình mỗi ngày kể từ lúc đăng. |
| `is_live_recording` | `BOOLEAN` | NOT NULL | **Cờ cách ly nhiễu #1:** `TRUE` nếu `thumbnail_url` chứa `404_processing` (VOD đang quay dở). |
| `is_short_fragment` | `BOOLEAN` | NOT NULL | **Cờ cách ly nhiễu #2:** `TRUE` nếu `duration_seconds < 300` (< 5 phút, đoạn rớt mạng). |
| `is_valid_completed_vod` | `BOOLEAN` | NOT NULL | `TRUE` khi **cả 2 cờ nhiễu đều `FALSE`**. **Luôn lọc cột này = `TRUE` khi phân tích VOD.** |
| `has_drops`, `is_esports_broadcast`, `has_bot_commands`, `emoji_count` | `BOOLEAN` / `INT` | NOT NULL | Các đặc trưng NLP trích xuất từ tiêu đề VOD. |
| `published_at`, `collected_at` | `TIMESTAMPTZ` | NULL / NOT NULL | Mốc thời gian xuất bản và thu thập. |

---

## Phần 3: Tầng Analytical Views & Metadata Governance

### 3.1. `gold.vw_mart_stream_sessions` (View)
- **Grain:** 1 dòng = 1 phiên livestream duy nhất (`stream_id`) đã gộp qua toàn bộ các lần quét.
- **Các chỉ số tổng hợp chính:** `observed_snapshots` (số lần quét thấy phiên live), `peak_viewers` (CCV đỉnh), `avg_viewers` (CCV trung bình), `min_viewers`, `max_uptime_minutes`, kèm thông tin Creator & Game (`broadcaster_type`, `follower_tier`, `primary_game_name`, `is_gaming_category`).

### 3.2. `gold.vw_mart_game_market_structure` (View)
- **Grain:** 1 dòng = 1 tựa game/danh mục (`game_id`).
- **Mục đích:** Phân tích cấu trúc cạnh tranh thị trường (tìm game "Đại dương xanh" — nhiều view nhưng ít bị độc quyền).

| Tên cột | Kiểu dữ liệu | Ý nghĩa & Công thức kinh tế học |
| :--- | :--- | :--- |
| `game_id`, `game_name`, `is_gaming_category` | `VARCHAR`, `TEXT`, `BOOLEAN` | Định danh và phân loại game. |
| `snapshots_observed` | `BIGINT` | Số lần quét ghi nhận có người phát game này. |
| `avg_active_channels` | `NUMERIC` | Số kênh phát đồng thời trung bình mỗi lần quét (độ đông đúc / nguồn cung). |
| `avg_total_viewers` | `NUMERIC` | Tổng lượng người xem trung bình mỗi lần quét (quy mô nhu cầu). |
| `avg_viewers_per_channel` | `NUMERIC` | `total_viewers / active_channels` — Mức người xem kỳ vọng trung bình trên mỗi kênh. |
| `avg_hhi_index` | `NUMERIC` | **Chỉ số Herfindahl-Hirschman** ($\sum s_i^2$, thang `0 – 10,000`). `< 1,500`: Cạnh tranh mở; `1,500 – 2,500`: Tập trung vừa; `> 2,500`: Độc quyền cao (1–2 streamer lớn gom hết view). |
| `avg_top1_share` | `NUMERIC` | Tỷ lệ thị phần người xem của Top 1 streamer lớn nhất trong game đó (`0.0 – 1.0`). |

> **Lưu ý bổ sung:** Ngoài 2 View trên PostgreSQL, pipeline còn xuất thêm file CSV Mart thứ 3 là `data/processed/mart_creator_live_vs_vod.csv` (so sánh hiệu suất Live CCV vs VOD `vod_to_live_multiplier` theo từng Creator).

---

### 3.3. `meta.ingestion_runs` (Bảng Watermark & Audit)
- **Mục đích:** Theo dõi trạng thái từng lần chạy pipeline để đảm bảo nạp dữ liệu tăng dần (Incremental) và chống nạp trùng (Idempotency).

| Tên cột | Kiểu dữ liệu | Key / Ràng buộc | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| `snapshot_id` | `VARCHAR(32)` | **PK** | Mã phiên thu thập dữ liệu. |
| `partition_date` | `DATE` | NOT NULL | Ngày phân vùng dữ liệu (`YYYY-MM-DD`). |
| `source_type` | `VARCHAR(32)` | NOT NULL | Nguồn nạp (`bronze_parquet` hoặc `raw_csv`). |
| `status` | `VARCHAR(20)` | CHECK (`running`, `completed`, `failed`) | Trạng thái nạp vào PostgreSQL. |
| `streams_rows`, `creators_rows`, `games_rows`, `channels_rows`, `videos_rows` | `INTEGER` | NOT NULL | Số dòng đã nạp thành công cho từng bảng Bronze. |
| `error_message` | `TEXT` | NULL | Thông báo lỗi nếu quá trình nạp thất bại. |
| `started_at`, `completed_at` | `TIMESTAMPTZ` | NOT NULL / NULL | Thời điểm bắt đầu và hoàn tất nạp snapshot. |
