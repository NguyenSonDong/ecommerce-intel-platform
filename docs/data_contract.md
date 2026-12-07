# Data Contract — Đặc tả Schema & Ràng buộc Dữ liệu (v3.0 Final)

> **Single Source of Truth** cho toàn bộ 3 thành viên (**TV1, TV2, TV3**) trong dự án `ecommerce-intel-platform`. Mọi tên bảng, tên cột, khóa chính (grain), kiểu dữ liệu và chữ ký hàm đều tuân thủ đặc tả v3.0.

---

## 1. Phạm vi ngành hàng chuẩn (`ProductCategory`)

Hệ thống chỉ thu thập và xử lý đúng **5 ngành hàng phụ kiện công nghệ** (khung giá `200.000đ – 5.000.000đ`):

| Mã Enum (`category`) | Tên ngành hàng | Dải giá mục tiêu |
| :--- | :--- | :--- |
| `wireless_earbuds` | Tai nghe không dây (TWS / Bluetooth) | 200.000đ – 5.000.000đ |
| `power_bank` | Pin sạc dự phòng | 200.000đ – 3.000.000đ |
| `wireless_mouse` | Chuột không dây | 200.000đ – 4.000.000đ |
| `mechanical_keyboard` | Bàn phím cơ / không dây | 350.000đ – 5.000.000đ |
| `mini_bluetooth_speaker` | Loa Bluetooth mini | 300.000đ – 5.000.000đ |

---

## 2. Hợp đồng Tầng Bronze (`src/ingestion/schemas.py`)

### Quy tắc bất biến ở tầng Bronze
- **Giữ nguyên `None` (`NULL`)** cho các trường bị khuyết (`original_price`, `listed_price`, `discount_rate`, `quantity_sold`, `rating_average`, `review_count`, `seller_id`, `is_official_store`). **CẤM ép `None -> 0` hoặc `False`**.
- Cho phép `original_price` / `listed_price` `>= 0` hoặc `None` (khi `> 0` phải `>= price` / `sale_price`).
- Khử PII 2 lớp trên review: `extra="ignore"` loại bỏ tên/ID tài khoản người dùng và Regex che Email, SĐT, CCCD trong `review_content`.

### Vị trí lưu trữ Parquet (Hive Partitioning, nén Snappy)
- **Tiki Products:** `data/bronze/tiki/crawl_date=YYYY-MM-DD/products.parquet`
- **Tiki Reviews:** `data/bronze/tiki/crawl_date=YYYY-MM-DD/reviews.parquet`
- **Retail Products:** `data/bronze/retail/crawl_date=YYYY-MM-DD/retail_product.parquet` *(glob đọc tại Silver: `retail_product*.parquet`)*
- **SKU Mapping (TV2 chốt tay):** `data/mapping/dim_product_mapping.csv`
  - Cột: `canonical_product_id`, `source`, `platform_product_id`, `canonical_name`, `category`, `brand_name`, `match_confidence`, `verified_by`.

---

## 3. Hợp đồng Tầng Silver (`src/dbt_project/models/staging/`)

Materialization: `table` (lưu trực tiếp trong `data/warehouse/ecommerce.duckdb` để tệp DuckDB tự chứa hoàn toàn).

| Tên bảng | Tệp SQL | Khóa chính (Grain) | Quy tắc biến đổi chính |
| :--- | :--- | :--- | :--- |
| `stg_tiki_products` | `models/staging/stg_tiki_products.sql` | `(platform_product_id, seller_id, crawl_date)` | Đọc `read_parquet('../../data/bronze/tiki/*/products.parquet', hive_partitioning=true)`. Lọc giá `200.000–5.000.000`, loại nhiễu `"giả cơ"` / `"soundbar"`, khử trùng bằng `ROW_NUMBER()`, đổi `rating_average = 0.0 -> NULL` khi `review_count = 0`. |
| `stg_retail_products` | `models/staging/stg_retail_products.sql` | `(source, platform_product_id, crawl_date)` | Đọc `read_parquet('../../data/bronze/retail/*/retail_product*.parquet', hive_partitioning=true, union_by_name=true)`. Chuẩn hóa `source = LOWER(TRIM(retail_source))`, `platform_product_id = retail_sku`, `seller_id = source || '_official'`, `is_official_store = TRUE`, `price = sale_price`, `original_price = TRY_CAST(listed_price AS BIGINT)`. |
| `stg_reviews` | `models/staging/stg_reviews.sql` | `(review_id)` | Đọc `read_parquet('../../data/bronze/tiki/*/reviews.parquet', hive_partitioning=true)`. Lọc bỏ `review_content` rỗng, khử trùng theo `review_id` lấy `crawl_date DESC`, giữ nguyên `seller_id` nullable (**Bản vá #3**). |

---

## 4. Hợp đồng Tầng Gold Core (`src/dbt_project/models/core/`)

Materialization: `table` trong `data/warehouse/ecommerce.duckdb`.

| Tên bảng | Khóa chính (Grain) | Danh sách cột đầu ra & Ghi chú |
| :--- | :--- | :--- |
| `dim_product_mapping` | `(source, platform_product_id)` | `canonical_product_id`, `source`, `platform_product_id`, `canonical_name`, `category`, `brand_name`, `match_confidence`, `verified_by`. |
| `dim_canonical_product` | `(canonical_product_id)` | `canonical_product_id`, `canonical_name`, `category`, `brand_name`, `has_tiki` (bool), `has_retail` (bool). |
| `dim_seller` | `(source, seller_id)` | `source`, `seller_id`, `seller_name`, `is_official_store`, `first_seen_date`, `last_seen_date` (dùng `ARG_MAX(..., crawl_date)`). |
| `fact_price_daily` | **4 cột (Bản vá #1):** `(source, platform_product_id, seller_id, crawl_date)` | `source`, `platform_product_id`, `seller_id`, `crawl_date`, `canonical_product_id` (nullable), `category`, `brand_name`, `price`, `original_price`, `discount_rate`, `quantity_sold`, `rating_average`, `review_count`, `is_official_store`, `in_stock_status`. |
| `fact_reviews` | `(review_id)` | `review_id`, `canonical_product_id` (nullable), `platform_product_id`, `spid`, `seller_id` (nullable — **Bản vá #3**), `category`, `review_rating` (1–5), `review_content`, `review_created_at`, `crawl_date`. |
| `dim_price_history_scd2` | `(source, platform_product_id, seller_id, valid_from)` | `price_history_sk` (`md5`), `source`, `platform_product_id`, `seller_id`, `canonical_product_id`, `price`, `original_price`, `discount_rate`, `valid_from`, `valid_to`, `is_current`. Dựng bằng SQL Window Function (`LAG()`/`LEAD()`), **KHÔNG dùng `dbt snapshot`**. |

---

## 5. Hợp đồng 3 Bảng BI Marts & 4 Bảng ML Marts (Giai đoạn 2 & 3)

### 3 Bảng BI Marts (`src/dbt_project/models/marts/`)
- **`mart_price_benchmark_daily`** — PK `(canonical_product_id, crawl_date)`: `canonical_product_id`, `canonical_name`, `category`, `brand_name`, `crawl_date`, `tiki_min_price`, `tiki_median_price`, `tiki_official_price`, `tiki_seller_count`, `retail_sale_price`, `retail_listed_price`, `cross_platform_spread_pct`. *(CẤM dùng `AVG`/Mean cho giá Tiki — Bản vá #1).*
- **`mart_review_risk_kpi`** — PK `(aggregation_level, entity_id, category)`: `aggregation_level` (`'canonical_product'` / `'seller'`), `entity_id`, `category`, `total_reviews`, `negative_review_count` (`rating <= 2`), `customer_experience_risk_idx`, `seller_id_coverage_pct`. *(Chỉ tính cấp `seller` khi `seller_id IS NOT NULL` — Bản vá #3).*
- **`mart_data_health`** — PK `(crawl_date, source, table_name)`: `crawl_date`, `source`, `table_name`, `row_count`, `distinct_sku_count`, `missing_original_price_pct`, `missing_seller_id_pct`, `matched_sku_ratio_pct`, `ingestion_status` (`'OK'` / `'WARN'`).

### 4 Bảng ML Marts (`src/ml/evaluate_all.py` ghi vào DuckDB)
- **`mart_ml_sentiment_absa`** — PK `(review_id)`: `review_id`, `canonical_product_id`, `category`, `review_rating`, `overall_sentiment_pred`, `overall_model_name`, `aspect_chat_luong`, `aspect_gia_ca`, `aspect_dong_goi`, `aspect_giao_hang`, `inference_timestamp`.
- **`mart_ml_price_anomalies`** — PK `(source, platform_product_id, seller_id, crawl_date)`: `source`, `platform_product_id`, `seller_id`, `canonical_product_id`, `crawl_date`, `price`, `pct_change_1d`, `cross_platform_spread_pct`, `zscore_flag`, `iforest_score`, `is_anomaly_iforest`, `top_shap_feature`, `top_shap_value`.
- **`mart_ml_product_clusters`** — PK `(group_key)`: `group_key` (`COALESCE(canonical_product_id, source || '_' || platform_product_id)`), `category`, `kmeans_cluster_id`, `hdbscan_cluster_id`, `cluster_persona_label`, `avg_discount_rate`, `price_volatility_cv`, `median_spread_pct`, `negative_review_rate`.
- **`mart_ml_regression_pred`** — PK `(group_key, model_name, split_type)`: `group_key`, `category`, `target_name`, `model_name`, `split_type`, `y_true`, `y_pred`, `residual`, `abs_error`.

---

## 6. Hợp đồng Hàm Hybrid RAG (`src/rag/guardrails.py`)

```python
from pydantic import BaseModel, Field


class CitedAnswer(BaseModel):
    answer: str = Field(description="Câu trả lời ngắn gọn, chỉ dựa trên review được cung cấp.")
    cited_review_ids: list[str] = Field(description="Danh sách mã review_id gốc làm bằng chứng.")
    is_answerable: bool = Field(description="False nếu tập review không đủ thông tin trả lời.")


def ask_assistant(canonical_product_id: str, question: str) -> CitedAnswer:
    """Public RAG contract between retrieval/guardrails and Streamlit Tab 3."""
```
