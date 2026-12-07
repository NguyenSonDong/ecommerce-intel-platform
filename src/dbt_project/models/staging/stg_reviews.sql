-- Model staging chuẩn hóa dữ liệu đánh giá sản phẩm
-- Model staging chuẩn hóa dữ liệu đánh giá sản phẩm
WITH raw_reviews AS (
    SELECT
        review_id,
        product_id,
        spid,
        seller_id,
        review_rating,
        review_content,
        review_created_at,
        CAST(crawl_date AS DATE) AS crawl_date
    FROM read_parquet('../../data/bronze/tiki/*/reviews.parquet', hive_partitioning = true)
    WHERE review_content IS NOT NULL
      AND TRIM(review_content) != ''
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY review_id
            ORDER BY crawl_date DESC
        ) AS rn
    FROM raw_reviews
)

SELECT
    CAST(review_id AS VARCHAR) AS review_id,
    'tiki'::VARCHAR AS source,
    CAST(product_id AS VARCHAR) AS platform_product_id,
    CAST(spid AS VARCHAR) AS spid,
    -- Bản vá #3: giữ nguyên seller_id dạng nullable, không tự điền giá trị giả
    CAST(seller_id AS VARCHAR) AS seller_id,
    CAST(review_rating AS INTEGER) AS review_rating,
    TRIM(review_content) AS review_content,
    CAST(review_created_at AS TIMESTAMPTZ) AS review_created_at,
    crawl_date
FROM deduplicated
WHERE rn = 1