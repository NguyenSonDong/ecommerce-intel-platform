-- Model staging chuẩn hóa dữ liệu sản phẩm từ Tiki
-- Model staging chuẩn hóa dữ liệu sản phẩm từ Tiki
WITH raw_tiki AS (
    SELECT
        product_id,
        spid,
        name,
        brand_name,
        category,
        price,
        original_price,
        discount_rate,
        quantity_sold,
        rating_average,
        review_count,
        seller_id,
        seller_name,
        is_official_store,
        CAST(crawl_date AS DATE) AS crawl_date
    FROM read_parquet('../../data/bronze/tiki/*/products.parquet', hive_partitioning = true)
),

filtered_tiki AS (
    SELECT
        *,
        CASE
            WHEN LOWER(TRIM(category)) = 'keyboard' THEN 'mechanical_keyboard'
            WHEN LOWER(TRIM(category)) = 'bluetooth_speaker' THEN 'mini_bluetooth_speaker'
            ELSE LOWER(TRIM(category))
        END AS normalized_category
    FROM raw_tiki
    WHERE price BETWEEN 200000 AND 5000000
      AND LOWER(name) NOT LIKE '%giả cơ%'
      AND LOWER(name) NOT LIKE '%soundbar%'
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY product_id, seller_id, crawl_date
            ORDER BY spid DESC
        ) AS rn
    FROM filtered_tiki
)

SELECT
    'tiki'::VARCHAR AS source,
    CAST(product_id AS VARCHAR) AS platform_product_id,
    CAST(spid AS VARCHAR) AS spid,
    CAST(seller_id AS VARCHAR) AS seller_id,
    CAST(seller_name AS VARCHAR) AS seller_name,
    CAST(name AS VARCHAR) AS product_name,
    CAST(NULLIF(TRIM(brand_name), '') AS VARCHAR) AS brand_name,
    CAST(normalized_category AS VARCHAR) AS category,
    CAST(price AS BIGINT) AS price,
    CAST(original_price AS BIGINT) AS original_price,
    CAST(discount_rate AS DOUBLE) AS discount_rate,
    CAST(quantity_sold AS BIGINT) AS quantity_sold,
    -- Vá bẫy README TV1: review_count = 0 đang mang 0.0 -> đổi thành NULL để không làm méo AVG()
    CASE
        WHEN review_count = 0 THEN NULL
        ELSE CAST(rating_average AS DOUBLE)
    END AS rating_average,
    CAST(review_count AS BIGINT) AS review_count,
    CAST(is_official_store AS BOOLEAN) AS is_official_store,
    TRUE AS in_stock_status,
    crawl_date
FROM deduplicated
WHERE rn = 1
