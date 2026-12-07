-- Model staging chuẩn hóa dữ liệu sản phẩm từ chuỗi bán lẻ
-- Model staging chuẩn hóa dữ liệu sản phẩm từ chuỗi bán lẻ
WITH raw_retail AS (
    SELECT
        retail_source,
        retail_sku,
        product_name,
        brand_name,
        category,
        sale_price,
        listed_price,
        promo_label,
        in_stock_status,
        product_url,
        CAST(crawl_date AS DATE) AS crawl_date
    FROM read_parquet('../../data/bronze/retail/*/cellphones_products.parquet', hive_partitioning = true)
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY retail_source, retail_sku, crawl_date
            ORDER BY sale_price ASC
        ) AS rn
    FROM raw_retail
    WHERE sale_price > 0
)

SELECT
    CAST(LOWER(TRIM(retail_source)) AS VARCHAR) AS source,
    CAST(retail_sku AS VARCHAR) AS platform_product_id,
    CAST(NULL AS VARCHAR) AS spid,
    'cellphones_official'::VARCHAR AS seller_id,
    'CellphoneS Official'::VARCHAR AS seller_name,
    CAST(product_name AS VARCHAR) AS product_name,
    CAST(NULLIF(TRIM(brand_name), '') AS VARCHAR) AS brand_name,
    CAST(LOWER(TRIM(category)) AS VARCHAR) AS category,
    CAST(sale_price AS BIGINT) AS price,
    CASE
        WHEN listed_price IS NOT NULL AND listed_price <= 0 THEN NULL
        ELSE CAST(listed_price AS BIGINT)
    END AS original_price,
    CASE
        WHEN listed_price IS NOT NULL AND listed_price > 0 AND listed_price >= sale_price
            THEN ROUND((listed_price - sale_price) * 100.0 / listed_price, 2)
        ELSE NULL
    END AS discount_rate,
    CAST(NULL AS BIGINT) AS quantity_sold,
    CAST(NULL AS DOUBLE) AS rating_average,
    CAST(NULL AS BIGINT) AS review_count,
    TRUE AS is_official_store,
    -- Hỗ trợ an toàn cả boolean (schemas.py) lẫn chuỗi enum ('in_stock')
    CASE
        WHEN LOWER(CAST(in_stock_status AS VARCHAR)) IN ('true', '1', 'in_stock') THEN TRUE
        ELSE FALSE
    END AS in_stock_status,
    crawl_date
FROM deduplicated
WHERE rn = 1