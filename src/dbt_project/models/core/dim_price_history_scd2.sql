-- Lịch sử giá SCD Type 2 (thay thế hoàn toàn snapshots/snp_prices.sql)
-- Lịch sử giá SCD Type 2 bằng SQL Window Function (thay thế hoàn toàn snapshots/snp_prices.sql)
WITH ordered_prices AS (
    SELECT
        source,
        platform_product_id,
        seller_id,
        canonical_product_id,
        price,
        original_price,
        discount_rate,
        crawl_date,
        LAG(price) OVER w          AS prev_price,
        LAG(original_price) OVER w AS prev_original_price,
        LAG(discount_rate) OVER w  AS prev_discount_rate
    FROM {{ ref('fact_price_daily') }}
    WINDOW w AS (
        PARTITION BY source, platform_product_id, seller_id
        ORDER BY crawl_date ASC
    )
),

change_points AS (
    SELECT *
    FROM ordered_prices
    WHERE prev_price IS NULL
       OR price          IS DISTINCT FROM prev_price
       OR original_price IS DISTINCT FROM prev_original_price
       OR discount_rate  IS DISTINCT FROM prev_discount_rate
)

SELECT
    md5(source || '|' || platform_product_id || '|' || seller_id || '|' || CAST(crawl_date AS VARCHAR)) AS price_history_sk,
    source,
    platform_product_id,
    seller_id,
    canonical_product_id,
    price,
    original_price,
    discount_rate,
    crawl_date AS valid_from,
    LEAD(crawl_date) OVER (
        PARTITION BY source, platform_product_id, seller_id
        ORDER BY crawl_date ASC
    ) AS valid_to,
    CASE
        WHEN LEAD(crawl_date) OVER (
            PARTITION BY source, platform_product_id, seller_id
            ORDER BY crawl_date ASC
        ) IS NULL THEN TRUE
        ELSE FALSE
    END AS is_current
FROM change_points