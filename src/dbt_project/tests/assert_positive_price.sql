-- Đảm bảo mọi bản ghi giá đều hợp lệ (price > 0)
SELECT
    source,
    platform_product_id,
    seller_id,
    crawl_date,
    price
FROM {{ ref('fact_price_daily') }}
WHERE price IS NULL
   OR price <= 0
