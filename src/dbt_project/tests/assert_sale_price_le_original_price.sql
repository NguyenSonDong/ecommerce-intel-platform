-- Khi có original_price (> 0) thì giá bán phải <= giá gốc
SELECT
    source,
    platform_product_id,
    seller_id,
    crawl_date,
    price,
    original_price
FROM {{ ref('fact_price_daily') }}
WHERE original_price IS NOT NULL
  AND original_price > 0
  AND price > original_price
