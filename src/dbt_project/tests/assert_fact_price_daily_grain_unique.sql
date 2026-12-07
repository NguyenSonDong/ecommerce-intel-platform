-- Kiểm tra tính duy nhất của khóa chính 4 cột trên fact_price_daily (Bản vá #1)
SELECT
    source,
    platform_product_id,
    seller_id,
    crawl_date,
    COUNT(*) AS row_count
FROM {{ ref('fact_price_daily') }}
GROUP BY 1, 2, 3, 4
HAVING COUNT(*) > 1
