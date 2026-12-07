-- Bảng fact tổng hợp dữ liệu đánh giá sản phẩm
-- Bảng fact tổng hợp dữ liệu đánh giá sản phẩm (giữ nguyên seller_id nullable theo Bản vá #3)
WITH product_category_lookup AS (
    SELECT
        platform_product_id,
        ANY_VALUE(category) AS category
    FROM {{ ref('stg_tiki_products') }}
    GROUP BY platform_product_id
)

SELECT
    r.review_id,
    m.canonical_product_id,
    r.platform_product_id,
    r.spid,
    r.seller_id,
    COALESCE(m.category, c.category) AS category,
    r.review_rating,
    r.review_content,
    r.review_created_at,
    r.crawl_date
FROM {{ ref('stg_reviews') }} AS r
LEFT JOIN {{ ref('dim_product_mapping') }} AS m
    ON r.source = m.source
   AND r.platform_product_id = m.platform_product_id
LEFT JOIN product_category_lookup AS c
    ON r.platform_product_id = c.platform_product_id