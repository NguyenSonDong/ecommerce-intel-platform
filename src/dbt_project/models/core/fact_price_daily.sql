-- Bảng fact tổng hợp giá sản phẩm theo ngày
-- Bảng fact tổng hợp giá sản phẩm theo ngày (Grain 4 cột: source, platform_product_id, seller_id, crawl_date)
WITH unified_prices AS (
    SELECT
        source,
        platform_product_id,
        seller_id,
        crawl_date,
        category,
        brand_name,
        price,
        original_price,
        discount_rate,
        quantity_sold,
        rating_average,
        review_count,
        is_official_store,
        in_stock_status
    FROM {{ ref('stg_tiki_products') }}

    UNION ALL

    SELECT
        source,
        platform_product_id,
        seller_id,
        crawl_date,
        category,
        brand_name,
        price,
        original_price,
        discount_rate,
        quantity_sold,
        rating_average,
        review_count,
        is_official_store,
        in_stock_status
    FROM {{ ref('stg_retail_products') }}
)

SELECT
    p.source,
    p.platform_product_id,
    p.seller_id,
    p.crawl_date,
    m.canonical_product_id,
    p.category,
    p.brand_name,
    p.price,
    p.original_price,
    p.discount_rate,
    p.quantity_sold,
    p.rating_average,
    p.review_count,
    p.is_official_store,
    p.in_stock_status
FROM unified_prices AS p
LEFT JOIN {{ ref('dim_product_mapping') }} AS m
    ON p.source = m.source
   AND p.platform_product_id = m.platform_product_id