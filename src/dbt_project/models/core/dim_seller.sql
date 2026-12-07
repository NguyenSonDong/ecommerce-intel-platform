-- Dimension nhà bán Tiki (seller_id, cờ official store)
-- Dimension nhà bán (Tiki sellers & chuỗi bán lẻ)
WITH all_offers AS (
    SELECT
        source,
        seller_id,
        seller_name,
        is_official_store,
        crawl_date
    FROM {{ ref('stg_tiki_products') }}

    UNION ALL

    SELECT
        source,
        seller_id,
        seller_name,
        is_official_store,
        crawl_date
    FROM {{ ref('stg_retail_products') }}
)

SELECT
    source,
    seller_id,
    -- Lấy tên & cờ official theo ngày crawl mới nhất phòng trường hợp shop đổi trạng thái qua đêm
    ARG_MAX(seller_name, crawl_date) AS seller_name,
    ARG_MAX(is_official_store, crawl_date) AS is_official_store,
    MIN(crawl_date) AS first_seen_date,
    MAX(crawl_date) AS last_seen_date
FROM all_offers
GROUP BY source, seller_id