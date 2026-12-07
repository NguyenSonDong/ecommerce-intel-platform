-- Dimension sản phẩm chuẩn hóa (canonical) dùng chung giữa Tiki và chuỗi bán lẻ
-- Dimension sản phẩm chuẩn hóa (canonical) dùng chung giữa Tiki và chuỗi bán lẻ
SELECT
    canonical_product_id,
    ANY_VALUE(canonical_name) AS canonical_name,
    ANY_VALUE(category) AS category,
    ANY_VALUE(brand_name) AS brand_name,
    BOOL_OR(source = 'tiki') AS has_tiki,
    BOOL_OR(source IN ('cellphones', 'fptshop')) AS has_retail
FROM {{ ref('dim_product_mapping') }}
GROUP BY canonical_product_id