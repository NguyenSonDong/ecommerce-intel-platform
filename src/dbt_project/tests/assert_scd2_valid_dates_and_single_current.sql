-- Kiểm tra 2 quy tắc SCD Type 2: (1) valid_from < valid_to khi valid_to NOT NULL; (2) mỗi SKU/Shop có đúng 1 dòng is_current = TRUE
WITH invalid_ranges AS (
    SELECT
        price_history_sk,
        'invalid_date_range' AS violation_type
    FROM {{ ref('dim_price_history_scd2') }}
    WHERE valid_to IS NOT NULL
      AND valid_to <= valid_from
),

invalid_current_counts AS (
    SELECT
        source || '|' || platform_product_id || '|' || seller_id AS price_history_sk,
        'invalid_current_count' AS violation_type
    FROM {{ ref('dim_price_history_scd2') }}
    GROUP BY source, platform_product_id, seller_id
    HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) != 1
)

SELECT * FROM invalid_ranges
UNION ALL
SELECT * FROM invalid_current_counts
