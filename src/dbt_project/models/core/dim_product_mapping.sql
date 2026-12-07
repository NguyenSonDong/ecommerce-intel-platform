-- Dimension ánh xạ SKU Tiki - SKU bán lẻ từ data/mapping/dim_product_mapping.csv
-- Dimension ánh xạ SKU Tiki - SKU bán lẻ từ data/mapping/dim_product_mapping.csv
WITH raw_mapping AS (
    SELECT
        CAST(canonical_product_id AS VARCHAR) AS canonical_product_id,
        CAST(LOWER(TRIM(source)) AS VARCHAR) AS source,
        CAST(platform_product_id AS VARCHAR) AS platform_product_id,
        CAST(canonical_name AS VARCHAR) AS canonical_name,
        CAST(LOWER(TRIM(category)) AS VARCHAR) AS category,
        CAST(NULLIF(TRIM(brand_name), '') AS VARCHAR) AS brand_name,
        CAST(match_confidence AS DOUBLE) AS match_confidence,
        CAST(verified_by AS VARCHAR) AS verified_by
    FROM read_csv_auto('../../data/mapping/dim_product_mapping.csv', header = true)
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY source, platform_product_id
            ORDER BY match_confidence DESC
        ) AS rn
    FROM raw_mapping
)

SELECT
    canonical_product_id,
    source,
    platform_product_id,
    canonical_name,
    category,
    brand_name,
    match_confidence,
    verified_by
FROM deduplicated
WHERE rn = 1