-- Đảm bảo review_rating luôn nằm trong khoảng 1..5 sao
SELECT
    review_id,
    review_rating
FROM {{ ref('fact_reviews') }}
WHERE review_rating IS NULL
   OR review_rating < 1
   OR review_rating > 5
