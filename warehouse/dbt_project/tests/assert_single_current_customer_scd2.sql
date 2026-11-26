-- Ensures every customer in dim_customer has exactly one current record (is_current = TRUE)
-- and non-overlapping SCD Type 2 effective intervals.

WITH current_counts AS (
    SELECT
        customer_id,
        COUNT(*) FILTER (WHERE is_current = TRUE) AS current_row_count
    FROM {{ ref('dim_customer') }}
    GROUP BY customer_id
    HAVING COUNT(*) FILTER (WHERE is_current = TRUE) <> 1
),
bad_intervals AS (
    SELECT customer_id
    FROM {{ ref('dim_customer') }}
    WHERE effective_to IS NOT NULL
      AND effective_to <= effective_from
)
SELECT customer_id FROM current_counts
UNION ALL
SELECT customer_id FROM bad_intervals
