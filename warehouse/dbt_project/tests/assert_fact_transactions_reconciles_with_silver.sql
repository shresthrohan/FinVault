-- Verifies Gold fact_transactions row count and native amount sum reconcile 100% with Silver.

WITH silver_totals AS (
    SELECT COUNT(*) AS row_count, COALESCE(SUM(amount), 0) AS total_amount
    FROM {{ ref('stg_transactions') }}
),
gold_totals AS (
    SELECT COUNT(*) AS row_count, COALESCE(SUM(amount), 0) AS total_amount
    FROM {{ ref('fact_transactions') }}
)
SELECT s.row_count AS silver_count, g.row_count AS gold_count, s.total_amount AS silver_amt, g.total_amount AS gold_amt
FROM silver_totals s
CROSS JOIN gold_totals g
WHERE s.row_count <> g.row_count
   OR s.total_amount <> g.total_amount
