-- Verifies Gold fact_account_snapshots reconciles 100% with Silver.

WITH silver_totals AS (
    SELECT COUNT(*) AS row_count, COALESCE(SUM(account_balance), 0) AS total_balance
    FROM {{ ref('stg_account_snapshots') }}
),
gold_totals AS (
    SELECT COUNT(*) AS row_count, COALESCE(SUM(account_balance), 0) AS total_balance
    FROM {{ ref('fact_account_snapshots') }}
)
SELECT s.row_count AS silver_count, g.row_count AS gold_count
FROM silver_totals s
CROSS JOIN gold_totals g
WHERE s.row_count <> g.row_count
   OR s.total_balance <> g.total_balance
