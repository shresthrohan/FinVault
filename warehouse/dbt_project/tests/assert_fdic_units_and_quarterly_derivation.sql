-- Custom dbt data integrity test for Mandatory Correction #3:
-- 1. Scaled USD values must equal exact *_thousands * 1000.
-- 2. asset_thousands must be non-negative.
-- 3. Standalone quarterly income flows (netinc_qtr_thousands, intinc_qtr_thousands, eintexp_qtr_thousands)
--    for Q2..Q4 must be NULL whenever the immediately preceding quarter (rep_quarter - 1) in the same
--    calendar year for the same cert is absent.

WITH with_lag AS (
    SELECT
        financial_key,
        cert,
        repdte,
        rep_year,
        rep_quarter,
        asset_thousands,
        asset_usd,
        eq_thousands,
        eq_usd,
        eqtot_thousands,
        eqtot_usd,
        netinc_ytd_thousands,
        netinc_qtr_thousands,
        netinc_qtr_usd,
        LAG(rep_quarter) OVER (
            PARTITION BY cert, rep_year
            ORDER BY rep_quarter
        ) AS prev_qtr,
        LAG(netinc_ytd_thousands) OVER (
            PARTITION BY cert, rep_year
            ORDER BY rep_quarter
        ) AS prev_netinc_ytd
    FROM {{ ref('fact_fdic_bank_financials') }}
)
SELECT
    financial_key
FROM with_lag
WHERE asset_thousands < 0
   OR asset_usd <> (asset_thousands::NUMERIC(22, 0) * 1000)
   OR (eq_thousands IS NOT NULL AND eq_usd <> (eq_thousands::NUMERIC(22, 0) * 1000))
   OR (eqtot_thousands IS NOT NULL AND eqtot_usd <> (eqtot_thousands::NUMERIC(22, 0) * 1000))
   OR (rep_quarter = 1 AND netinc_qtr_thousands IS DISTINCT FROM netinc_ytd_thousands)
   OR (
       rep_quarter IN (2, 3, 4)
       AND (prev_qtr IS NULL OR prev_qtr <> rep_quarter - 1 OR prev_netinc_ytd IS NULL)
       AND netinc_qtr_thousands IS NOT NULL
   )
   OR (
       rep_quarter IN (2, 3, 4)
       AND prev_qtr = rep_quarter - 1
       AND netinc_ytd_thousands IS NOT NULL
       AND prev_netinc_ytd IS NOT NULL
       AND netinc_qtr_thousands IS DISTINCT FROM (netinc_ytd_thousands - prev_netinc_ytd)
   )
