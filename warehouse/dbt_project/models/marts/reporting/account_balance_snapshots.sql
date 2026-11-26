-- Periodic account balance snapshot reporting mart preserving native currency alongside static USD estimates.

SELECT
    fas.snapshot_date,
    da.account_type,
    da.account_status,
    fas.currency,
    COUNT(*) AS snapshot_account_count,
    COALESCE(SUM(fas.account_balance), 0.00)::numeric(18,2) AS total_balance_native,
    COALESCE(AVG(fas.account_balance), 0.00)::numeric(18,2) AS avg_balance_native,
    COALESCE(SUM(fas.estimated_balance_usd), 0.00)::numeric(18,2) AS total_estimated_balance_usd,
    COUNT(*) FILTER (WHERE fas.estimated_balance_usd IS NULL) AS fx_excluded_count,
    MAX(fas.fx_rate_version) AS fx_rate_version
FROM {{ ref('fact_account_snapshots') }} fas
INNER JOIN {{ ref('dim_account') }} da
    ON fas.account_key = da.account_key
GROUP BY fas.snapshot_date, da.account_type, da.account_status, fas.currency
