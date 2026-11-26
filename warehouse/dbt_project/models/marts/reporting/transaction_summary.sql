-- Daily & monthly transaction summary preserving native currency totals alongside estimated USD equivalents.

SELECT
    dd.full_date AS transaction_date,
    DATE_TRUNC('month', dd.full_date)::date AS transaction_month,
    ft.currency,
    ft.transaction_category,
    COUNT(*) AS total_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'PENDING') AS pending_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'REVERSED') AS reversed_transactions,
    COALESCE(SUM(ft.amount) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)::numeric(18,2)
        AS completed_volume_native,
    COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)::numeric(18,2)
        AS completed_estimated_volume_usd,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED' AND ft.estimated_amount_usd IS NULL)
        AS fx_excluded_count,
    MAX(ft.fx_rate_version) AS fx_rate_version
FROM {{ ref('fact_transactions') }} ft
INNER JOIN {{ ref('dim_date') }} dd
    ON ft.date_key = dd.date_key
GROUP BY dd.full_date, ft.currency, ft.transaction_category
