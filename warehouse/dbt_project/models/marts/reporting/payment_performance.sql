-- Payment rail performance breakdown with explicit settlement denominators (COMPLETED + FAILED).

SELECT
    DATE_TRUNC('month', dd.full_date)::date AS performance_month,
    ft.payment_method,
    ft.currency,
    COUNT(*) AS total_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_transactions,
    COUNT(*) FILTER (WHERE ft.transaction_status IN ('COMPLETED', 'FAILED')) AS eligible_settlement_transactions,
    CASE
        WHEN COUNT(*) FILTER (WHERE ft.transaction_status IN ('COMPLETED', 'FAILED')) > 0
        THEN ROUND(
            COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED')::numeric
            / COUNT(*) FILTER (WHERE ft.transaction_status IN ('COMPLETED', 'FAILED')),
            6
        )
        ELSE 0.0
    END AS failure_rate,
    COALESCE(SUM(ft.amount) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)::numeric(18,2)
        AS completed_volume_native,
    COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)::numeric(18,2)
        AS completed_estimated_volume_usd
FROM {{ ref('fact_transactions') }} ft
INNER JOIN {{ ref('dim_date') }} dd
    ON ft.date_key = dd.date_key
GROUP BY DATE_TRUNC('month', dd.full_date)::date, ft.payment_method, ft.currency
