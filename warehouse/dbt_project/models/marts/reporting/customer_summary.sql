-- Customer-level analytical summary joining current SCD Type 2 attributes with activity metrics.

SELECT
    dc.customer_id,
    dc.customer_name,
    dc.location,
    dc.customer_segment,
    dc.customer_creation_date,
    COUNT(ft.transaction_id) AS total_transactions,
    COUNT(ft.transaction_id) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_transactions,
    COUNT(ft.transaction_id) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_transactions,
    COALESCE(
        SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'),
        0.00
    )::numeric(18,2) AS completed_estimated_volume_usd,
    COALESCE(
        AVG(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'),
        0.00
    )::numeric(18,2) AS avg_completed_estimated_usd,
    COUNT(ft.transaction_id) FILTER (
        WHERE ft.transaction_status = 'COMPLETED' AND ft.estimated_amount_usd IS NULL
    ) AS fx_excluded_count,
    MIN(ft.transaction_timestamp) AS first_transaction_at,
    MAX(ft.transaction_timestamp) AS last_transaction_at
FROM {{ ref('dim_customer') }} dc
LEFT JOIN {{ ref('fact_transactions') }} ft
    ON dc.customer_id = ft.customer_id
WHERE dc.is_current = TRUE
GROUP BY
    dc.customer_id,
    dc.customer_name,
    dc.location,
    dc.customer_segment,
    dc.customer_creation_date
