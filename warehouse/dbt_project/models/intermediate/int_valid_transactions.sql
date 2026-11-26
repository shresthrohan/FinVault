-- Resolves point-in-time SCD Type 2 customer_key, dimension keys, and static USD FX estimates
-- while preserving native transaction amount and currency.

SELECT
    md5(t.transaction_id) AS transaction_key,
    t.transaction_id,
    COALESCE(pit.customer_key, first_cust.customer_key) AS customer_key,
    t.customer_id,
    da.account_key,
    t.account_id,
    CAST(TO_CHAR(t.transaction_timestamp AT TIME ZONE 'UTC', 'YYYYMMDD') AS INTEGER) AS date_key,
    t.transaction_timestamp,
    t.amount,
    t.currency,
    fx.usd_rate AS applied_fx_rate,
    fx.rate_version AS fx_rate_version,
    fx.effective_date AS fx_effective_date,
    CASE
        WHEN fx.usd_rate IS NOT NULL THEN ROUND(t.amount * fx.usd_rate, 2)
        ELSE NULL
    END AS estimated_amount_usd,
    1 AS transaction_count,
    t.transaction_status,
    t.transaction_category,
    dpm.payment_method_key,
    t.payment_method,
    t.merchant_ref,
    t.is_late_arrival,
    t.batch_id,
    t.cleaned_at,
    GREATEST(
        t.cleaned_at,
        COALESCE(pit.customer_last_cleaned_at, first_cust.customer_last_cleaned_at, t.cleaned_at)
    ) AS effective_cleaned_at
FROM {{ ref('stg_transactions') }} t
INNER JOIN {{ ref('dim_account') }} da
    ON t.account_id = da.account_id
INNER JOIN {{ ref('dim_payment_method') }} dpm
    ON t.payment_method = dpm.payment_method_name
LEFT JOIN {{ ref('dim_customer') }} pit
    ON t.customer_id = pit.customer_id
   AND t.transaction_timestamp >= pit.effective_from
   AND (pit.effective_to IS NULL OR t.transaction_timestamp < pit.effective_to)
LEFT JOIN {{ ref('dim_customer') }} first_cust
    ON t.customer_id = first_cust.customer_id
   AND first_cust.version_number = 1
LEFT JOIN {{ ref('fx_rates') }} fx
    ON t.currency = fx.currency
