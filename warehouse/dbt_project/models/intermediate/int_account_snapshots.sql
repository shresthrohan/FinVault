-- Enriches Silver account snapshots with dimension keys and static FX metadata.

SELECT
    md5(s.account_id || '|' || s.snapshot_date::text) AS snapshot_key,
    da.account_key,
    s.account_id,
    COALESCE(pit.customer_key, first_cust.customer_key) AS customer_key,
    da.customer_id,
    CAST(TO_CHAR(s.snapshot_date, 'YYYYMMDD') AS INTEGER) AS date_key,
    s.snapshot_date,
    da.currency,
    s.account_balance,
    fx.usd_rate AS applied_fx_rate,
    fx.rate_version AS fx_rate_version,
    fx.effective_date AS fx_effective_date,
    CASE
        WHEN fx.usd_rate IS NOT NULL THEN ROUND(s.account_balance * fx.usd_rate, 2)
        ELSE NULL
    END AS estimated_balance_usd,
    s.batch_id,
    s.cleaned_at
FROM {{ ref('stg_account_snapshots') }} s
INNER JOIN {{ ref('dim_account') }} da
    ON s.account_id = da.account_id
LEFT JOIN {{ ref('dim_customer') }} pit
    ON da.customer_id = pit.customer_id
   AND (s.snapshot_date::timestamp + INTERVAL '23 hours 59 minutes 59 seconds') AT TIME ZONE 'UTC' >= pit.effective_from
   AND (
       pit.effective_to IS NULL
       OR (s.snapshot_date::timestamp + INTERVAL '23 hours 59 minutes 59 seconds') AT TIME ZONE 'UTC' < pit.effective_to
   )
LEFT JOIN {{ ref('dim_customer') }} first_cust
    ON da.customer_id = first_cust.customer_id
   AND first_cust.version_number = 1
LEFT JOIN {{ ref('fx_rates') }} fx
    ON da.currency = fx.currency
