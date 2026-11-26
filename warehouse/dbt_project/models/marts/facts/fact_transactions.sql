{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        on_schema_change='sync_all_columns',
        post_hook=(
            [
                "CREATE INDEX IF NOT EXISTS idx_fact_txn_date_key ON {{ this }} (date_key)",
                "CREATE INDEX IF NOT EXISTS idx_fact_txn_status_cur ON {{ this }} (transaction_status, currency)",
                "CREATE INDEX IF NOT EXISTS idx_fact_txn_cust_id ON {{ this }} (customer_id)",
                "CREATE INDEX IF NOT EXISTS idx_fact_txn_ts_desc ON {{ this }} (transaction_timestamp DESC)",
            ]
            if var('create_gold_indexes', true)
            else []
        )
    )
}}

SELECT
    transaction_key,
    transaction_id,
    customer_key,
    customer_id,
    account_key,
    account_id,
    date_key,
    transaction_timestamp,
    amount,
    currency,
    applied_fx_rate,
    fx_rate_version,
    fx_effective_date,
    estimated_amount_usd,
    transaction_count,
    transaction_status,
    transaction_category,
    payment_method_key,
    payment_method,
    merchant_ref,
    is_late_arrival,
    batch_id,
    cleaned_at,
    effective_cleaned_at
FROM {{ ref('int_valid_transactions') }}
{% if is_incremental() %}
WHERE effective_cleaned_at >= (
    SELECT COALESCE(MAX(effective_cleaned_at), '1900-01-01'::timestamptz)
    FROM {{ this }}
)
{% endif %}
