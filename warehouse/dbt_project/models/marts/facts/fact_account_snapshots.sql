{{
    config(
        materialized='incremental',
        unique_key='snapshot_key',
        on_schema_change='sync_all_columns',
        post_hook=(
            [
                "CREATE INDEX IF NOT EXISTS idx_fact_snap_date ON {{ this }} (snapshot_date)",
                "CREATE INDEX IF NOT EXISTS idx_fact_snap_acct_key ON {{ this }} (account_key)",
            ]
            if var('create_gold_indexes', true)
            else []
        )
    )
}}

-- Grain: one row per accepted account per snapshot_date.

SELECT
    snapshot_key,
    account_key,
    account_id,
    customer_key,
    customer_id,
    date_key,
    snapshot_date,
    currency,
    account_balance,
    applied_fx_rate,
    fx_rate_version,
    fx_effective_date,
    estimated_balance_usd,
    batch_id,
    cleaned_at
FROM {{ ref('int_account_snapshots') }}
{% if is_incremental() %}
WHERE cleaned_at >= (
    SELECT COALESCE(MAX(cleaned_at), '1900-01-01'::timestamptz)
    FROM {{ this }}
)
{% endif %}
