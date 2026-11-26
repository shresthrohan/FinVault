{{
    config(
        post_hook=(
            [
                "CREATE INDEX IF NOT EXISTS idx_dim_account_id ON {{ this }} (account_id)",
                "CREATE INDEX IF NOT EXISTS idx_dim_account_key ON {{ this }} (account_key)",
            ]
            if var('create_gold_indexes', true)
            else []
        )
    )
}}

SELECT
    md5(account_id) AS account_key,
    account_id,
    customer_id,
    account_type,
    account_status,
    opening_date,
    currency,
    batch_id,
    cleaned_at
FROM {{ ref('stg_accounts') }}
