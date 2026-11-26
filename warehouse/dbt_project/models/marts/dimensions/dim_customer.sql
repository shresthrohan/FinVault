{{
    config(
        post_hook=(
            [
                "CREATE INDEX IF NOT EXISTS idx_dim_customer_id_current ON {{ this }} (customer_id, is_current)",
                "CREATE INDEX IF NOT EXISTS idx_dim_customer_key ON {{ this }} (customer_key)",
            ]
            if var('create_gold_indexes', true)
            else []
        )
    )
}}

SELECT
    customer_key,
    customer_id,
    customer_name,
    email,
    location,
    customer_segment,
    customer_creation_date,
    effective_from,
    effective_to,
    is_current,
    version_number,
    source_updated_at,
    max_cleaned_at,
    customer_last_cleaned_at
FROM {{ ref('int_customer_history') }}
