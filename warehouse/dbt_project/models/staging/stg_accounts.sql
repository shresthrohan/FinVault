SELECT
    account_id,
    customer_id,
    account_type,
    account_status,
    opening_date,
    currency,
    batch_id,
    bronze_row_id,
    cleaned_at
FROM {{ source('silver', 'accounts') }}
