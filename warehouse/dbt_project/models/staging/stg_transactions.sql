SELECT
    transaction_id,
    customer_id,
    account_id,
    transaction_timestamp,
    amount,
    currency,
    transaction_category,
    payment_method,
    transaction_status,
    merchant_ref,
    is_late_arrival,
    batch_id,
    bronze_row_id,
    cleaned_at
FROM {{ source('silver', 'transactions') }}
