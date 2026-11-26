SELECT
    silver_customer_id,
    customer_id,
    customer_name,
    email,
    location,
    customer_segment,
    customer_creation_date,
    updated_at,
    is_late_arrival,
    batch_id,
    bronze_row_id,
    cleaned_at
FROM {{ source('silver', 'customers') }}
