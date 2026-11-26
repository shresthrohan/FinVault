SELECT
    loan_id,
    customer_id,
    principal_amount,
    outstanding_amount,
    interest_rate,
    loan_status,
    disbursement_date,
    maturity_date,
    batch_id,
    bronze_row_id,
    cleaned_at
FROM {{ source('silver', 'loans') }}
