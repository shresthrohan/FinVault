{{
    config(
        post_hook=(
            [
                "CREATE INDEX IF NOT EXISTS idx_fact_loans_disb_date ON {{ this }} (disbursement_date)",
                "CREATE INDEX IF NOT EXISTS idx_fact_loans_status ON {{ this }} (loan_status)",
            ]
            if var('create_gold_indexes', true)
            else []
        )
    )
}}

-- Grain: one row per accepted, deduplicated loan origination.
-- date_key represents the loan disbursement_date.

SELECT
    md5(l.loan_id) AS loan_key,
    l.loan_id,
    COALESCE(pit.customer_key, first_cust.customer_key) AS customer_key,
    l.customer_id,
    CAST(TO_CHAR(l.disbursement_date, 'YYYYMMDD') AS INTEGER) AS date_key,
    l.disbursement_date,
    l.maturity_date,
    l.principal_amount,
    l.outstanding_amount,
    l.interest_rate,
    l.loan_status,
    l.batch_id,
    l.cleaned_at
FROM {{ ref('stg_loans') }} l
LEFT JOIN {{ ref('dim_customer') }} pit
    ON l.customer_id = pit.customer_id
   AND (l.disbursement_date::timestamp + INTERVAL '23 hours 59 minutes 59 seconds') AT TIME ZONE 'UTC' >= pit.effective_from
   AND (
       pit.effective_to IS NULL
       OR (l.disbursement_date::timestamp + INTERVAL '23 hours 59 minutes 59 seconds') AT TIME ZONE 'UTC' < pit.effective_to
   )
LEFT JOIN {{ ref('dim_customer') }} first_cust
    ON l.customer_id = first_cust.customer_id
   AND first_cust.version_number = 1
