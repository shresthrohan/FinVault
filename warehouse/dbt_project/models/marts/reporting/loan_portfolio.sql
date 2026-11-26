-- Loan portfolio breakdown by disbursement month, status, and current customer segment.

SELECT
    DATE_TRUNC('month', fl.disbursement_date)::date AS disbursement_month,
    fl.loan_status,
    dc.customer_segment,
    COUNT(*) AS loan_count,
    COALESCE(SUM(fl.principal_amount), 0.00)::numeric(18,2) AS total_principal_disbursed,
    COALESCE(SUM(fl.outstanding_amount), 0.00)::numeric(18,2) AS total_outstanding_amount,
    COALESCE(AVG(fl.principal_amount), 0.00)::numeric(18,2) AS avg_principal_amount,
    COALESCE(AVG(fl.interest_rate), 0.00)::numeric(6,2) AS avg_interest_rate
FROM {{ ref('fact_loans') }} fl
INNER JOIN {{ ref('dim_customer') }} dc
    ON fl.customer_id = dc.customer_id
   AND dc.is_current = TRUE
GROUP BY DATE_TRUNC('month', fl.disbursement_date)::date, fl.loan_status, dc.customer_segment
