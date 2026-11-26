-- Verifies Gold loan business rules: positive principal, bounded outstanding balance, valid rate.

SELECT loan_id
FROM {{ ref('fact_loans') }}
WHERE principal_amount <= 0
   OR outstanding_amount < 0
   OR outstanding_amount > principal_amount
   OR interest_rate < 0
   OR interest_rate > 50
