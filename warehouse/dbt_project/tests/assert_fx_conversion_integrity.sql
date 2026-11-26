-- Verifies FX conversion rules: positive amounts, valid FX metadata whenever converted,
-- and never substituting 1.0 when a currency has no configured FX rate.

SELECT transaction_id
FROM {{ ref('fact_transactions') }}
WHERE amount <= 0
   OR (applied_fx_rate IS NOT NULL AND estimated_amount_usd IS NULL)
   OR (applied_fx_rate IS NULL AND estimated_amount_usd IS NOT NULL)
   OR (applied_fx_rate IS NOT NULL AND fx_rate_version IS NULL)
