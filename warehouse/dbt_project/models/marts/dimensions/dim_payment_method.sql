WITH methods AS (
    SELECT UNNEST(
        ARRAY['ACH', 'WIRE', 'CARD', 'INSTANT_TRANSFER', 'DIRECT_DEBIT']
    ) AS payment_method_name
)
SELECT
    md5(payment_method_name) AS payment_method_key,
    payment_method_name
FROM methods
