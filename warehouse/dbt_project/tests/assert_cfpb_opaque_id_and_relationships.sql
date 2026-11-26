-- Custom dbt data integrity test for Mandatory Correction #2:
-- 1. complaint_id must be a non-empty trimmed opaque string.
-- 2. If date_sent_to_company is present, days_to_send_to_company must be non-negative.

SELECT
    complaint_key
FROM {{ ref('fact_cfpb_complaints') }}
WHERE complaint_id IS NULL
   OR BTRIM(complaint_id) = ''
   OR (days_to_send_to_company IS NOT NULL AND days_to_send_to_company < 0)
