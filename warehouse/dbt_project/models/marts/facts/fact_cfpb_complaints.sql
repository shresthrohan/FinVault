{{
    config(
        materialized='incremental',
        unique_key='complaint_id',
        on_schema_change='sync_all_columns',
        tags=['cfpb', 'public_data']
    )
}}

SELECT
    MD5(c.complaint_id) AS complaint_key,
    c.complaint_id,
    MD5(UPPER(BTRIM(c.company))) AS company_key,
    MD5(c.product || '|' || COALESCE(c.sub_product, '')) AS product_key,
    CAST(TO_CHAR(c.received_date, 'YYYYMMDD') AS INTEGER) AS date_key,
    c.date_received,
    c.received_date,
    c.date_sent_to_company,
    CASE
        WHEN c.date_sent_to_company IS NOT NULL
        THEN GREATEST(0, (c.date_sent_to_company::DATE - c.received_date))
        ELSE NULL
    END AS days_to_send_to_company,
    UPPER(BTRIM(c.company)) AS company_name,
    c.product,
    c.sub_product,
    c.issue,
    c.sub_issue,
    c.state,
    c.zip_code,
    c.tags,
    c.submitted_via,
    c.company_response,
    c.company_public_response,
    c.timely,
    c.is_timely,
    c.consumer_consent_provided,
    c.consumer_disputed,
    (c.complaint_what_happened IS NOT NULL AND BTRIM(c.complaint_what_happened) <> '') AS has_narrative,
    (c.company_response ILIKE 'Closed%') AS is_closed,
    (c.company_response = 'Closed with monetary relief') AS is_monetary_relief,
    (c.company_response = 'In progress') AS is_in_progress,
    1 AS complaint_count,
    c.is_late_arrival,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin,
    c.batch_id,
    c.cleaned_at
FROM {{ ref('stg_cfpb_complaints') }} c
{% if is_incremental() %}
WHERE c.cleaned_at >= (
    SELECT COALESCE(MAX(cleaned_at), '1900-01-01'::timestamptz)
    FROM {{ this }}
)
{% endif %}
