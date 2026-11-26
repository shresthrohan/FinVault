{{
    config(
        materialized='incremental',
        unique_key='observation_key',
        on_schema_change='sync_all_columns',
        tags=['sec_edgar', 'public_data']
    )
}}

SELECT
    f.fact_id AS observation_key,
    MD5(f.cik) AS company_key,
    f.cik,
    CAST(TO_CHAR(f.end_date, 'YYYYMMDD') AS INTEGER) AS date_key,
    f.taxonomy,
    f.concept,
    f.concept_label,
    f.unit,
    f.is_instant,
    f.start_date,
    f.period_start_date_key,
    f.end_date,
    f.period_days,
    f.val_usd,
    f.accn,
    f.filed_date,
    f.form,
    f.fy,
    f.fp,
    f.frame,
    f.batch_id,
    f.bronze_row_id,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin,
    f.cleaned_at
FROM {{ ref('stg_sec_company_facts') }} f
{% if is_incremental() %}
WHERE f.cleaned_at >= (
    SELECT COALESCE(MAX(cleaned_at), '1900-01-01'::timestamptz)
    FROM {{ this }}
)
{% endif %}
