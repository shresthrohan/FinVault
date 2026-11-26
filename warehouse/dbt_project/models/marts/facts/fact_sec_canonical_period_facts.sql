{{
    config(
        materialized='table',
        tags=['sec_edgar', 'public_data']
    )
}}

WITH ranked_periodic AS (
    SELECT
        o.*,
        ROW_NUMBER() OVER (
            PARTITION BY
                o.cik,
                o.taxonomy,
                o.concept,
                o.unit,
                o.period_start_date_key,
                o.end_date
            ORDER BY
                o.filed_date DESC,
                o.accn DESC
        ) AS filing_recency_rank,
        COUNT(*) OVER (
            PARTITION BY
                o.cik,
                o.taxonomy,
                o.concept,
                o.unit,
                o.period_start_date_key,
                o.end_date
        ) AS observation_version_count
    FROM {{ ref('fact_sec_filing_observations') }} o
    WHERE o.form IN ('10-K', '10-Q', '10-K/A', '10-Q/A')
)
SELECT
    MD5(
        cik || '|' || taxonomy || '|' || concept || '|' || unit || '|'
        || period_start_date_key::TEXT || '|' || end_date::TEXT
    ) AS canonical_fact_key,
    observation_key AS selected_observation_key,
    company_key,
    cik,
    date_key,
    taxonomy,
    concept,
    concept_label,
    unit,
    is_instant,
    start_date,
    period_start_date_key,
    end_date,
    period_days,
    val_usd,
    accn AS selected_accn,
    filed_date AS selected_filed_date,
    form AS selected_form,
    fy AS selected_fy,
    fp AS selected_fp,
    frame AS selected_frame,
    observation_version_count::INTEGER AS observation_version_count,
    (observation_version_count > 1 OR form IN ('10-K/A', '10-Q/A')) AS has_restatement_or_comparative,
    batch_id,
    data_origin,
    cleaned_at
FROM ranked_periodic
WHERE filing_recency_rank = 1
