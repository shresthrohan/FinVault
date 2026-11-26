{{
    config(
        materialized='table',
        tags=['cfpb', 'public_data']
    )
}}

SELECT
    MD5(
        DATE_TRUNC('month', f.received_date)::DATE::TEXT || '|'
        || f.company_key || '|'
        || f.product || '|'
        || f.issue
    ) AS trend_key,
    DATE_TRUNC('month', f.received_date)::DATE AS complaint_month,
    f.company_key,
    f.company_name,
    f.product,
    f.issue,
    COUNT(*)::INTEGER AS total_complaints,
    COUNT(*) FILTER (WHERE f.is_timely IS TRUE)::INTEGER AS timely_response_count,
    COUNT(*) FILTER (WHERE f.is_timely IS FALSE)::INTEGER AS untimely_response_count,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE f.is_timely IS TRUE)
        / NULLIF(COUNT(*) FILTER (WHERE f.is_timely IS NOT NULL), 0),
        2
    ) AS timely_response_rate_pct,
    COUNT(*) FILTER (WHERE f.is_closed)::INTEGER AS closed_complaints_count,
    COUNT(*) FILTER (WHERE f.is_monetary_relief)::INTEGER AS monetary_relief_count,
    COUNT(*) FILTER (WHERE f.is_in_progress)::INTEGER AS in_progress_count,
    COUNT(*) FILTER (WHERE f.has_narrative)::INTEGER AS narrative_included_count,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin
FROM {{ ref('fact_cfpb_complaints') }} f
GROUP BY
    DATE_TRUNC('month', f.received_date)::DATE,
    f.company_key,
    f.company_name,
    f.product,
    f.issue
