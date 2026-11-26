{{ config(tags=['cfpb', 'public_data']) }}

SELECT
    MD5(UPPER(BTRIM(company))) AS company_key,
    UPPER(BTRIM(company)) AS company_name,
    MIN(received_date) AS first_complaint_date,
    MAX(received_date) AS latest_complaint_date,
    COUNT(DISTINCT product)::INTEGER AS distinct_products_count,
    COUNT(DISTINCT state) FILTER (WHERE state IS NOT NULL)::INTEGER AS distinct_states_count,
    COUNT(*)::INTEGER AS total_complaints,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin
FROM {{ ref('stg_cfpb_complaints') }}
GROUP BY UPPER(BTRIM(company))
