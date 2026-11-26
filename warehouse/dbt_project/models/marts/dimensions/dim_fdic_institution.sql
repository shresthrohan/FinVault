{{ config(tags=['fdic', 'public_data']) }}

WITH institutions AS (
    SELECT
        cert,
        fed_rssd,
        institution_name,
        city,
        state_code,
        state_name,
        zip_code,
        is_active,
        bank_class,
        charter_agent,
        primary_regulator,
        fdic_region,
        established_date,
        insured_date,
        inactive_date,
        lei,
        holding_company_rssd,
        holding_company_name,
        domestic_offices,
        website_url,
        source_updated_date,
        latest_repdte,
        batch_id,
        cleaned_at
    FROM {{ ref('stg_fdic_institutions') }}
),
financials_fallback AS (
    SELECT DISTINCT ON (f.cert)
        f.cert,
        f.rssdid AS fed_rssd,
        f.institution_name,
        f.city,
        f.state_code,
        NULL::TEXT AS state_name,
        NULL::VARCHAR(10) AS zip_code,
        f.is_active,
        f.bank_class,
        NULL::VARCHAR(32) AS charter_agent,
        NULL::VARCHAR(32) AS primary_regulator,
        NULL::VARCHAR(64) AS fdic_region,
        NULL::DATE AS established_date,
        NULL::DATE AS insured_date,
        NULL::DATE AS inactive_date,
        NULL::VARCHAR(32) AS lei,
        NULL::BIGINT AS holding_company_rssd,
        NULL::TEXT AS holding_company_name,
        f.domestic_offices,
        NULL::TEXT AS website_url,
        f.repdte AS source_updated_date,
        f.repdte AS latest_repdte,
        f.batch_id,
        f.cleaned_at
    FROM {{ ref('stg_fdic_financials') }} f
    WHERE NOT EXISTS (
        SELECT 1
        FROM institutions i
        WHERE i.cert = f.cert
    )
    ORDER BY f.cert, f.repdte DESC
),
combined AS (
    SELECT * FROM institutions
    UNION ALL
    SELECT * FROM financials_fallback
)
SELECT
    MD5(cert::TEXT) AS institution_key,
    cert,
    fed_rssd,
    institution_name,
    city,
    state_code,
    state_name,
    zip_code,
    is_active,
    bank_class,
    charter_agent,
    primary_regulator,
    fdic_region,
    established_date,
    insured_date,
    inactive_date,
    lei,
    holding_company_rssd,
    holding_company_name,
    domestic_offices,
    website_url,
    source_updated_date,
    latest_repdte,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin,
    batch_id,
    cleaned_at
FROM combined
