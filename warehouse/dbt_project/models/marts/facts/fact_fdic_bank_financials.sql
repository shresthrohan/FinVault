{{
    config(
        materialized='table',
        tags=['fdic', 'public_data']
    )
}}

WITH base AS (
    SELECT
        f.*,
        EXTRACT(YEAR FROM f.repdte)::INTEGER AS rep_year,
        EXTRACT(QUARTER FROM f.repdte)::INTEGER AS rep_quarter
    FROM {{ ref('stg_fdic_financials') }} f
),
with_prior_ytd AS (
    SELECT
        b.*,
        LAG(b.rep_quarter) OVER (
            PARTITION BY b.cert, b.rep_year
            ORDER BY b.rep_quarter
        ) AS prev_quarter_in_year,
        LAG(b.netinc_ytd_thousands) OVER (
            PARTITION BY b.cert, b.rep_year
            ORDER BY b.rep_quarter
        ) AS prev_netinc_ytd_thousands,
        LAG(b.intinc_ytd_thousands) OVER (
            PARTITION BY b.cert, b.rep_year
            ORDER BY b.rep_quarter
        ) AS prev_intinc_ytd_thousands,
        LAG(b.eintexp_ytd_thousands) OVER (
            PARTITION BY b.cert, b.rep_year
            ORDER BY b.rep_quarter
        ) AS prev_eintexp_ytd_thousands
    FROM base b
)
SELECT
    MD5(cert::TEXT || '|' || repdte::TEXT) AS financial_key,
    MD5(cert::TEXT) AS institution_key,
    cert,
    rssdid,
    CAST(TO_CHAR(repdte, 'YYYYMMDD') AS INTEGER) AS date_key,
    repdte,
    risdate,
    rep_year,
    rep_quarter,
    institution_name,
    city,
    state_code,
    is_active,
    bank_class,
    call_form,

    -- Native FDIC values reported in thousands of USD ($000s)
    asset_thousands,
    liab_thousands,
    eq_thousands,
    eqtot_thousands,
    dep_thousands,
    depdom_thousands,
    depfor_thousands,
    depins_thousands,
    coredep_thousands,
    lnlsnet_thousands,
    securities_thousands,
    cash_balances_thousands,

    -- Scaled full USD balance sheet values ($ = *_thousands * 1000)
    (asset_thousands::NUMERIC(22, 0) * 1000) AS asset_usd,
    (liab_thousands::NUMERIC(22, 0) * 1000) AS liab_usd,
    (eq_thousands::NUMERIC(22, 0) * 1000) AS eq_usd,
    (eqtot_thousands::NUMERIC(22, 0) * 1000) AS eqtot_usd,
    (dep_thousands::NUMERIC(22, 0) * 1000) AS dep_usd,
    (depdom_thousands::NUMERIC(22, 0) * 1000) AS depdom_usd,
    (depfor_thousands::NUMERIC(22, 0) * 1000) AS depfor_usd,
    (depins_thousands::NUMERIC(22, 0) * 1000) AS depins_usd,
    (coredep_thousands::NUMERIC(22, 0) * 1000) AS coredep_usd,
    (lnlsnet_thousands::NUMERIC(22, 0) * 1000) AS lnlsnet_usd,
    (securities_thousands::NUMERIC(22, 0) * 1000) AS securities_usd,
    (cash_balances_thousands::NUMERIC(22, 0) * 1000) AS cash_balances_usd,

    -- Native YTD income statement values ($000s) & scaled USD ($)
    netinc_ytd_thousands,
    (netinc_ytd_thousands::NUMERIC(22, 0) * 1000) AS netinc_ytd_usd,
    intinc_ytd_thousands,
    (intinc_ytd_thousands::NUMERIC(22, 0) * 1000) AS intinc_ytd_usd,
    eintexp_ytd_thousands,
    (eintexp_ytd_thousands::NUMERIC(22, 0) * 1000) AS eintexp_ytd_usd,
    nim_ytd_thousands,
    (nim_ytd_thousands::NUMERIC(22, 0) * 1000) AS nim_ytd_usd,
    nonii_ytd_thousands,
    (nonii_ytd_thousands::NUMERIC(22, 0) * 1000) AS nonii_ytd_usd,
    nonix_ytd_thousands,
    (nonix_ytd_thousands::NUMERIC(22, 0) * 1000) AS nonix_ytd_usd,
    credit_loss_prov_ytd_thousands,
    (credit_loss_prov_ytd_thousands::NUMERIC(22, 0) * 1000) AS credit_loss_prov_ytd_usd,

    -- Standalone quarterly income flows ($000s & $): derived ONLY when Q1 or prior quarter (rep_quarter - 1) exists
    CASE
        WHEN rep_quarter = 1 THEN netinc_ytd_thousands
        WHEN prev_quarter_in_year = rep_quarter - 1
             AND netinc_ytd_thousands IS NOT NULL
             AND prev_netinc_ytd_thousands IS NOT NULL
        THEN netinc_ytd_thousands - prev_netinc_ytd_thousands
        ELSE NULL
    END AS netinc_qtr_thousands,
    CASE
        WHEN rep_quarter = 1 THEN (netinc_ytd_thousands::NUMERIC(22, 0) * 1000)
        WHEN prev_quarter_in_year = rep_quarter - 1
             AND netinc_ytd_thousands IS NOT NULL
             AND prev_netinc_ytd_thousands IS NOT NULL
        THEN ((netinc_ytd_thousands - prev_netinc_ytd_thousands)::NUMERIC(22, 0) * 1000)
        ELSE NULL
    END AS netinc_qtr_usd,

    CASE
        WHEN rep_quarter = 1 THEN intinc_ytd_thousands
        WHEN prev_quarter_in_year = rep_quarter - 1
             AND intinc_ytd_thousands IS NOT NULL
             AND prev_intinc_ytd_thousands IS NOT NULL
        THEN intinc_ytd_thousands - prev_intinc_ytd_thousands
        ELSE NULL
    END AS intinc_qtr_thousands,
    CASE
        WHEN rep_quarter = 1 THEN (intinc_ytd_thousands::NUMERIC(22, 0) * 1000)
        WHEN prev_quarter_in_year = rep_quarter - 1
             AND intinc_ytd_thousands IS NOT NULL
             AND prev_intinc_ytd_thousands IS NOT NULL
        THEN ((intinc_ytd_thousands - prev_intinc_ytd_thousands)::NUMERIC(22, 0) * 1000)
        ELSE NULL
    END AS intinc_qtr_usd,

    CASE
        WHEN rep_quarter = 1 THEN eintexp_ytd_thousands
        WHEN prev_quarter_in_year = rep_quarter - 1
             AND eintexp_ytd_thousands IS NOT NULL
             AND prev_eintexp_ytd_thousands IS NOT NULL
        THEN eintexp_ytd_thousands - prev_eintexp_ytd_thousands
        ELSE NULL
    END AS eintexp_qtr_thousands,
    CASE
        WHEN rep_quarter = 1 THEN (eintexp_ytd_thousands::NUMERIC(22, 0) * 1000)
        WHEN prev_quarter_in_year = rep_quarter - 1
             AND eintexp_ytd_thousands IS NOT NULL
             AND prev_eintexp_ytd_thousands IS NOT NULL
        THEN ((eintexp_ytd_thousands - prev_eintexp_ytd_thousands)::NUMERIC(22, 0) * 1000)
        ELSE NULL
    END AS eintexp_qtr_usd,

    -- Regulatory & profitability ratios (%)
    roa_pct,
    roaptx_pct,
    roe_pct,
    nim_pct,
    cet1_ratio_pct,
    total_rbc_ratio_pct,
    tier1_leverage_ratio_pct,
    full_time_employees,
    domestic_offices,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin,
    batch_id,
    cleaned_at
FROM with_prior_ytd
