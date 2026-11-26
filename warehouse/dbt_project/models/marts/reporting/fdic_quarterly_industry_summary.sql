{{
    config(
        materialized='table',
        tags=['fdic', 'public_data']
    )
}}

SELECT
    MD5(
        f.repdte::TEXT || '|' || COALESCE(f.bank_class, 'UNKNOWN') || '|' || COALESCE(f.state_code, 'NA')
    ) AS industry_summary_key,
    f.repdte,
    f.rep_year,
    f.rep_quarter,
    COALESCE(f.bank_class, 'UNKNOWN') AS bank_class,
    COALESCE(f.state_code, 'NA') AS state_code,
    COUNT(DISTINCT f.cert)::INTEGER AS reporting_institutions_count,
    COUNT(DISTINCT f.cert) FILTER (WHERE f.is_active)::INTEGER AS active_institutions_count,

    -- Aggregate balance sheet totals in native thousands ($000s) and scaled full USD ($)
    SUM(f.asset_thousands)::BIGINT AS total_assets_thousands,
    SUM(f.asset_usd)::NUMERIC(24, 0) AS total_assets_usd,
    SUM(f.dep_thousands)::BIGINT AS total_deposits_thousands,
    SUM(f.dep_usd)::NUMERIC(24, 0) AS total_deposits_usd,
    SUM(f.liab_thousands)::BIGINT AS total_liabilities_thousands,
    SUM(f.liab_usd)::NUMERIC(24, 0) AS total_liabilities_usd,
    SUM(f.eq_thousands)::BIGINT AS total_bank_equity_eq_thousands,
    SUM(f.eq_usd)::NUMERIC(24, 0) AS total_bank_equity_eq_usd,
    SUM(f.eqtot_thousands)::BIGINT AS total_equity_eqtot_thousands,
    SUM(f.eqtot_usd)::NUMERIC(24, 0) AS total_equity_eqtot_usd,
    SUM(f.lnlsnet_thousands)::BIGINT AS total_net_loans_thousands,
    SUM(f.lnlsnet_usd)::NUMERIC(24, 0) AS total_net_loans_usd,

    -- Aggregate YTD and standalone quarterly net income ($000s & $), plus count of banks with derived quarterly income
    SUM(f.netinc_ytd_thousands)::BIGINT AS total_netinc_ytd_thousands,
    SUM(f.netinc_ytd_usd)::NUMERIC(24, 0) AS total_netinc_ytd_usd,
    SUM(f.netinc_qtr_thousands)::BIGINT AS total_netinc_qtr_thousands,
    SUM(f.netinc_qtr_usd)::NUMERIC(24, 0) AS total_netinc_qtr_usd,
    COUNT(f.netinc_qtr_thousands)::INTEGER AS institutions_with_derived_qtr_income,

    -- Weighted and simple average ratios (%)
    ROUND(AVG(f.roa_pct), 4) AS avg_roa_pct,
    ROUND(AVG(f.roe_pct), 4) AS avg_roe_pct,
    ROUND(AVG(f.nim_pct), 4) AS avg_nim_pct,
    ROUND(AVG(f.cet1_ratio_pct), 4) AS avg_cet1_ratio_pct,
    ROUND(AVG(f.tier1_leverage_ratio_pct), 4) AS avg_tier1_leverage_ratio_pct,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin
FROM {{ ref('fact_fdic_bank_financials') }} f
GROUP BY
    f.repdte,
    f.rep_year,
    f.rep_quarter,
    COALESCE(f.bank_class, 'UNKNOWN'),
    COALESCE(f.state_code, 'NA')
