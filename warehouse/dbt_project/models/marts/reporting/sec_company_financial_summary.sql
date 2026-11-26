{{
    config(
        materialized='table',
        tags=['sec_edgar', 'public_data']
    )
}}

WITH canonical AS (
    SELECT *
    FROM {{ ref('fact_sec_canonical_period_facts') }}
    WHERE unit = 'USD'
),
duration_facts AS (
    SELECT
        cik,
        end_date AS period_end_date,
        CASE
            WHEN period_days BETWEEN 340 AND 380 THEN 'ANNUAL'
            WHEN period_days BETWEEN 75 AND 110 THEN 'QUARTERLY'
            ELSE NULL
        END AS period_type,
        concept,
        val_usd,
        selected_accn,
        selected_filed_date,
        selected_form,
        selected_fp,
        selected_frame,
        has_restatement_or_comparative,
        cleaned_at,
        ROW_NUMBER() OVER (
            PARTITION BY
                cik,
                end_date,
                CASE
                    WHEN period_days BETWEEN 340 AND 380 THEN 'ANNUAL'
                    WHEN period_days BETWEEN 75 AND 110 THEN 'QUARTERLY'
                    ELSE NULL
                END,
                concept
            ORDER BY selected_filed_date DESC, selected_accn DESC, period_days DESC
        ) AS rn
    FROM canonical
    WHERE NOT is_instant
      AND period_days IS NOT NULL
      AND (period_days BETWEEN 340 AND 380 OR period_days BETWEEN 75 AND 110)
),
duration_dedup AS (
    SELECT *
    FROM duration_facts
    WHERE rn = 1
      AND period_type IS NOT NULL
),
duration_pivoted AS (
    SELECT
        cik,
        period_type,
        period_end_date,
        MAX(val_usd) FILTER (WHERE concept = 'Revenues') AS rev_revenues,
        MAX(val_usd) FILTER (WHERE concept = 'RevenuesNetOfInterestExpense') AS rev_net_interest,
        MAX(val_usd) FILTER (WHERE concept = 'RevenueFromContractWithCustomerExcludingAssessedTax') AS rev_contract_excl_tax,
        MAX(val_usd) FILTER (WHERE concept = 'RevenueFromContractWithCustomerIncludingAssessedTax') AS rev_contract_incl_tax,
        MAX(val_usd) FILTER (WHERE concept = 'SalesRevenueNet') AS rev_sales_net,
        MAX(val_usd) FILTER (WHERE concept = 'OperatingIncomeLoss') AS operating_income_usd,
        MAX(val_usd) FILTER (WHERE concept = 'NoninterestExpense') AS noninterest_expense_usd,
        MAX(val_usd) FILTER (WHERE concept = 'OperatingExpenses') AS operating_expenses_usd,
        MAX(val_usd) FILTER (WHERE concept = 'CostOfGoodsAndServicesSold') AS cost_of_goods_sold_usd,
        MAX(val_usd) FILTER (WHERE concept = 'ResearchAndDevelopmentExpense') AS research_and_development_usd,
        MAX(val_usd) FILTER (WHERE concept = 'SellingGeneralAndAdministrativeExpense') AS sga_expense_usd,
        COALESCE(
            MAX(val_usd) FILTER (
                WHERE concept = 'IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest'
            ),
            MAX(val_usd) FILTER (
                WHERE concept = 'IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments'
            )
        ) AS pretax_income_usd,
        MAX(val_usd) FILTER (WHERE concept = 'IncomeTaxExpenseBenefit') AS income_tax_expense_usd,
        COALESCE(
            MAX(val_usd) FILTER (WHERE concept = 'NetIncomeLoss'),
            MAX(val_usd) FILTER (WHERE concept = 'ProfitLoss')
        ) AS net_income_usd,
        MAX(val_usd) FILTER (WHERE concept = 'NetCashProvidedByUsedInOperatingActivities') AS operating_cash_flow_usd,
        MAX(val_usd) FILTER (WHERE concept = 'NetCashProvidedByUsedInInvestingActivities') AS investing_cash_flow_usd,
        MAX(val_usd) FILTER (WHERE concept = 'NetCashProvidedByUsedInFinancingActivities') AS financing_cash_flow_usd,
        MAX(val_usd) FILTER (WHERE concept = 'PaymentsToAcquirePropertyPlantAndEquipment') AS capex_usd,
        MAX(selected_accn) AS dur_latest_accn,
        MAX(selected_filed_date) AS dur_latest_filed_date,
        MAX(selected_form) AS dur_latest_form,
        MAX(selected_fp) AS dur_latest_fp,
        BOOL_OR(has_restatement_or_comparative) AS dur_has_restatement,
        MAX(cleaned_at) AS dur_cleaned_at
    FROM duration_dedup
    GROUP BY cik, period_type, period_end_date
),
instant_facts AS (
    SELECT
        cik,
        end_date AS period_end_date,
        concept,
        val_usd,
        selected_accn,
        selected_filed_date,
        selected_form,
        has_restatement_or_comparative,
        cleaned_at,
        ROW_NUMBER() OVER (
            PARTITION BY cik, end_date, concept
            ORDER BY selected_filed_date DESC, selected_accn DESC
        ) AS rn
    FROM canonical
    WHERE is_instant
),
instant_pivoted AS (
    SELECT
        cik,
        period_end_date,
        MAX(val_usd) FILTER (WHERE concept = 'Assets') AS total_assets_usd,
        MAX(val_usd) FILTER (WHERE concept = 'AssetsCurrent') AS current_assets_usd,
        MAX(val_usd) FILTER (WHERE concept = 'CashAndCashEquivalentsAtCarryingValue') AS cash_and_equivalents_usd,
        MAX(val_usd) FILTER (WHERE concept = 'Liabilities') AS total_liabilities_usd,
        MAX(val_usd) FILTER (WHERE concept = 'LiabilitiesCurrent') AS current_liabilities_usd,
        MAX(val_usd) FILTER (WHERE concept = 'LiabilitiesAndStockholdersEquity') AS liabilities_and_equity_usd,
        COALESCE(
            MAX(val_usd) FILTER (WHERE concept = 'StockholdersEquity'),
            MAX(val_usd) FILTER (
                WHERE concept = 'StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest'
            )
        ) AS stockholders_equity_usd,
        MAX(val_usd) FILTER (WHERE concept = 'RetainedEarningsAccumulatedDeficit') AS retained_earnings_usd,
        MAX(selected_accn) AS inst_latest_accn,
        MAX(selected_filed_date) AS inst_latest_filed_date,
        MAX(selected_form) AS inst_latest_form,
        BOOL_OR(has_restatement_or_comparative) AS inst_has_restatement,
        MAX(cleaned_at) AS inst_cleaned_at
    FROM instant_facts
    WHERE rn = 1
    GROUP BY cik, period_end_date
),
all_company_periods AS (
    SELECT
        d.cik,
        d.period_type,
        d.period_end_date
    FROM duration_pivoted d
    UNION
    SELECT
        i.cik,
        'INSTANT_ONLY'::TEXT AS period_type,
        i.period_end_date
    FROM instant_pivoted i
    WHERE NOT EXISTS (
        SELECT 1
        FROM duration_pivoted d2
        WHERE d2.cik = i.cik
          AND d2.period_end_date = i.period_end_date
    )
)
SELECT
    MD5(p.cik || '|' || p.period_type || '|' || p.period_end_date::TEXT) AS summary_key,
    c.company_key,
    p.cik,
    c.entity_name,
    c.primary_ticker,
    c.primary_exchange,
    c.sic,
    c.sic_description,
    c.is_bank_or_financial,
    c.sector_classification,
    p.period_type,
    p.period_end_date,
    EXTRACT(YEAR FROM p.period_end_date)::INTEGER AS calendar_year,
    EXTRACT(QUARTER FROM p.period_end_date)::INTEGER AS calendar_quarter,
    COALESCE(
        d.rev_revenues,
        d.rev_net_interest,
        d.rev_contract_excl_tax,
        d.rev_contract_incl_tax,
        d.rev_sales_net
    ) AS revenue_usd,
    CASE
        WHEN d.rev_revenues IS NOT NULL THEN 'Revenues'
        WHEN d.rev_net_interest IS NOT NULL THEN 'RevenuesNetOfInterestExpense'
        WHEN d.rev_contract_excl_tax IS NOT NULL THEN 'RevenueFromContractWithCustomerExcludingAssessedTax'
        WHEN d.rev_contract_incl_tax IS NOT NULL THEN 'RevenueFromContractWithCustomerIncludingAssessedTax'
        WHEN d.rev_sales_net IS NOT NULL THEN 'SalesRevenueNet'
        ELSE NULL
    END AS revenue_concept,
    d.operating_income_usd,
    d.noninterest_expense_usd,
    d.operating_expenses_usd,
    d.cost_of_goods_sold_usd,
    d.research_and_development_usd,
    d.sga_expense_usd,
    d.pretax_income_usd,
    d.income_tax_expense_usd,
    d.net_income_usd,
    i.total_assets_usd,
    i.current_assets_usd,
    i.cash_and_equivalents_usd,
    i.total_liabilities_usd,
    i.current_liabilities_usd,
    i.liabilities_and_equity_usd,
    i.stockholders_equity_usd,
    i.retained_earnings_usd,
    d.operating_cash_flow_usd,
    d.investing_cash_flow_usd,
    d.financing_cash_flow_usd,
    d.capex_usd,
    COALESCE(d.dur_latest_accn, i.inst_latest_accn) AS latest_accn,
    GREATEST(d.dur_latest_filed_date, i.inst_latest_filed_date) AS latest_filed_date,
    COALESCE(d.dur_latest_form, i.inst_latest_form) AS latest_form,
    d.dur_latest_fp AS fiscal_period,
    (COALESCE(d.dur_has_restatement, FALSE) OR COALESCE(i.inst_has_restatement, FALSE)) AS has_restatement_or_comparative,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin,
    GREATEST(d.dur_cleaned_at, i.inst_cleaned_at) AS cleaned_at
FROM all_company_periods p
INNER JOIN {{ ref('dim_sec_company') }} c
    ON p.cik = c.cik
LEFT JOIN duration_pivoted d
    ON p.cik = d.cik
   AND p.period_type = d.period_type
   AND p.period_end_date = d.period_end_date
LEFT JOIN instant_pivoted i
    ON p.cik = i.cik
   AND p.period_end_date = i.period_end_date
