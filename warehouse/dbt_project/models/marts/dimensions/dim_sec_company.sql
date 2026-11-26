{{ config(tags=['sec_edgar', 'public_data']) }}

SELECT
    MD5(cik) AS company_key,
    cik,
    entity_name,
    primary_ticker,
    primary_exchange,
    tickers,
    exchanges,
    entity_type,
    sic,
    sic_description,
    is_bank_or_financial,
    CASE
        WHEN is_bank_or_financial THEN 'FINANCIAL_INSTITUTION'
        WHEN sic LIKE '35%' OR sic LIKE '36%' OR sic LIKE '73%' THEN 'TECHNOLOGY'
        WHEN sic LIKE '28%' OR sic LIKE '38%' OR sic LIKE '80%' THEN 'HEALTHCARE'
        WHEN sic LIKE '52%' OR sic LIKE '53%' OR sic LIKE '54%' OR sic LIKE '59%' THEN 'RETAIL_CONSUMER'
        ELSE 'INDUSTRIAL_CORPORATE'
    END AS sector_classification,
    fiscal_year_end,
    state_of_incorporation,
    filer_category,
    latest_filing_date,
    latest_accession_number,
    'REAL_PUBLIC'::VARCHAR(24) AS data_origin,
    batch_id,
    cleaned_at
FROM {{ ref('stg_sec_companies') }}
