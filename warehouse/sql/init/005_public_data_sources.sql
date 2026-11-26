-- FinVault Public Data Sources Migration (SEC EDGAR, FDIC BankFind, CFPB CCDB)
-- Idempotent DDL safe for both fresh container initialization and live warehouse upgrades.

-- 1. Source Registry (Data Origin, Cadence, Licensing, Medallion Mapping & Freshness)

CREATE TABLE IF NOT EXISTS meta.source_registry (
    source_name VARCHAR(64) PRIMARY KEY,
    display_name VARCHAR(128) NOT NULL,
    provider VARCHAR(128) NOT NULL,
    data_origin VARCHAR(24) NOT NULL CHECK (data_origin IN ('REAL_PUBLIC', 'SYNTHETIC_DEMO')),
    source_type VARCHAR(16) NOT NULL CHECK (source_type IN ('CSV', 'PUBLIC_API')),
    refresh_cadence VARCHAR(128) NOT NULL,
    license_summary TEXT NOT NULL,
    bronze_table VARCHAR(128) NOT NULL,
    silver_table VARCHAR(128) NOT NULL,
    gold_model VARCHAR(128) NOT NULL,
    explorer_supported BOOLEAN NOT NULL DEFAULT FALSE,
    last_successful_batch_id VARCHAR(64),
    last_successful_ingested_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_source_registry_origin
    ON meta.source_registry (data_origin, source_name);

-- 2. Extend Existing Metadata Tables with Data Origin, Granular Upsert Counts, and Watermark Cursors

ALTER TABLE meta.ingestion_batches
    ADD COLUMN IF NOT EXISTS data_origin VARCHAR(24) NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    ADD COLUMN IF NOT EXISTS source_endpoint TEXT,
    ADD COLUMN IF NOT EXISTS rows_fetched INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rows_inserted INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rows_updated INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rows_unchanged INTEGER NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'chk_ingestion_batches_data_origin'
    ) THEN
        ALTER TABLE meta.ingestion_batches
            ADD CONSTRAINT chk_ingestion_batches_data_origin
            CHECK (data_origin IN ('REAL_PUBLIC', 'SYNTHETIC_DEMO'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_ingestion_batches_origin_started_at
    ON meta.ingestion_batches (data_origin, started_at DESC);

ALTER TABLE meta.quality_run_metrics
    ADD COLUMN IF NOT EXISTS rows_inserted INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rows_updated INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rows_unchanged INTEGER NOT NULL DEFAULT 0;

ALTER TABLE meta.pipeline_runs
    ADD COLUMN IF NOT EXISTS data_origin VARCHAR(24) NOT NULL DEFAULT 'SYNTHETIC_DEMO',
    ADD COLUMN IF NOT EXISTS rows_inserted INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rows_updated INTEGER NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'chk_pipeline_runs_data_origin'
    ) THEN
        ALTER TABLE meta.pipeline_runs
            ADD CONSTRAINT chk_pipeline_runs_data_origin
            CHECK (data_origin IN ('REAL_PUBLIC', 'SYNTHETIC_DEMO'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_origin_started_at
    ON meta.pipeline_runs (data_origin, started_at DESC);

ALTER TABLE meta.source_watermarks
    ADD COLUMN IF NOT EXISTS watermark_cursor TEXT;

-- Seed all 5 Synthetic Demo sources and all 5 Real Public API sources idempotently.
INSERT INTO meta.source_registry (
    source_name, display_name, provider, data_origin, source_type,
    refresh_cadence, license_summary, bronze_table, silver_table, gold_model,
    explorer_supported, updated_at
)
VALUES
    (
        'customers',
        'Synthetic Customers',
        'FinVault Synthetic Generator',
        'SYNTHETIC_DEMO',
        'CSV',
        'On-demand batch / incremental CSV',
        'Internal deterministic synthetic dataset (non-real demo data)',
        'bronze.customers',
        'silver.customers',
        'gold.dim_customer',
        TRUE,
        NOW()
    ),
    (
        'accounts',
        'Synthetic Accounts',
        'FinVault Synthetic Generator',
        'SYNTHETIC_DEMO',
        'CSV',
        'On-demand batch / incremental CSV',
        'Internal deterministic synthetic dataset (non-real demo data)',
        'bronze.accounts',
        'silver.accounts',
        'gold.dim_account',
        TRUE,
        NOW()
    ),
    (
        'transactions',
        'Synthetic Ledger Transactions',
        'FinVault Synthetic Generator',
        'SYNTHETIC_DEMO',
        'CSV',
        'On-demand batch / incremental CSV',
        'Internal deterministic synthetic dataset (non-real demo data)',
        'bronze.transactions',
        'silver.transactions',
        'gold.fact_transactions',
        TRUE,
        NOW()
    ),
    (
        'loans',
        'Synthetic Loan Portfolio',
        'FinVault Synthetic Generator',
        'SYNTHETIC_DEMO',
        'CSV',
        'On-demand batch / incremental CSV',
        'Internal deterministic synthetic dataset (non-real demo data)',
        'bronze.loans',
        'silver.loans',
        'gold.fact_loans',
        TRUE,
        NOW()
    ),
    (
        'account_snapshots',
        'Synthetic Account Snapshots',
        'FinVault Synthetic Generator',
        'SYNTHETIC_DEMO',
        'CSV',
        'On-demand batch / incremental CSV',
        'Internal deterministic synthetic dataset (non-real demo data)',
        'bronze.account_snapshots',
        'silver.account_snapshots',
        'gold.fact_account_snapshots',
        FALSE,
        NOW()
    ),
    (
        'sec_submissions',
        'SEC EDGAR Company Submissions',
        'U.S. Securities and Exchange Commission (EDGAR)',
        'REAL_PUBLIC',
        'PUBLIC_API',
        'Near real-time on EDGAR filing acceptance',
        'U.S. Government Public Domain (17 U.S.C. 105; SEC Fair Access)',
        'bronze.sec_submissions',
        'silver.sec_companies',
        'gold.dim_sec_company',
        FALSE,
        NOW()
    ),
    (
        'sec_companyfacts',
        'SEC EDGAR XBRL Company Facts',
        'U.S. Securities and Exchange Commission (EDGAR)',
        'REAL_PUBLIC',
        'PUBLIC_API',
        'Quarterly / Annual 10-Q & 10-K filings (near real-time EDGAR feed)',
        'U.S. Government Public Domain (17 U.S.C. 105; SEC Fair Access)',
        'bronze.sec_companyfacts',
        'silver.sec_company_facts',
        'gold.fact_sec_filing_observations',
        TRUE,
        NOW()
    ),
    (
        'fdic_institutions',
        'FDIC Insured Institutions Directory',
        'Federal Deposit Insurance Corporation (BankFind Suite)',
        'REAL_PUBLIC',
        'PUBLIC_API',
        'Weekly / near-daily charter & status updates',
        'U.S. Government Public Domain (17 U.S.C. 105; FDIC Open Data)',
        'bronze.fdic_institutions',
        'silver.fdic_institutions',
        'gold.dim_fdic_institution',
        FALSE,
        NOW()
    ),
    (
        'fdic_financials',
        'FDIC Quarterly Bank Call Report Financials',
        'Federal Deposit Insurance Corporation (BankFind Suite)',
        'REAL_PUBLIC',
        'PUBLIC_API',
        'Quarterly FFIEC Call Reports (+ restatement rebuilds)',
        'U.S. Government Public Domain (17 U.S.C. 105; FDIC Open Data)',
        'bronze.fdic_financials',
        'silver.fdic_financials',
        'gold.fact_fdic_bank_financials',
        TRUE,
        NOW()
    ),
    (
        'cfpb_complaints',
        'CFPB Consumer Financial Complaints',
        'Consumer Financial Protection Bureau (CCDB)',
        'REAL_PUBLIC',
        'PUBLIC_API',
        'Daily public complaint publication & status updates',
        'CC0 1.0 Public Domain Dedication (U.S. Government Work)',
        'bronze.cfpb_complaints',
        'silver.cfpb_complaints',
        'gold.fact_cfpb_complaints',
        TRUE,
        NOW()
    )
ON CONFLICT (source_name) DO UPDATE SET
    display_name = EXCLUDED.display_name,
    provider = EXCLUDED.provider,
    data_origin = EXCLUDED.data_origin,
    source_type = EXCLUDED.source_type,
    refresh_cadence = EXCLUDED.refresh_cadence,
    license_summary = EXCLUDED.license_summary,
    bronze_table = EXCLUDED.bronze_table,
    silver_table = EXCLUDED.silver_table,
    gold_model = EXCLUDED.gold_model,
    explorer_supported = EXCLUDED.explorer_supported,
    updated_at = NOW();

-- Clear stale batch pointers if ingestion_batches was truncated, then backfill from completed batches.
UPDATE meta.source_registry sr
SET last_successful_batch_id = NULL,
    last_successful_ingested_at = NULL,
    updated_at = NOW()
WHERE sr.last_successful_batch_id IS NOT NULL
  AND NOT EXISTS (
      SELECT 1
      FROM meta.ingestion_batches ib
      WHERE ib.batch_id = sr.last_successful_batch_id
        AND ib.status IN ('SUCCEEDED', 'PARTIALLY_SUCCEEDED')
  );

WITH latest_completed AS (
    SELECT DISTINCT ON (source_name)
        source_name,
        batch_id,
        COALESCE(completed_at, started_at) AS ingested_at
    FROM meta.ingestion_batches
    WHERE status IN ('SUCCEEDED', 'PARTIALLY_SUCCEEDED')
    ORDER BY source_name, COALESCE(completed_at, started_at) DESC, started_at DESC
)
UPDATE meta.source_registry sr
SET last_successful_batch_id = lc.batch_id,
    last_successful_ingested_at = lc.ingested_at,
    updated_at = NOW()
FROM latest_completed lc
WHERE sr.source_name = lc.source_name
  AND (sr.last_successful_batch_id IS NULL OR sr.last_successful_ingested_at IS NULL);

-- 3. Bronze Layer: Immutable Raw Public API Payloads & Raw Text Fields

CREATE TABLE IF NOT EXISTS bronze.sec_submissions (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cik TEXT,
    entity_name TEXT,
    entity_type TEXT,
    sic TEXT,
    sic_description TEXT,
    tickers_json TEXT,
    exchanges_json TEXT,
    fiscal_year_end TEXT,
    state_of_incorporation TEXT,
    filer_category TEXT,
    latest_filing_date TEXT,
    latest_accession_number TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_sec_submissions_batch_id
    ON bronze.sec_submissions (batch_id);

CREATE TABLE IF NOT EXISTS bronze.sec_companyfacts (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cik TEXT,
    entity_name TEXT,
    taxonomy TEXT,
    concept TEXT,
    concept_label TEXT,
    unit TEXT,
    start_date TEXT,
    end_date TEXT,
    val TEXT,
    accn TEXT,
    fy TEXT,
    fp TEXT,
    form TEXT,
    filed TEXT,
    frame TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_sec_companyfacts_batch_id
    ON bronze.sec_companyfacts (batch_id);

CREATE TABLE IF NOT EXISTS bronze.fdic_institutions (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cert TEXT,
    fed_rssd TEXT,
    name TEXT,
    city TEXT,
    stalp TEXT,
    stname TEXT,
    zip TEXT,
    active TEXT,
    bkclass TEXT,
    chrtagnt TEXT,
    regagnt TEXT,
    fdicregn TEXT,
    estymd TEXT,
    insdate TEXT,
    endefymd TEXT,
    dateupdt TEXT,
    repdte TEXT,
    risdate TEXT,
    lei TEXT,
    rssdhcr TEXT,
    namehcr TEXT,
    offdom TEXT,
    webaddr TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_fdic_institutions_batch_id
    ON bronze.fdic_institutions (batch_id);

CREATE TABLE IF NOT EXISTS bronze.fdic_financials (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    fdic_row_id TEXT,
    cert TEXT,
    rssdid TEXT,
    name TEXT,
    city TEXT,
    stalp TEXT,
    active TEXT,
    bkclass TEXT,
    callform TEXT,
    repdte TEXT,
    risdate TEXT,
    effdate TEXT,
    asset TEXT,
    liab TEXT,
    eq TEXT,
    eqtot TEXT,
    dep TEXT,
    depdom TEXT,
    depfor TEXT,
    depins TEXT,
    coredep TEXT,
    lnlsnet TEXT,
    sc TEXT,
    chbal TEXT,
    intinc TEXT,
    eintexp TEXT,
    nim TEXT,
    nonii TEXT,
    nonix TEXT,
    elnatr TEXT,
    netinc TEXT,
    roa TEXT,
    roaptx TEXT,
    roe TEXT,
    nimy TEXT,
    idt1cer TEXT,
    rbcrwaj TEXT,
    rbc1aaj TEXT,
    numemp TEXT,
    offdom TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_fdic_financials_batch_id
    ON bronze.fdic_financials (batch_id);

CREATE TABLE IF NOT EXISTS bronze.cfpb_complaints (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    complaint_id TEXT,
    date_received TEXT,
    date_sent_to_company TEXT,
    product TEXT,
    sub_product TEXT,
    issue TEXT,
    sub_issue TEXT,
    company TEXT,
    state TEXT,
    zip_code TEXT,
    tags TEXT,
    consumer_consent_provided TEXT,
    submitted_via TEXT,
    company_response TEXT,
    company_public_response TEXT,
    timely TEXT,
    consumer_disputed TEXT,
    complaint_what_happened TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_cfpb_complaints_batch_id
    ON bronze.cfpb_complaints (batch_id);

-- 4. Silver Layer: Standardized, Typed, Deduplicated Public Financial Tables

CREATE TABLE IF NOT EXISTS silver.sec_companies (
    cik CHAR(10) PRIMARY KEY,
    entity_name TEXT NOT NULL,
    primary_ticker VARCHAR(16),
    tickers JSONB NOT NULL DEFAULT '[]'::jsonb,
    primary_exchange VARCHAR(32),
    exchanges JSONB NOT NULL DEFAULT '[]'::jsonb,
    entity_type VARCHAR(32),
    sic VARCHAR(8),
    sic_description TEXT,
    is_bank_or_financial BOOLEAN NOT NULL DEFAULT FALSE,
    fiscal_year_end CHAR(4),
    state_of_incorporation VARCHAR(16),
    filer_category TEXT,
    latest_filing_date DATE,
    latest_accession_number VARCHAR(24),
    record_hash CHAR(64) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_sec_companies_ticker
    ON silver.sec_companies (primary_ticker);
CREATE INDEX IF NOT EXISTS idx_silver_sec_companies_sic
    ON silver.sec_companies (sic);

CREATE TABLE IF NOT EXISTS silver.sec_company_facts (
    fact_id CHAR(32) NOT NULL,
    cik CHAR(10) NOT NULL REFERENCES silver.sec_companies(cik),
    taxonomy VARCHAR(24) NOT NULL,
    concept VARCHAR(128) NOT NULL,
    concept_label TEXT,
    unit VARCHAR(16) NOT NULL,
    is_instant BOOLEAN NOT NULL,
    start_date DATE,
    period_start_date_key DATE NOT NULL,
    end_date DATE NOT NULL,
    period_days INTEGER,
    val_usd NUMERIC(22, 2) NOT NULL,
    accn VARCHAR(24) NOT NULL,
    fy SMALLINT,
    fp VARCHAR(8),
    form VARCHAR(16) NOT NULL,
    filed_date DATE NOT NULL,
    frame VARCHAR(24),
    record_hash CHAR(64) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)
);
CREATE INDEX IF NOT EXISTS idx_silver_sec_facts_cik_concept_end
    ON silver.sec_company_facts (cik, concept, end_date DESC);
CREATE INDEX IF NOT EXISTS idx_silver_sec_facts_filed_date
    ON silver.sec_company_facts (filed_date DESC);
CREATE INDEX IF NOT EXISTS idx_silver_sec_facts_cleaned_at
    ON silver.sec_company_facts (cleaned_at);

CREATE TABLE IF NOT EXISTS silver.fdic_institutions (
    cert INTEGER PRIMARY KEY,
    fed_rssd BIGINT,
    institution_name TEXT NOT NULL,
    city TEXT,
    state_code CHAR(2),
    state_name TEXT,
    zip_code VARCHAR(10),
    is_active BOOLEAN NOT NULL,
    bank_class VARCHAR(16),
    charter_agent VARCHAR(32),
    primary_regulator VARCHAR(32),
    fdic_region VARCHAR(64),
    established_date DATE,
    insured_date DATE,
    inactive_date DATE,
    lei VARCHAR(32),
    holding_company_rssd BIGINT,
    holding_company_name TEXT,
    domestic_offices INTEGER,
    website_url TEXT,
    source_updated_date DATE,
    latest_repdte DATE,
    record_hash CHAR(64) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_fdic_inst_state_active
    ON silver.fdic_institutions (state_code, is_active);
CREATE INDEX IF NOT EXISTS idx_silver_fdic_inst_fed_rssd
    ON silver.fdic_institutions (fed_rssd);

CREATE TABLE IF NOT EXISTS silver.fdic_financials (
    cert INTEGER NOT NULL,
    rssdid BIGINT,
    repdte DATE NOT NULL,
    risdate DATE,
    institution_name TEXT NOT NULL,
    city TEXT,
    state_code CHAR(2),
    is_active BOOLEAN NOT NULL,
    bank_class VARCHAR(16),
    call_form VARCHAR(16),
    asset_thousands BIGINT NOT NULL CHECK (asset_thousands >= 0),
    liab_thousands BIGINT,
    eq_thousands BIGINT,
    eqtot_thousands BIGINT,
    dep_thousands BIGINT CHECK (dep_thousands IS NULL OR dep_thousands >= 0),
    depdom_thousands BIGINT,
    depfor_thousands BIGINT,
    depins_thousands BIGINT,
    coredep_thousands BIGINT,
    lnlsnet_thousands BIGINT,
    securities_thousands BIGINT,
    cash_balances_thousands BIGINT,
    netinc_ytd_thousands BIGINT,
    intinc_ytd_thousands BIGINT,
    eintexp_ytd_thousands BIGINT,
    nim_ytd_thousands BIGINT,
    nonii_ytd_thousands BIGINT,
    nonix_ytd_thousands BIGINT,
    credit_loss_prov_ytd_thousands BIGINT,
    roa_pct NUMERIC(10, 4),
    roaptx_pct NUMERIC(10, 4),
    roe_pct NUMERIC(10, 4),
    nim_pct NUMERIC(10, 4),
    cet1_ratio_pct NUMERIC(10, 4),
    total_rbc_ratio_pct NUMERIC(10, 4),
    tier1_leverage_ratio_pct NUMERIC(10, 4),
    full_time_employees INTEGER,
    domestic_offices INTEGER,
    record_hash CHAR(64) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cert, repdte)
);
CREATE INDEX IF NOT EXISTS idx_silver_fdic_fin_repdte
    ON silver.fdic_financials (repdte DESC);
CREATE INDEX IF NOT EXISTS idx_silver_fdic_fin_state_repdte
    ON silver.fdic_financials (state_code, repdte DESC);
CREATE INDEX IF NOT EXISTS idx_silver_fdic_fin_cleaned_at
    ON silver.fdic_financials (cleaned_at);

CREATE TABLE IF NOT EXISTS silver.cfpb_complaints (
    complaint_id VARCHAR(64) PRIMARY KEY CHECK (BTRIM(complaint_id) <> ''),
    date_received TIMESTAMPTZ NOT NULL,
    received_date DATE NOT NULL,
    date_sent_to_company TIMESTAMPTZ,
    product TEXT NOT NULL,
    sub_product TEXT,
    issue TEXT NOT NULL,
    sub_issue TEXT,
    company TEXT NOT NULL,
    state VARCHAR(16),
    zip_code VARCHAR(16),
    tags TEXT,
    consumer_consent_provided VARCHAR(64),
    submitted_via TEXT,
    company_response TEXT,
    company_public_response TEXT,
    timely VARCHAR(16),
    is_timely BOOLEAN,
    consumer_disputed VARCHAR(16),
    complaint_what_happened TEXT,
    is_late_arrival BOOLEAN NOT NULL DEFAULT FALSE,
    record_hash CHAR(64) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_cfpb_received_date
    ON silver.cfpb_complaints (received_date DESC);
CREATE INDEX IF NOT EXISTS idx_silver_cfpb_company
    ON silver.cfpb_complaints (company);
CREATE INDEX IF NOT EXISTS idx_silver_cfpb_product
    ON silver.cfpb_complaints (product);
CREATE INDEX IF NOT EXISTS idx_silver_cfpb_cleaned_at
    ON silver.cfpb_complaints (cleaned_at);
