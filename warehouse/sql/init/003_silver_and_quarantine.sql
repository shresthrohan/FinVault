-- FinVault Phase 3: Quarantine Issues, Quality Metrics, and Standardized Silver Tables

CREATE TABLE IF NOT EXISTS quarantine.validation_issues (
    issue_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_name VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT,
    source_row_number INTEGER NOT NULL,
    source_record_id TEXT,
    raw_record JSONB NOT NULL,
    failed_rule_code VARCHAR(64) NOT NULL,
    failed_rule_name VARCHAR(128) NOT NULL,
    quality_dimension VARCHAR(32) NOT NULL,
    explanation TEXT NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('ERROR', 'WARNING', 'INFO')),
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    review_status VARCHAR(24) NOT NULL DEFAULT 'OPEN' CHECK (
        review_status IN ('OPEN', 'REVIEWED', 'RESOLVED', 'IGNORED')
    ),
    reviewed_at TIMESTAMPTZ,
    review_note TEXT,
    UNIQUE (batch_id, source_name, source_row_number, failed_rule_code)
);

CREATE INDEX IF NOT EXISTS idx_quarantine_source_status
    ON quarantine.validation_issues (source_name, severity, review_status);

CREATE INDEX IF NOT EXISTS idx_quarantine_batch_id
    ON quarantine.validation_issues (batch_id);

CREATE INDEX IF NOT EXISTS idx_quarantine_rule_code
    ON quarantine.validation_issues (failed_rule_code);

CREATE TABLE IF NOT EXISTS meta.quality_run_metrics (
    metric_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL UNIQUE REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_name VARCHAR(64) NOT NULL,
    rows_received INTEGER NOT NULL,
    rows_accepted INTEGER NOT NULL,
    rows_rejected INTEGER NOT NULL,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    null_failure_count INTEGER NOT NULL DEFAULT 0,
    invalid_format_count INTEGER NOT NULL DEFAULT 0,
    invalid_domain_or_range_count INTEGER NOT NULL DEFAULT 0,
    referential_failure_count INTEGER NOT NULL DEFAULT 0,
    late_arrival_count INTEGER NOT NULL DEFAULT 0,
    quality_score_pct NUMERIC(6, 2) NOT NULL,
    score_formula TEXT NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Silver Layer: cleaned, typed, deduplicated, referentially validated records

CREATE TABLE IF NOT EXISTS silver.customers (
    silver_customer_id BIGSERIAL PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    customer_name TEXT NOT NULL,
    email TEXT,
    location TEXT NOT NULL,
    customer_segment VARCHAR(32) NOT NULL,
    customer_creation_date DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    is_late_arrival BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (customer_id, updated_at)
);

CREATE INDEX IF NOT EXISTS idx_silver_customers_id_updated
    ON silver.customers (customer_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS silver.accounts (
    account_id VARCHAR(32) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    account_type VARCHAR(32) NOT NULL,
    account_status VARCHAR(32) NOT NULL,
    opening_date DATE NOT NULL,
    currency VARCHAR(8) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_accounts_customer_id
    ON silver.accounts (customer_id);

CREATE TABLE IF NOT EXISTS silver.transactions (
    transaction_id VARCHAR(40) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    account_id VARCHAR(32) NOT NULL REFERENCES silver.accounts(account_id),
    transaction_timestamp TIMESTAMPTZ NOT NULL,
    amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    currency VARCHAR(8) NOT NULL,
    transaction_category VARCHAR(40) NOT NULL,
    payment_method VARCHAR(40) NOT NULL,
    transaction_status VARCHAR(24) NOT NULL,
    merchant_ref TEXT,
    is_late_arrival BOOLEAN NOT NULL DEFAULT FALSE,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_transactions_ts
    ON silver.transactions (transaction_timestamp);
CREATE INDEX IF NOT EXISTS idx_silver_transactions_customer_id
    ON silver.transactions (customer_id);
CREATE INDEX IF NOT EXISTS idx_silver_transactions_account_id
    ON silver.transactions (account_id);
CREATE INDEX IF NOT EXISTS idx_silver_transactions_status_currency
    ON silver.transactions (transaction_status, currency);
CREATE INDEX IF NOT EXISTS idx_silver_transactions_cleaned_at
    ON silver.transactions (cleaned_at);

CREATE TABLE IF NOT EXISTS silver.loans (
    loan_id VARCHAR(32) PRIMARY KEY,
    customer_id VARCHAR(32) NOT NULL,
    principal_amount NUMERIC(18, 2) NOT NULL CHECK (principal_amount > 0),
    outstanding_amount NUMERIC(18, 2) NOT NULL CHECK (
        outstanding_amount >= 0 AND outstanding_amount <= principal_amount
    ),
    interest_rate NUMERIC(6, 2) NOT NULL CHECK (
        interest_rate >= 0 AND interest_rate <= 50
    ),
    loan_status VARCHAR(32) NOT NULL,
    disbursement_date DATE NOT NULL,
    maturity_date DATE,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_loans_customer_id
    ON silver.loans (customer_id);

CREATE TABLE IF NOT EXISTS silver.account_snapshots (
    account_id VARCHAR(32) NOT NULL REFERENCES silver.accounts(account_id),
    snapshot_date DATE NOT NULL,
    account_balance NUMERIC(18, 2) NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    bronze_row_id BIGINT NOT NULL,
    cleaned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, snapshot_date)
);

CREATE INDEX IF NOT EXISTS idx_silver_account_snapshots_date
    ON silver.account_snapshots (snapshot_date);
CREATE INDEX IF NOT EXISTS idx_silver_account_snapshots_cleaned_at
    ON silver.account_snapshots (cleaned_at);
