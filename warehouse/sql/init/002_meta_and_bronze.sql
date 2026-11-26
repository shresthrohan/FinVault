-- FinVault Phase 2: Metadata Registry, FX Reference Table, Watermarks, and Bronze Layer

CREATE TABLE IF NOT EXISTS meta.fx_rates (
    currency VARCHAR(8) PRIMARY KEY,
    usd_rate NUMERIC(12, 6) NOT NULL CHECK (usd_rate > 0),
    rate_version VARCHAR(32) NOT NULL,
    effective_date DATE NOT NULL,
    rate_source_note TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS meta.ingestion_batches (
    batch_id VARCHAR(64) PRIMARY KEY,
    pipeline_run_id VARCHAR(64),
    source_name VARCHAR(64) NOT NULL,
    source_filename TEXT NOT NULL,
    source_checksum CHAR(64) NOT NULL,
    is_incremental BOOLEAN NOT NULL DEFAULT FALSE,
    watermark_from TIMESTAMPTZ,
    watermark_to TIMESTAMPTZ,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    rows_received INTEGER NOT NULL DEFAULT 0,
    rows_loaded INTEGER NOT NULL DEFAULT 0,
    rows_accepted INTEGER NOT NULL DEFAULT 0,
    rows_rejected INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    late_arrival_count INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL CHECK (
        status IN (
            'PENDING',
            'RUNNING',
            'SUCCEEDED',
            'PARTIALLY_SUCCEEDED',
            'FAILED',
            'DUPLICATE_SKIPPED'
        )
    ),
    error_summary TEXT
);

CREATE INDEX IF NOT EXISTS idx_ingestion_batches_source_checksum
    ON meta.ingestion_batches (source_name, source_checksum, status);

CREATE INDEX IF NOT EXISTS idx_ingestion_batches_started_at
    ON meta.ingestion_batches (started_at DESC);

CREATE TABLE IF NOT EXISTS meta.source_watermarks (
    source_name VARCHAR(64) PRIMARY KEY,
    watermark_column VARCHAR(64) NOT NULL,
    watermark_value TIMESTAMPTZ,
    lookback_days INTEGER NOT NULL DEFAULT 7,
    last_batch_id VARCHAR(64) REFERENCES meta.ingestion_batches(batch_id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Bronze Layer: raw source columns stored unchanged as TEXT with full batch & row lineage

CREATE TABLE IF NOT EXISTS bronze.customers (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    customer_id TEXT,
    customer_name TEXT,
    email TEXT,
    location TEXT,
    customer_segment TEXT,
    customer_creation_date TEXT,
    updated_at TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_customers_batch_id ON bronze.customers (batch_id);

CREATE TABLE IF NOT EXISTS bronze.accounts (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    account_id TEXT,
    customer_id TEXT,
    account_type TEXT,
    account_status TEXT,
    opening_date TEXT,
    currency TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_accounts_batch_id ON bronze.accounts (batch_id);

CREATE TABLE IF NOT EXISTS bronze.transactions (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    transaction_id TEXT,
    customer_id TEXT,
    account_id TEXT,
    transaction_timestamp TEXT,
    amount TEXT,
    currency TEXT,
    transaction_category TEXT,
    payment_method TEXT,
    transaction_status TEXT,
    merchant_ref TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_transactions_batch_id ON bronze.transactions (batch_id);

CREATE TABLE IF NOT EXISTS bronze.loans (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    loan_id TEXT,
    customer_id TEXT,
    principal_amount TEXT,
    outstanding_amount TEXT,
    interest_rate TEXT,
    loan_status TEXT,
    disbursement_date TEXT,
    maturity_date TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_loans_batch_id ON bronze.loans (batch_id);

CREATE TABLE IF NOT EXISTS bronze.account_snapshots (
    bronze_row_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES meta.ingestion_batches(batch_id) ON DELETE CASCADE,
    source_filename TEXT NOT NULL,
    source_row_number INTEGER NOT NULL,
    record_hash CHAR(64) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    account_id TEXT,
    snapshot_date TEXT,
    account_balance TEXT,
    UNIQUE (batch_id, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_bronze_account_snapshots_batch_id ON bronze.account_snapshots (batch_id);
