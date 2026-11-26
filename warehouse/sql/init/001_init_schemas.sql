-- FinVault Warehouse Medallion & Metadata Schemas
-- Executed automatically on initial PostgreSQL container startup.

CREATE SCHEMA IF NOT EXISTS meta;
COMMENT ON SCHEMA meta IS 'Ingestion batch tracking, source watermarks, and pipeline run metadata.';

CREATE SCHEMA IF NOT EXISTS bronze;
COMMENT ON SCHEMA bronze IS 'Immutable raw source records preserved exactly as ingested with batch lineage.';

CREATE SCHEMA IF NOT EXISTS silver;
COMMENT ON SCHEMA silver IS 'Cleaned, typed, deduplicated, and referentially validated records.';

CREATE SCHEMA IF NOT EXISTS quarantine;
COMMENT ON SCHEMA quarantine IS 'Rejected source records with failed validation rules, severity, and explanations.';

CREATE SCHEMA IF NOT EXISTS gold;
COMMENT ON SCHEMA gold IS 'Curated dimensional model (facts, SCD Type 2 dimensions, and reporting marts).';
