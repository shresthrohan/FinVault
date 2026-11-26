# FinVault Architecture & End-to-End Data Lineage

## Overview

FinVault is a batch-oriented financial data warehouse and business intelligence platform implemented on PostgreSQL (`16.6`) with Python ingestion/validation, dbt Core transformations, Apache Airflow orchestration, a FastAPI backend, and a four-section React + TypeScript interface. It unifies **genuine publicly available financial datasets** (**SEC EDGAR**, **FDIC BankFind**, and **CFPB Consumer Complaints**) with **synthetic banking demo datasets**, enforcing strict origin separation (`REAL_PUBLIC` vs. `SYNTHETIC_DEMO`) across all layers.

## End-to-End Data Lineage Diagram

```mermaid
flowchart LR
    subgraph PublicAPIs["1A. Real Public Financial APIs (Keyless)"]
        SEC_API["SEC EDGAR JSON APIs<br/>submissions/CIK{cik10}.json<br/>companyfacts/CIK{cik10}.json"]
        FDIC_API["FDIC BankFind Suite APIs<br/>api.fdic.gov/banks/institutions<br/>api.fdic.gov/banks/financials"]
        CFPB_API["CFPB Complaint Search API<br/>no_aggs=true & sort=created_date_asc<br/>search_after cursor pagination"]
    end

    subgraph SyntheticSources["1B. Synthetic Demo Inputs (CSV + Static FX)"]
        SYN_CSV["customers.csv / accounts.csv<br/>transactions.csv / loans.csv<br/>account_snapshots.csv"]
        FX_CSV["seeds/fx_rates.csv<br/>(Centralized Static USD FX)"]
    end

    subgraph PythonLayer["2. Python Ingestion, HTTP Resilience & Validation"]
        HTTP["ResilientHttpClient<br/>Rate spacing, Retry-After,<br/>exponential backoff (424/429/5xx)"]
        PUB_ING["public_ingestor.py & Domain Adapters<br/>COPY raw_payload JSONB to Bronze,<br/>hash-diffed Silver upsert, Quarantine"]
        SYN_ING["csv_reader.py + bronze_loader.py<br/>validators/rules.py + silver_loader.py"]
    end

    subgraph PG_Medallion["3. PostgreSQL Medallion Schemas"]
        META["meta.source_registry (REAL_PUBLIC vs SYNTHETIC_DEMO)<br/>meta.ingestion_batches (fetched/inserted/updated/unchanged)<br/>meta.source_watermarks (timestamp + watermark_cursor)<br/>meta.pipeline_runs / quality_run_metrics"]
        BRZ["bronze.sec_submissions / sec_companyfacts<br/>bronze.fdic_institutions / fdic_financials<br/>bronze.cfpb_complaints<br/>bronze.customers / accounts / transactions / loans / account_snapshots"]
        QUAR["quarantine.validation_issues<br/>(immutable raw_record + rule + review_status)"]
        SLV["silver.sec_companies / sec_company_facts<br/>silver.fdic_institutions / fdic_financials<br/>silver.cfpb_complaints<br/>silver.customers / accounts / transactions / loans / account_snapshots"]
    end

    subgraph dbtLayer["4. dbt Core Transformations (warehouse/dbt_project/)"]
        STG["Staging Views (silver.stg_*)<br/>10 clean SQL contract views"]
        PUB_GOLD["Public Gold Models (gold.*)<br/>dim_sec_company, dim_fdic_institution,<br/>dim_cfpb_company, dim_cfpb_product,<br/>fact_sec_filing_observations (all filings),<br/>fact_sec_canonical_period_facts (latest period),<br/>fact_fdic_bank_financials ($000s, $, EQ vs EQTOT, YTD->Qtr),<br/>fact_cfpb_complaints + 3 public reporting marts"]
        SYN_GOLD["Synthetic Gold Models (gold.*)<br/>dim_customer (SCD2), dim_account, dim_date (2010..2032),<br/>dim_payment_method, fact_transactions, fact_loans,<br/>fact_account_snapshots + 5 synthetic reporting marts"]
    end

    subgraph FastAPI["5. FastAPI Backend (backend/app/)"]
        API_OV["/api/dashboard/overview (sources_status)<br/>/api/analytics/public-overview<br/>/api/analytics/{transactions,customers,payments,loans}"]
        API_PIPE["/api/pipelines/*<br/>(4 allowlisted DAGs: synthetic + SEC + FDIC + CFPB)"]
        API_DQ["/api/data-quality/*<br/>(10 sources + data_origin filter)"]
        API_EXP["/api/explorer/{transactions,customers,accounts,loans}<br/>/api/explorer/{sec-filings,fdic-financials,cfpb-complaints}<br/>/api/warehouse/schema"]
    end

    subgraph Frontend["6. React + TypeScript UI (4 Sections Only)"]
        UI_OV["Overview<br/>(Source Freshness + Origin Switcher)"]
        UI_PIPE["Pipelines<br/>(Origin Badges + 4-DAG Trigger)"]
        UI_DQ["Data Quality<br/>(Origin & 10-Dataset Filters)"]
        UI_EXP["Data Explorer<br/>(Synthetic Demo vs Real Public Tabs)"]
    end

    SEC_API & FDIC_API & CFPB_API --> HTTP --> PUB_ING
    SYN_CSV --> SYN_ING
    PUB_ING & SYN_ING --> META
    PUB_ING & SYN_ING --> BRZ
    PUB_ING & SYN_ING --> SLV
    PUB_ING & SYN_ING --> QUAR
    SLV --> STG
    STG --> PUB_GOLD
    STG & FX_CSV --> SYN_GOLD
    PUB_GOLD & SYN_GOLD & META --> API_OV --> UI_OV
    META --> API_PIPE --> UI_PIPE
    QUAR & META --> API_DQ --> UI_DQ
    PUB_GOLD & SYN_GOLD & META --> API_EXP --> UI_EXP
```

## Five Mandatory Architectural Decisions for Public Financial Data

1. **SEC Filing History Preservation vs. Canonical Selection:**
   - `silver.sec_company_facts` and `gold.fact_sec_filing_observations` retain **all** filing-level XBRL observations at grain `(cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)`, preserving comparative prior-period disclosures and `10-K/A` / `10-Q/A` restatements without overwriting prior filings.
   - `gold.fact_sec_canonical_period_facts` selects the latest periodic observation per reporting period (`ROW_NUMBER() OVER (PARTITION BY cik, taxonomy, concept, unit, period_start_date_key, end_date ORDER BY filed_date DESC, accn DESC) = 1`) and records `observation_version_count` and `has_restatement_or_comparative`.
2. **CFPB Opaque Identifiers, Nullable Optional Fields & `search_after` Pagination:**
   - `complaint_id` is stored as `VARCHAR(64) PRIMARY KEY CHECK (BTRIM(complaint_id) <> '')` and validated as an opaque non-empty printable string (never restricted to numeric-only).
   - All 13 optional attributes (`date_sent_to_company`, `sub_product`, `sub_issue`, `state`, `zip_code`, `tags`, `submitted_via`, `company_response`, `company_public_response`, `timely`, `consumer_consent_provided`, `consumer_disputed`, `complaint_what_happened`) are nullable and never trigger quarantine when absent.
   - Queries always pass `no_aggs=true`, `sort=created_date_asc`, and `search_after=<epoch_ms>_<complaint_id>`.
3. **FDIC Unit Preservation (`$000s` vs. `$`), `EQ` vs. `EQTOT`, and Strict YTD-to-Quarter Derivation:**
   - Every monetary balance sheet and income metric is stored in both native thousands of USD (`*_thousands BIGINT`) and scaled full USD (`*_usd NUMERIC(22,0) = *_thousands * 1000`).
   - Bank equity capital (`eq_thousands` / `eq_usd`) and total equity capital including noncontrolling interests (`eqtot_thousands` / `eqtot_usd`) are stored separately (`ASSET == LIAB + EQTOT`).
   - Standalone quarterly flows (`netinc_qtr_*`, `intinc_qtr_*`, `eintexp_qtr_*`) are derived only when `rep_quarter = 1` (`Q1 = YTD_Q1`) or when the immediately preceding quarter (`rep_quarter - 1`) in the same calendar year for the same `cert` exists (`YTD_q - YTD_{q-1}`); otherwise `NULL`.
4. **Granular Batch Counts & Atomic Post-dbt Watermark Commits:**
   - `meta.ingestion_batches` and `meta.quality_run_metrics` record `rows_fetched`, `rows_received`, `rows_loaded`, `rows_accepted`, `rows_rejected`, `rows_inserted`, `rows_updated`, and `rows_unchanged`.
   - `run_public_pipeline` and `run_pipeline` commit `meta.source_watermarks` and update `meta.source_registry.last_successful_ingested_at` strictly in `finalize_batch` after `build_gold` (`dbt run`) and `run_dbt_tests` (`dbt test`) succeed.
5. **Untouched Synthetic Ledger & Four-Section Frontend:**
   - `gold.fact_transactions` and `ingestion/sources/schemas.py` (`DATASET_ORDER`) remain untouched.
   - The React UI keeps strictly four top-level navigation items (`Overview`, `Pipelines`, `Data Quality`, `Data Explorer`) with explicit `REAL PUBLIC` and `SYNTHETIC DEMO` badges.
