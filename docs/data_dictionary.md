# FinVault Data Dictionary

This document defines the source data contracts in [`schemas.py`](file:///f:/Coding/PROJECTS/FinVault/ingestion/sources/schemas.py) (`SYNTHETIC_DEMO`) and [`public_schemas.py`](file:///f:/Coding/PROJECTS/FinVault/ingestion/sources/public_schemas.py) (`REAL_PUBLIC`), centralized static FX rates in [`fx_rates.csv`](file:///f:/Coding/PROJECTS/FinVault/warehouse/dbt_project/seeds/fx_rates.csv), Gold dimensional grains, unit definitions, and analytical formulas.

---

## 1. Real Public Financial Datasets (`data_origin = 'REAL_PUBLIC'`)

### 1.1 `sec_submissions` (`bronze.sec_submissions` -> `silver.sec_companies` -> `gold.dim_sec_company`)
- **Source API:** `https://data.sec.gov/submissions/CIK{cik10}.json`
- **Business Key:** `cik` (10-digit zero-padded string, e.g. `'0000320193'`)
- **Watermark Column:** `latest_filing_date` + cursor `latest_accession_number`

| Column | Silver / Gold Type | Required | Description |
| :--- | :--- | :--- | :--- |
| `cik` | `CHAR(10)` | Yes | 10-digit zero-padded SEC Central Index Key |
| `entity_name` | `TEXT` | Yes | Official registrant legal name |
| `primary_ticker` | `VARCHAR(16)` | No | Primary exchange ticker symbol (`AAPL`, `JPM`, etc.) |
| `primary_exchange` | `VARCHAR(32)` | No | Primary listing exchange (`Nasdaq`, `NYSE`) |
| `sic` / `sic_description` | `VARCHAR(8)` / `TEXT` | No | Standard Industrial Classification code and industry title |
| `is_bank_or_financial` | `BOOLEAN` | Yes | `TRUE` when SIC is in financial/depository range (`6000`–`6799`) |
| `fiscal_year_end` | `CHAR(4)` | No | Fiscal year-end `MMDD` string |
| `state_of_incorporation` | `VARCHAR(16)` | No | State or jurisdiction of incorporation |
| `latest_filing_date` | `DATE` | No | Most recent periodic filing acceptance date |
| `latest_accession_number` | `VARCHAR(24)` | No | Most recent EDGAR accession number (`0000320193-25-000106`) |

### 1.2 `sec_companyfacts` (`bronze.sec_companyfacts` -> `silver.sec_company_facts`)
- **Source API:** `https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json`
- **Historical Grain (`silver.sec_company_facts` & `gold.fact_sec_filing_observations`):** `(cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)`
- **Canonical Grain (`gold.fact_sec_canonical_period_facts`):** `(cik, taxonomy, concept, unit, period_start_date_key, end_date)` selecting `ORDER BY filed_date DESC, accn DESC` over forms `('10-K', '10-Q', '10-K/A', '10-Q/A')`.

| Column | Type | Required | Unit / Notes |
| :--- | :--- | :--- | :--- |
| `cik` | `CHAR(10)` | Yes | Foreign key to `silver.sec_companies(cik)` / `gold.dim_sec_company` |
| `taxonomy` | `VARCHAR(24)` | Yes | XBRL taxonomy (`us-gaap`) |
| `concept` | `VARCHAR(128)` | Yes | Canonical XBRL tag (`Revenues`, `NetIncomeLoss`, `Assets`, etc.) |
| `unit` | `VARCHAR(16)` | Yes | Unit of measure (`USD`, `shares`, `USD/shares`) |
| `is_instant` | `BOOLEAN` | Yes | `TRUE` for point-in-time balance sheet facts; `FALSE` for duration flows |
| `start_date` | `DATE` | No | Flow period start date (`NULL` for instant facts) |
| `period_start_date_key` | `DATE` | Yes | `COALESCE(start_date, DATE '1900-01-01')` for composite primary key |
| `end_date` | `DATE` | Yes | Reporting period end date |
| `period_days` | `INTEGER` | No | `(end_date - start_date)` for duration facts (`340..380` annual, `75..110` quarterly) |
| `val_usd` | `NUMERIC(22,2)` | Yes | Reported fact value in exact units (`USD`, `shares`, or `USD/shares`) |
| `accn` | `VARCHAR(24)` | Yes | SEC EDGAR accession number identifying the exact filing |
| `form` | `VARCHAR(16)` | Yes | SEC form (`10-K`, `10-Q`, `10-K/A`, `10-Q/A`, `8-K`) |
| `filed_date` | `DATE` | Yes | Date the filing was accepted by SEC EDGAR |
| `fy` / `fp` / `frame` | `SMALLINT` / `VARCHAR` | No | Filing focus fiscal year, fiscal period (`FY`, `Q1`..`Q4`), and XBRL calendar frame |

### 1.3 `fdic_institutions` & `fdic_financials` (`gold.dim_fdic_institution` & `gold.fact_fdic_bank_financials`)
- **Source APIs:** `https://api.fdic.gov/banks/institutions` and `https://api.fdic.gov/banks/financials`
- **Institution Key:** `cert` (FDIC Certificate Number, `INTEGER PRIMARY KEY`)
- **Financials Grain:** `(cert, repdte)` where `repdte` is the quarterly Call Report date (`DATE`).

| Metric Concept | Native Column (`$000s`) | Scaled USD Column (`$`) | Accounting & Unit Definition |
| :--- | :--- | :--- | :--- |
| Total Assets | `asset_thousands` (`BIGINT`) | `asset_usd` (`NUMERIC(22,0)`) | `asset_usd = asset_thousands * 1000` (`>= 0`) |
| Total Deposits | `dep_thousands` (`BIGINT`) | `dep_usd` (`NUMERIC(22,0)`) | Total deposits (`depdom_thousands` domestic, `depins_thousands` estimated insured) |
| Total Liabilities | `liab_thousands` (`BIGINT`) | `liab_usd` (`NUMERIC(22,0)`) | Total liabilities (`ASSET == LIAB + EQTOT`) |
| Bank Equity Capital (`EQ`) | `eq_thousands` (`BIGINT`) | `eq_usd` (`NUMERIC(22,0)`) | Bank equity capital excluding noncontrolling minority interests |
| Total Equity Capital (`EQTOT`) | `eqtot_thousands` (`BIGINT`) | `eqtot_usd` (`NUMERIC(22,0)`) | Total equity capital including noncontrolling minority interests |
| Net Loans & Leases | `lnlsnet_thousands` (`BIGINT`) | `lnlsnet_usd` (`NUMERIC(22,0)`) | Net loans and lease financing receivables |
| Net Income (YTD vs. Standalone Quarter) | `netinc_ytd_thousands` / `netinc_qtr_thousands` | `netinc_ytd_usd` / `netinc_qtr_usd` | FDIC reports `NETINC` on a calendar-year **YTD** basis. `netinc_qtr_*` equals `netinc_ytd_*` in Q1, `YTD_q - YTD_{q-1}` in Q2..Q4 **only** when `q - 1` exists for the same `cert` and calendar year, else `NULL`. |
| Interest Income & Expense (YTD vs. Quarter) | `intinc_ytd_thousands` / `intinc_qtr_thousands`, `eintexp_ytd_thousands` / `eintexp_qtr_thousands` | `intinc_ytd_usd` / `intinc_qtr_usd`, `eintexp_ytd_usd` / `eintexp_qtr_usd` | Same strict YTD-to-standalone-quarter rule as Net Income. |
| Profitability & Capital Ratios | `roa_pct`, `roe_pct`, `nim_pct`, `cet1_ratio_pct`, `total_rbc_ratio_pct`, `tier1_leverage_ratio_pct` | `NUMERIC(10,4)` | Percentage ratios as reported by FDIC (`ROA`, `ROE`, `NIMY`, `IDT1CER`, `RBCRWAJ`, `IDT1RWAJR`). |

### 1.4 `cfpb_complaints` (`silver.cfpb_complaints` -> `gold.fact_cfpb_complaints`)
- **Source API:** `https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/`
- **Business Key:** `complaint_id` (`VARCHAR(64) PRIMARY KEY CHECK (BTRIM(complaint_id) <> '')` — opaque non-empty trimmed string)
- **Watermark Column:** `date_received` + `watermark_cursor` (`<epoch_ms>_<complaint_id>`)

| Column | Type | Required | Description |
| :--- | :--- | :--- | :--- |
| `complaint_id` | `VARCHAR(64)` | Yes | Opaque non-empty printable complaint identifier |
| `date_received` / `received_date` | `TIMESTAMPTZ` / `DATE` | Yes | Complaint receipt timestamp and UTC date |
| `date_sent_to_company` | `TIMESTAMPTZ` | No | Nullable date/timestamp forwarded to respondent company |
| `product` / `sub_product` | `TEXT` | Yes / No | Financial product (required) and optional sub-product |
| `issue` / `sub_issue` | `TEXT` | Yes / No | Primary complaint issue (required) and optional sub-issue |
| `company` | `TEXT` | Yes | Respondent company name |
| `state` / `zip_code` | `VARCHAR(16)` | No | Nullable consumer state/territory code and masked ZIP (`953XX`) |
| `submitted_via` / `tags` | `TEXT` | No | Submission channel (`Web`, `Referral`, `Phone`) and demographic tags |
| `company_response` / `company_public_response` | `TEXT` | No | Company resolution status (`In progress`, `Closed with explanation`, `Closed with monetary relief`, etc.) |
| `timely` / `is_timely` | `VARCHAR(16)` / `BOOLEAN` | No | Nullable timely response indicator (`Yes` / `No`) |
| `consumer_consent_provided` / `consumer_disputed` / `complaint_what_happened` | `VARCHAR` / `TEXT` | No | Strictly nullable optional/legacy fields (often omitted in `complaint-public-v1`) |

---

## 2. Synthetic Banking Demo Datasets (`data_origin = 'SYNTHETIC_DEMO'`)

Defined in [`ingestion/sources/schemas.py`](file:///f:/Coding/PROJECTS/FinVault/ingestion/sources/schemas.py):
- `customers` (`customer_id`, `customer_name`, `email`, `location`, `customer_segment`, `customer_creation_date`, `updated_at`) — modeled into SCD Type 2 `gold.dim_customer`.
- `accounts` (`account_id`, `customer_id`, `account_type`, `account_status`, `opening_date`, `currency`) — modeled into `gold.dim_account`.
- `transactions` (`transaction_id`, `customer_id`, `account_id`, `transaction_timestamp`, `amount`, `currency`, `transaction_category`, `payment_method`, `transaction_status`, `merchant_ref`) — modeled into `gold.fact_transactions` with static FX reference rates from `seeds/fx_rates.csv` (`STATIC_2025_V1`).
- `loans` (`loan_id`, `customer_id`, `principal_amount`, `outstanding_amount`, `interest_rate`, `loan_status`, `disbursement_date`, `maturity_date`) — modeled into `gold.fact_loans`.
- `account_snapshots` (`account_id`, `snapshot_date`, `account_balance`) — modeled into `gold.fact_account_snapshots` (excluded from Data Explorer tabs by design).
