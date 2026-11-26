# FinVault Data Quality Framework & Watermark Strategy

FinVault implements deterministic row-level validation and normalization in Python before loading `silver.*`, routing every rejected record (`severity = 'ERROR'`) to `quarantine.validation_issues` with its immutable raw JSON snapshot (`raw_record`), rule code, quality dimension, and human-readable explanation. Raw inputs remain unchanged in `bronze.*`, and every batch satisfies:

```text
rows_received == rows_accepted + rows_rejected
```

---

## 1. Synthetic Banking Validation Rules (`ingestion/validators/rules.py`)

| Rule Code | Dimension | Severity | Trigger Condition | Resolution / Silver Behavior |
| :--- | :--- | :--- | :--- | :--- |
| `DQ_NULL_REQUIRED` | `COMPLETENESS` | `ERROR` | Blank or missing value in a required column | Quarantined; never fabricated |
| `DQ_MALFORMED_ID` | `VALIDITY` | `ERROR` | Primary ID fails regex (`CUST-`, `ACCT-`, `TXN-`, `LOAN-`) | Quarantined; never rewritten |
| `DQ_INVALID_DATE` | `VALIDITY` | `ERROR` | Unparseable date/timestamp or `maturity_date <= disbursement_date` | Quarantined |
| `DQ_INVALID_TYPE` | `VALIDITY` | `ERROR` | Non-numeric string in numeric column (`N/A`, `TBD`, `ERR_BAL`) | Quarantined |
| `DQ_INVALID_CURRENCY` | `VALIDITY` | `ERROR` | Currency outside `USD, EUR, GBP, CAD, SGD, AUD` | Quarantined |
| `DQ_INVALID_ENUM` | `VALIDITY` | `ERROR` | Value outside allowed domain after whitespace/case/alias normalization | Quarantined |
| `DQ_INVALID_AMOUNT` | `VALIDITY` / `CONSISTENCY` | `ERROR` | Non-positive transaction/loan principal, `outstanding > principal`, negative rate, or `SAVINGS` balance `< 0` | Quarantined |
| `DQ_ORPHAN_FK` | `REFERENTIAL_INTEGRITY` | `ERROR` | `customer_id` absent in `silver.customers` or `account_id` absent in `silver.accounts` | Quarantined |
| `DQ_DUPLICATE_KEY` | `UNIQUENESS` | `ERROR` | Intra-batch duplicate business key | Deterministic winner kept; duplicates quarantined |

---

## 2. Public Financial Data Validation Rules

### 2.1 SEC EDGAR (`ingestion/validators/sec_rules.py`)
| Rule Code | Dimension | Severity | Trigger Condition |
| :--- | :--- | :--- | :--- |
| `SEC_MISSING_REQUIRED` | `COMPLETENESS` | `ERROR` | Missing `cik`, `entity_name`, `taxonomy`, `concept`, `unit`, `end_date`, `val`, `accn`, `form`, or `filed_date` |
| `SEC_INVALID_CIK` | `VALIDITY` | `ERROR` | `cik` cannot be normalized to a 10-digit numeric CIK (`0000000001`..`9999999999`) |
| `SEC_INVALID_DATE` | `VALIDITY` | `ERROR` | Malformed date or duration fact with `end_date < start_date` |
| `SEC_INVALID_NUMERIC` | `VALIDITY` | `ERROR` | Non-numeric or non-finite XBRL fact `val` |
| `SEC_INVALID_FORM` | `VALIDITY` | `ERROR` | Filing `form` outside allowlisted periodic/current forms (`10-K`, `10-Q`, `10-K/A`, `10-Q/A`, `8-K`) |
| `SEC_ORPHAN_CIK` | `REFERENTIAL_INTEGRITY` | `ERROR` | `cik` absent from `silver.sec_companies` |
| `SEC_DUPLICATE_OBSERVATION` | `UNIQUENESS` | `ERROR` | Duplicate `(cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)` within the same batch |

### 2.2 FDIC BankFind (`ingestion/validators/fdic_rules.py`)
| Rule Code | Dimension | Severity | Trigger Condition |
| :--- | :--- | :--- | :--- |
| `FDIC_MISSING_REQUIRED` | `COMPLETENESS` | `ERROR` | Missing `cert`, `institution_name`, `repdte` (financials), or `asset` (financials) |
| `FDIC_INVALID_CERT` | `VALIDITY` | `ERROR` | Non-integer or non-positive FDIC certificate number `cert <= 0` |
| `FDIC_INVALID_DATE` | `VALIDITY` | `ERROR` | Malformed date in `repdte`, `risdate`, `established_date`, `insured_date`, or `source_updated_date` |
| `FDIC_INVALID_NUMERIC` | `VALIDITY` | `ERROR` | Non-numeric string in balance sheet, YTD income, or ratio field |
| `FDIC_NEGATIVE_BALANCE_SHEET` | `VALIDITY` | `ERROR` | Negative `asset_thousands < 0` or `dep_thousands < 0` |
| `FDIC_DUPLICATE_KEY` | `UNIQUENESS` | `ERROR` | Intra-batch duplicate `cert` (institutions) or `(cert, repdte)` (financials) |

### 2.3 CFPB Consumer Complaints (`ingestion/validators/cfpb_rules.py`)
| Rule Code | Dimension | Severity | Trigger Condition |
| :--- | :--- | :--- | :--- |
| `CFPB_MISSING_REQUIRED` | `COMPLETENESS` | `ERROR` | Missing/blank `complaint_id`, `date_received`, `product`, `issue`, or `company` |
| `CFPB_INVALID_ID` | `VALIDITY` | `ERROR` | `complaint_id` exceeds 64 characters or contains control characters (validated as an **opaque string**, never numeric-only) |
| `CFPB_INVALID_TIMESTAMP` | `VALIDITY` | `ERROR` | Malformed `date_received` / `date_sent_to_company` or `date_sent_to_company` precedes `date_received` by > 1 day |
| `CFPB_INVALID_TIMELY` | `VALIDITY` | `ERROR` | Non-empty `timely` value outside `{'Yes', 'No'}` (empty/null `timely` is valid) |
| `CFPB_DUPLICATE_COMPLAINT_ID` | `UNIQUENESS` | `ERROR` | Intra-batch duplicate `complaint_id` |

---

## 3. Quality Score Formula & Granular Row Accounting

Batch quality scores stored in `meta.quality_run_metrics` and displayed in the API/UI are strictly defined as:

```sql
quality_score_pct = ROUND(100.0 * rows_accepted / NULLIF(rows_received, 0), 2)
```

For public financial datasets, `bulk_upsert_public_silver` performs a hash-aware upsert (`WHERE target.record_hash IS DISTINCT FROM EXCLUDED.record_hash RETURNING (xmax = 0)`) so every batch records exact `rows_fetched`, `rows_received`, `rows_accepted`, `rows_rejected`, `rows_inserted`, `rows_updated`, and `rows_unchanged`.

---

## 4. Incremental Watermark & Cursor Strategy

- **Tracked Watermarks (`meta.source_watermarks`):**
  - `sec_submissions`: `latest_filing_date` + cursor `latest_accession_number` (`lookback_days = 14`)
  - `sec_companyfacts`: `filed_date` + cursor `accn` (`lookback_days = 14`)
  - `fdic_institutions`: `source_updated_date` (`lookback_days = 30`)
  - `fdic_financials`: `repdte` (`lookback_days = 180` across prior two Call Report quarters)
  - `cfpb_complaints`: `date_received` + `watermark_cursor` `<epoch_ms>_<complaint_id>` (`lookback_days = 21`)
  - `customers`: `updated_at` (`lookback_days = 7`)
  - `transactions`: `transaction_timestamp` (`lookback_days = 7`)
- **Monotonic & Atomic Commit Boundary:** Watermarks never regress on out-of-order historical batches (`GREATEST(...)`) and are committed **only** in `finalize_batch` after Bronze ingestion, Silver/Quarantine split, `dbt run`, and `dbt test` all pass. Failed runs mark batches `FAILED` and preserve existing watermarks and `meta.source_registry` pointers untouched.
