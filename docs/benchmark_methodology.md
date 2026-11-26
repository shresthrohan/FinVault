# FinVault Benchmark Methodology & Measured Results

All measurements below were collected directly from PostgreSQL `16.6` via [`scripts/benchmark.py`](file:///f:/Coding/PROJECTS/FinVault/scripts/benchmark.py) using deterministic seed `42` and saved verbatim in [`benchmark_results.json`](file:///f:/Coding/PROJECTS/FinVault/benchmarks/results/benchmark_results.json) and [`query_latencies.csv`](file:///f:/Coding/PROJECTS/FinVault/benchmarks/results/query_latencies.csv).

## 1. Environment & Dataset Configuration

| Parameter | Measured Value |
| :--- | :--- |
| Operating System | Windows 11 (`AMD64`, 22 logical CPUs) |
| Python Runtime | Python `3.12.13` |
| Warehouse Database | PostgreSQL `16.6` (Docker `postgres:16.6-alpine`, host port `5433`) |
| Dataset Profile & Seed | `benchmark`, `seed=42` |
| Data Generation Runtime | `7.869s` (initial + incremental CSVs) |
| Initial Batch Rows | `915,739` total (`601,800` transactions, `240,720` snapshots, `40,120` accounts, `25,075` customers, `8,024` loans; `21,441` controlled anomalies) |
| Incremental Batch Rows | `104,864` total (`60,180` transactions, `41,324` snapshots, `1,755` customers incl. 1,250 SCD2 updates, `1,204` accounts, `401` loans) |
| Combined Warehouse State | `1,020,603` rows received, `986,684` accepted into Silver/Gold, `33,919` quarantined |

## 2. Pipeline Throughput & Stage Timings

### Initial Full Pipeline (`915,739` rows, full-refresh Gold)

| Stage | Measured Duration (s) | Notes |
| :--- | :---: | :--- |
| `check_source_availability` | `2.522` | CSV structure, header contracts, SHA-256 checksums |
| `register_batch` | `0.048` | Batch metadata registration in `meta.ingestion_batches` |
| `ingest_to_bronze` | `29.042` | Raw `COPY FROM STDIN` (`31,531.4 rows/s`) |
| `validate_and_profile` | `18.844` | Vectorized rule validation, FK & duplicate detection |
| `load_valid_silver` | `50.823` | Temp-table `COPY` + `ON CONFLICT` upsert into `silver.*` |
| `write_quarantine` | `1.854` | Bulk insert of `21,441` rejected rows into `quarantine.validation_issues` |
| `build_gold` (dbt seed + run) | `28.877` | Full-refresh Gold dims, SCD2 `dim_customer`, facts, and 5 marts |
| `run_dbt_tests` | `11.371` | Schema tests + SQL reconciliation assertions |
| `calculate_quality_metrics` | `0.022` | Per-batch quality scores persisted in `meta.quality_run_metrics` |
| `finalize_batch` | `0.037` | Status finalization & atomic `meta.source_watermarks` commit |
| **Total Initial Pipeline** | **`143.756`** | Status: `PARTIALLY_SUCCEEDED` |

### Incremental Pipeline vs. Equivalent-State Full Refresh

| Metric | Measured Duration (s) |
| :--- | :---: |
| End-to-End Incremental Pipeline (`104,864` delta rows + incremental dbt + dbt tests) | `69.761` |
| Incremental dbt Gold Build (`dbt run` on combined `~1.02M` row state) | `43.082` |
| Equivalent-State Full-Refresh dbt Gold Build (`dbt run --full-refresh` on identical state) | `24.781` |
| Post-Benchmark `dbt test` Duration | `10.303` |

**Measured Observation:** While the end-to-end incremental pipeline (`69.761s`) is over 2x faster than a full ingestion + transformation run (`143.756s`), dbt's incremental `DELETE + INSERT` merge on PostgreSQL (`43.082s`) was slower than a full `CREATE TABLE AS SELECT` rebuild (`24.781s`) because 1,250 SCD Type 2 customer updates triggered re-evaluation and indexed row updates across ~14% of `fact_transactions`. Full-refresh table rebuilds remain competitive on PostgreSQL below ~1M fact rows when wide SCD2 updates occur.

## 3. Representative Analytical Query Latencies (5 Trials After Warmup)

Queries were measured both before (`create_gold_indexes=false`) and after (`create_gold_indexes=true`) adding B-tree indexes on `dim_customer`, `dim_account`, `fact_transactions`, `fact_loans`, and `fact_account_snapshots`:

| Query ID | Description | Baseline Median (ms) | Baseline p95 (ms) | Indexed Median (ms) | Indexed p95 (ms) | Change |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| `Q1_overview_kpis_est_usd` | Overview KPIs across all currencies (Est. USD static FX) | `779.37` | `824.06` | `817.89` | `857.71` | `-4.9%` |
| `Q2_overview_kpis_native_usd` | Overview KPIs filtered to native `USD` | `53.19` | `56.86` | `64.88` | `72.58` | `-22.0%` |
| `Q3_daily_transaction_trend` | Daily completed transaction volume & count | `177.42` | `185.07` | `182.05` | `186.46` | `-2.6%` |
| `Q4_customer_segment_analytics` | Active customers & volume by current SCD2 segment | `1674.90` | `2191.06` | `1622.03` | `2074.94` | `+3.2%` |
| `Q5_payment_performance` | Payment rail volume & failure rate breakdown | `83.33` | `88.45` | `101.16` | `121.70` | `-21.4%` |
| `Q6_explorer_transactions_page` | Paginated filtered Explorer (`USD` + `COMPLETED`, `LIMIT 25`) | `68.10` | `70.54` | `70.43` | `74.42` | `-3.4%` |

**Measured Observation:** At `638,146` rows in `gold.fact_transactions` (`319.43 MB` total Gold schema), PostgreSQL caches the working set in RAM and favors parallel sequential scans for broad aggregations (`Q1`–`Q3`, `Q5`) and low-selectivity filters (`USD` accounts for >35% of rows in `Q6`). B-tree indexes are retained primarily for high-selectivity single-customer/single-account lookups (`dim_customer(customer_id, is_current)`) and `Q4` join stability.

## 4. PostgreSQL Storage Footprint by Schema

| Schema | Total Relation Size (MB) |
| :--- | :---: |
| `bronze` | `618.992` |
| `gold` | `319.430` |
| `silver` | `236.000` |
| `quarantine` | `23.961` |
| `meta` | `0.305` |

## 5. Reconciliation & Reproduction

- `silver.transactions` (`638,146`) == `gold.fact_transactions` (`638,146`) and `SUM(amount)` reconciled identically.
- `silver.account_snapshots` (`273,175`) == `gold.fact_account_snapshots` (`273,175`).
- `meta.quality_run_metrics`: `1,020,603` received == `986,684` accepted + `33,919` rejected (`reconciliation_passed = true`).

To reproduce this benchmark locally:

```powershell
docker compose up -d postgres
.\.venv\Scripts\python.exe scripts/benchmark.py --profile benchmark --seed 42 --trials 5
```
