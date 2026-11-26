"""Integration tests for Phase 4 dbt Gold warehouse, SCD Type 2 history, FX rules, and incremental builds."""

from datetime import date, datetime, timezone
from pathlib import Path

from ingestion.batch_manager import BatchManager
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.fx_rates import sync_fx_rates_to_db
from ingestion.loaders.bronze_loader import ingest_csv_to_bronze
from ingestion.loaders.silver_loader import validate_and_load_silver
from ingestion.sources.generator import GenerationConfig, generate_datasets
from ingestion.sources.schemas import DATASET_ORDER, SOURCE_SCHEMAS
from warehouse.dbt_runner import DBT_PROJECT_DIR, run_dbt


def _reset_all() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.cfpb_complaints,
                    silver.fdic_financials,
                    silver.fdic_institutions,
                    silver.sec_company_facts,
                    silver.sec_companies,
                    silver.account_snapshots,
                    silver.transactions,
                    silver.loans,
                    silver.accounts,
                    silver.customers,
                    quarantine.validation_issues,
                    meta.quality_run_metrics,
                    meta.source_watermarks,
                    meta.ingestion_batches
                CASCADE;
                """
            )
        conn.commit()


def _ingest_dir_to_silver(data_dir: Path, incremental: bool = False) -> None:
    mgr = BatchManager()
    with get_connection() as conn:
        sync_fx_rates_to_db(conn)
        conn.commit()
        for ds in DATASET_ORDER:
            res = ingest_csv_to_bronze(
                conn=conn,
                source_name=ds,
                file_path=data_dir / SOURCE_SCHEMAS[ds].filename,
                batch_manager=mgr,
                incremental=incremental,
                finalize_bronze_only=False,
            )
            validate_and_load_silver(
                conn=conn,
                source_name=ds,
                batch_id=res.batch_id,
                batch_manager=mgr,
            )


def test_dbt_full_build_tests_and_docs_and_incremental_reconciliation(tmp_path: Path) -> None:
    _reset_all()
    data_dir = tmp_path / "small"
    generate_datasets(
        GenerationConfig(profile="small", seed=42, clean=False, include_incremental=True),
        data_dir,
    )

    # 1. Load initial batch and build Gold from scratch
    _ingest_dir_to_silver(data_dir, incremental=False)
    seed_res = run_dbt(["seed"])
    assert seed_res.returncode == 0, seed_res.stdout + seed_res.stderr

    full_res = run_dbt(["run", "--full-refresh"])
    assert full_res.returncode == 0, full_res.stdout + full_res.stderr

    test_res = run_dbt(["test"])
    assert test_res.returncode == 0, test_res.stdout + test_res.stderr

    # 2. Load incremental batch (including SCD2 customer changes & late transactions) and run incremental dbt
    _ingest_dir_to_silver(data_dir / "incremental", incremental=True)
    inc_res = run_dbt(["run"])
    assert inc_res.returncode == 0, inc_res.stdout + inc_res.stderr

    inc_test_res = run_dbt(["test"])
    assert inc_test_res.returncode == 0, inc_test_res.stdout + inc_test_res.stderr

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM gold.fact_transactions;")
            inc_txn_stats = cur.fetchone()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(account_balance), 0) FROM gold.fact_account_snapshots;")
            inc_snap_stats = cur.fetchone()

    # 3. Full-refresh must reconcile identically with incremental build
    refresh_res = run_dbt(["run", "--full-refresh"])
    assert refresh_res.returncode == 0, refresh_res.stdout + refresh_res.stderr

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM gold.fact_transactions;")
            full_txn_stats = cur.fetchone()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(account_balance), 0) FROM gold.fact_account_snapshots;")
            full_snap_stats = cur.fetchone()

    assert inc_txn_stats == full_txn_stats
    assert inc_snap_stats == full_snap_stats

    # 4. Generate dbt docs catalog/manifest cleanly
    docs_res = run_dbt(["docs", "generate"])
    assert docs_res.returncode == 0, docs_res.stdout + docs_res.stderr
    assert (DBT_PROJECT_DIR / "target" / "manifest.json").exists()
    assert (DBT_PROJECT_DIR / "target" / "catalog.json").exists()


def test_scd2_tracked_vs_untracked_late_updates_and_unmapped_fx_handling() -> None:
    _reset_all()
    with get_connection() as conn:
        with conn.cursor() as cur:
            # Seed synthetic Silver records directly for deterministic edge-case assertions
            # 1) Initial customer version at 2025-01-01
            cur.execute(
                """
                INSERT INTO silver.customers (
                    customer_id, customer_name, email, location, customer_segment,
                    customer_creation_date, updated_at, batch_id, bronze_row_id
                ) VALUES
                ('CUST-900001', 'Ada Lovelace', 'ada.v1@finvault.test', 'London, UK', 'RETAIL',
                 '2025-01-01', '2025-01-01T00:00:00Z', 'b1', 1),
                -- Untracked change only (email changed, location/segment unchanged): must NOT create version 2
                ('CUST-900001', 'Ada Lovelace', 'ada.v2@finvault.test', 'London, UK', 'RETAIL',
                 '2025-01-01', '2025-03-01T00:00:00Z', 'b2', 2),
                -- Tracked change (segment RETAIL -> AFFLUENT) at 2025-09-01
                ('CUST-900001', 'Ada Lovelace', 'ada.v2@finvault.test', 'London, UK', 'AFFLUENT',
                 '2025-01-01', '2025-09-01T00:00:00Z', 'b3', 3),
                -- Late-arriving historical update (2025-06-01, location -> Berlin, DE)
                ('CUST-900001', 'Ada Lovelace', 'ada.v1@finvault.test', 'Berlin, DE', 'RETAIL',
                 '2025-01-01', '2025-06-01T00:00:00Z', 'b4', 4);
                """
            )
            cur.execute(
                """
                INSERT INTO silver.accounts (
                    account_id, customer_id, account_type, account_status, opening_date, currency,
                    batch_id, bronze_row_id
                ) VALUES
                ('ACCT-900001', 'CUST-900001', 'CHECKING', 'ACTIVE', '2025-01-01', 'USD', 'b1', 1);
                """
            )
            cur.execute(
                """
                INSERT INTO silver.transactions (
                    transaction_id, customer_id, account_id, transaction_timestamp, amount, currency,
                    transaction_category, payment_method, transaction_status, batch_id, bronze_row_id
                ) VALUES
                ('TXN-90000001', 'CUST-900001', 'ACCT-900001', '2025-04-15T12:00:00Z', 100.00, 'USD',
                 'TRANSFER', 'ACH', 'COMPLETED', 'b1', 1),
                ('TXN-90000002', 'CUST-900001', 'ACCT-900001', '2025-07-15T12:00:00Z', 200.00, 'SGD',
                 'TRANSFER', 'ACH', 'COMPLETED', 'b1', 2),
                ('TXN-90000003', 'CUST-900001', 'ACCT-900001', '2025-10-15T12:00:00Z', 300.00, 'EUR',
                 'TRANSFER', 'ACH', 'COMPLETED', 'b1', 3);
                """
            )
        conn.commit()

    assert run_dbt(["seed"]).returncode == 0
    # Remove SGD from gold.fx_rates to verify missing FX rate handling (NULL, never 1.0)
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gold.fx_rates WHERE currency = 'SGD';")
        conn.commit()

    assert run_dbt(["run", "--full-refresh"]).returncode == 0
    assert run_dbt(["test"]).returncode == 0

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT version_number, location, customer_segment, email, is_current
                FROM gold.dim_customer
                WHERE customer_id = 'CUST-900001'
                ORDER BY version_number ASC;
                """
            )
            versions = cur.fetchall()

            # Expect exactly 3 SCD2 versions (email-only change collapsed into v1; late 2025-06 spliced as v2)
            assert len(versions) == 3
            assert versions[0] == (1, "London, UK", "RETAIL", "ada.v2@finvault.test", False)
            assert versions[1] == (2, "Berlin, DE", "RETAIL", "ada.v1@finvault.test", False)
            assert versions[2] == (3, "London, UK", "AFFLUENT", "ada.v2@finvault.test", True)

            # Verify point-in-time customer_key resolution on transactions
            cur.execute(
                """
                SELECT ft.transaction_id, dc.version_number, dc.location, dc.customer_segment,
                       ft.applied_fx_rate, ft.estimated_amount_usd
                FROM gold.fact_transactions ft
                INNER JOIN gold.dim_customer dc ON ft.customer_key = dc.customer_key
                ORDER BY ft.transaction_id ASC;
                """
            )
            txns = cur.fetchall()
            assert txns[0][:4] == ("TXN-90000001", 1, "London, UK", "RETAIL")
            assert txns[1][:4] == ("TXN-90000002", 2, "Berlin, DE", "RETAIL")
            assert txns[2][:4] == ("TXN-90000003", 3, "London, UK", "AFFLUENT")

            # Missing FX currency (SGD removed) must NEVER default to 1.0
            assert txns[1][4] is None and txns[1][5] is None

            # Reporting summary must count the unmapped SGD transaction in fx_excluded_count
            cur.execute(
                """
                SELECT fx_excluded_count, completed_volume_native, completed_estimated_volume_usd
                FROM gold.transaction_summary
                WHERE currency = 'SGD';
                """
            )
            sgd_summary = cur.fetchone()
            assert sgd_summary[0] == 1
            assert float(sgd_summary[1]) == 200.00
            assert float(sgd_summary[2]) == 0.00

    # Restore complete FX seed after test
    assert run_dbt(["seed"]).returncode == 0


def test_public_sec_fdic_cfpb_gold_marts_restatement_history_and_fdic_quarter_derivation() -> None:
    """Verify Stage 5 dbt Gold models for SEC (filing history vs canonical), FDIC ($000s/$ & strict YTD->Qtr), and CFPB (opaque IDs)."""
    _reset_all()
    with get_connection() as conn:
        with conn.cursor() as cur:
            # 1. Seed SEC company + two filing observations for the SAME reporting period (original 10-K vs restated 10-K/A)
            #    plus a bank filer lacking OperatingIncomeLoss
            cur.execute(
                """
                INSERT INTO silver.sec_companies (
                    cik, entity_name, primary_ticker, primary_exchange, sic, sic_description,
                    is_bank_or_financial, fiscal_year_end, state_of_incorporation,
                    record_hash, batch_id, bronze_row_id
                ) VALUES
                ('0000320193', 'Apple Inc.', 'AAPL', 'Nasdaq', '3571', 'ELECTRONIC COMPUTERS',
                 FALSE, '0928', 'CA', repeat('a', 64), 'b_sec_1', 1),
                ('0000019617', 'JPMORGAN CHASE & CO', 'JPM', 'NYSE', '6021', 'NATIONAL COMMERCIAL BANKS',
                 TRUE, '1231', 'DE', repeat('b', 64), 'b_sec_1', 2);
                """
            )
            cur.execute(
                """
                INSERT INTO silver.sec_company_facts (
                    fact_id, cik, taxonomy, concept, concept_label, unit, is_instant,
                    start_date, period_start_date_key, end_date, period_days, val_usd,
                    accn, fy, fp, form, filed_date, frame, record_hash, batch_id, bronze_row_id
                ) VALUES
                -- Apple FY2024 Revenues: original 10-K observation
                (md5('aapl_rev_orig'), '0000320193', 'us-gaap', 'RevenueFromContractWithCustomerExcludingAssessedTax',
                 'Revenue', 'USD', FALSE, '2023-10-01', '2023-10-01', '2024-09-28', 363, 391035000000.00,
                 '0000320193-24-000106', 2024, 'FY', '10-K', '2024-11-01', 'CY2024', repeat('1', 64), 'b_sec_1', 1),
                -- Apple FY2024 Revenues: amended 10-K/A restatement filed later
                (md5('aapl_rev_restated'), '0000320193', 'us-gaap', 'RevenueFromContractWithCustomerExcludingAssessedTax',
                 'Revenue', 'USD', FALSE, '2023-10-01', '2023-10-01', '2024-09-28', 363, 392500000000.00,
                 '0000320193-25-000012', 2024, 'FY', '10-K/A', '2025-01-15', 'CY2024', repeat('2', 64), 'b_sec_1', 2),
                -- Apple FY2024 NetIncomeLoss
                (md5('aapl_ni'), '0000320193', 'us-gaap', 'NetIncomeLoss',
                 'Net Income', 'USD', FALSE, '2023-10-01', '2023-10-01', '2024-09-28', 363, 93736000000.00,
                 '0000320193-24-000106', 2024, 'FY', '10-K', '2024-11-01', 'CY2024', repeat('3', 64), 'b_sec_1', 3),
                -- Apple FY2024 Assets (instant)
                (md5('aapl_assets'), '0000320193', 'us-gaap', 'Assets',
                 'Assets', 'USD', TRUE, NULL, '1900-01-01', '2024-09-28', NULL, 364980000000.00,
                 '0000320193-24-000106', 2024, 'FY', '10-K', '2024-11-01', 'CY2024Q3I', repeat('4', 64), 'b_sec_1', 4),
                -- JPM FY2024 RevenuesNetOfInterestExpense (no OperatingIncomeLoss)
                (md5('jpm_rev'), '0000019617', 'us-gaap', 'RevenuesNetOfInterestExpense',
                 'Revenues Net of Interest Expense', 'USD', FALSE, '2024-01-01', '2024-01-01', '2024-12-31', 365, 177556000000.00,
                 '0000019617-25-000270', 2024, 'FY', '10-K', '2025-02-14', 'CY2024', repeat('5', 64), 'b_sec_1', 5);
                """
            )

            # 2. Seed FDIC institution & financials:
            #    - Q1 2024 (2024-03-31): netinc_ytd_thousands = 10,000 -> netinc_qtr_thousands = 10,000
            #    - Q2 2024 (2024-06-30): netinc_ytd_thousands = 25,000 -> netinc_qtr_thousands = 15,000
            #    - Q4 2024 (2024-12-31) with Q3 MISSING: netinc_ytd_thousands = 60,000 -> netinc_qtr_thousands MUST BE NULL!
            cur.execute(
                """
                INSERT INTO silver.fdic_institutions (
                    cert, fed_rssd, institution_name, city, state_code, state_name,
                    is_active, bank_class, primary_regulator, record_hash, batch_id, bronze_row_id
                ) VALUES
                (628, 852218, 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', 'Ohio',
                 TRUE, 'N', 'OCC', repeat('c', 64), 'b_fdic_1', 1);
                """
            )
            cur.execute(
                """
                INSERT INTO silver.fdic_financials (
                    cert, rssdid, repdte, risdate, institution_name, city, state_code, is_active, bank_class,
                    asset_thousands, liab_thousands, eq_thousands, eqtot_thousands, dep_thousands,
                    netinc_ytd_thousands, intinc_ytd_thousands, eintexp_ytd_thousands,
                    roa_pct, roe_pct, nim_pct, cet1_ratio_pct, record_hash, batch_id, bronze_row_id
                ) VALUES
                (628, 852218, '2024-03-31', '2024-03-31', 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', TRUE, 'N',
                 3400000000, 3090000000, 309500000, 310000000, 2400000000,
                 10000, 40000, 15000, 1.25, 14.50, 2.80, 15.10, repeat('d', 64), 'b_fdic_1', 1),
                (628, 852218, '2024-06-30', '2024-06-30', 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', TRUE, 'N',
                 3450000000, 3135000000, 314500000, 315000000, 2420000000,
                 25000, 82000, 31000, 1.30, 15.00, 2.85, 15.30, repeat('e', 64), 'b_fdic_1', 2),
                (628, 852218, '2024-12-31', '2024-12-31', 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', TRUE, 'N',
                 3500000000, 3180000000, 319500000, 320000000, 2450000000,
                 60000, 165000, 62000, 1.35, 15.40, 2.90, 15.50, repeat('f', 64), 'b_fdic_1', 3);
                """
            )

            # 3. Seed CFPB complaints with both opaque alphanumeric ID and numeric string ID + null optional fields
            cur.execute(
                """
                INSERT INTO silver.cfpb_complaints (
                    complaint_id, date_received, received_date, date_sent_to_company,
                    product, sub_product, issue, sub_issue, company, state, zip_code,
                    company_response, timely, is_timely, record_hash, batch_id, bronze_row_id
                ) VALUES
                ('CFPB-OPAQUE_2025-ALPHA', '2025-05-10T14:00:00Z', '2025-05-10', NULL,
                 'Checking or savings account', NULL, 'Managing an account', NULL,
                 'JPMORGAN CHASE & CO.', NULL, NULL, 'In progress', NULL, NULL,
                 repeat('7', 64), 'b_cfpb_1', 1),
                ('33699001', '2025-05-12T09:00:00Z', '2025-05-12', '2025-05-13T09:00:00Z',
                 'Credit card', 'General-purpose credit card', 'Billing disputes', NULL,
                 'JPMORGAN CHASE & CO.', 'NY', '100XX', 'Closed with monetary relief', 'Yes', TRUE,
                 repeat('8', 64), 'b_cfpb_1', 2);
                """
            )
        conn.commit()

    run_res = run_dbt(["run", "--full-refresh"])
    assert run_res.returncode == 0, run_res.stdout + run_res.stderr

    test_res = run_dbt(["test"])
    assert test_res.returncode == 0, test_res.stdout + test_res.stderr

    with get_connection() as conn:
        with conn.cursor() as cur:
            # Verify Correction #1: Historical table retains BOTH original 10-K and restated 10-K/A observations
            cur.execute(
                """
                SELECT COUNT(*)
                FROM gold.fact_sec_filing_observations
                WHERE cik = '0000320193'
                  AND concept = 'RevenueFromContractWithCustomerExcludingAssessedTax';
                """
            )
            assert cur.fetchone()[0] == 2

            # While canonical table selects only the latest restated 10-K/A observation (392,500,000,000)
            cur.execute(
                """
                SELECT val_usd, selected_form, selected_accn, observation_version_count, has_restatement_or_comparative
                FROM gold.fact_sec_canonical_period_facts
                WHERE cik = '0000320193'
                  AND concept = 'RevenueFromContractWithCustomerExcludingAssessedTax';
                """
            )
            canon_row = cur.fetchone()
            assert float(canon_row[0]) == 392500000000.00
            assert canon_row[1] == "10-K/A"
            assert canon_row[2] == "0000320193-25-000012"
            assert canon_row[3] == 2
            assert canon_row[4] is True

            # Verify SEC summary mart: Apple has restated revenue; JPM has revenue via RevenuesNetOfInterestExpense and NULL operating_income_usd
            cur.execute(
                """
                SELECT cik, revenue_usd, revenue_concept, operating_income_usd, total_assets_usd
                FROM gold.sec_company_financial_summary
                ORDER BY cik ASC;
                """
            )
            sec_summaries = cur.fetchall()
            assert len(sec_summaries) == 2
            # JPM (0000019617)
            assert sec_summaries[0][0] == "0000019617"
            assert float(sec_summaries[0][1]) == 177556000000.00
            assert sec_summaries[0][2] == "RevenuesNetOfInterestExpense"
            assert sec_summaries[0][3] is None
            # Apple (0000320193)
            assert sec_summaries[1][0] == "0000320193"
            assert float(sec_summaries[1][1]) == 392500000000.00
            assert float(sec_summaries[1][4]) == 364980000000.00

            # Verify Correction #3: FDIC native $000s, scaled USD, EQ vs EQTOT, and strict YTD->Qtr derivation
            cur.execute(
                """
                SELECT repdte, eq_thousands, eq_usd, eqtot_thousands, eqtot_usd,
                       netinc_ytd_thousands, netinc_qtr_thousands, netinc_qtr_usd
                FROM gold.fact_fdic_bank_financials
                WHERE cert = 628
                ORDER BY repdte ASC;
                """
            )
            fdic_rows = cur.fetchall()
            assert len(fdic_rows) == 3
            # Q1: qtr == ytd == 10,000 ($10,000,000)
            assert fdic_rows[0][1] == 309500000 and int(fdic_rows[0][2]) == 309500000000
            assert fdic_rows[0][3] == 310000000 and int(fdic_rows[0][4]) == 310000000000
            assert fdic_rows[0][6] == 10000 and int(fdic_rows[0][7]) == 10000000
            # Q2: qtr == 25,000 - 10,000 == 15,000 ($15,000,000)
            assert fdic_rows[1][6] == 15000 and int(fdic_rows[1][7]) == 15000000
            # Q4 (with Q3 missing): qtr MUST BE NULL!
            assert fdic_rows[2][5] == 60000
            assert fdic_rows[2][6] is None and fdic_rows[2][7] is None

            # Verify Correction #2: CFPB opaque complaint_id and trends mart
            cur.execute(
                """
                SELECT complaint_id, is_in_progress, is_monetary_relief, days_to_send_to_company
                FROM gold.fact_cfpb_complaints
                ORDER BY complaint_id ASC;
                """
            )
            cfpb_rows = cur.fetchall()
            assert cfpb_rows[0] == ("33699001", False, True, 1)
            assert cfpb_rows[1] == ("CFPB-OPAQUE_2025-ALPHA", True, False, None)

