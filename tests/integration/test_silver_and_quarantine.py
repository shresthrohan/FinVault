"""Integration tests for Phase 3 validation, quarantine, Silver standardization, and reconciliation."""

from pathlib import Path

from ingestion.batch_manager import BatchManager
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.fx_rates import sync_fx_rates_to_db
from ingestion.loaders.bronze_loader import ingest_csv_to_bronze
from ingestion.loaders.silver_loader import validate_and_load_silver
from ingestion.sources.generator import GenerationConfig, generate_datasets
from ingestion.sources.schemas import (
    ALLOWED_CURRENCIES,
    ALLOWED_PAYMENT_METHODS,
    ALLOWED_TRANSACTION_STATUSES,
    DATASET_ORDER,
    SOURCE_SCHEMAS,
)


def _reset_all_tables() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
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


def test_silver_and_quarantine_reconcile_exactly_with_bronze(tmp_path: Path) -> None:
    _reset_all_tables()
    data_dir = tmp_path / "small"
    manifest = generate_datasets(
        GenerationConfig(profile="small", seed=42, clean=False, include_incremental=True),
        data_dir,
    )

    mgr = BatchManager()
    with get_connection() as conn:
        sync_fx_rates_to_db(conn)
        conn.commit()

        batch_ids: dict[str, str] = {}
        silver_results = {}
        for ds in DATASET_ORDER:
            bronze_res = ingest_csv_to_bronze(
                conn=conn,
                source_name=ds,
                file_path=data_dir / SOURCE_SCHEMAS[ds].filename,
                batch_manager=mgr,
                finalize_bronze_only=False,
            )
            batch_ids[ds] = bronze_res.batch_id
            silver_res = validate_and_load_silver(
                conn=conn,
                source_name=ds,
                batch_id=bronze_res.batch_id,
                batch_manager=mgr,
            )
            silver_results[ds] = silver_res

            # Exact reconciliation: Bronze == Silver accepted + Quarantined
            assert silver_res.rows_received == manifest["datasets"][ds]["total_rows"]
            assert silver_res.rows_accepted + silver_res.rows_rejected == silver_res.rows_received
            assert silver_res.rows_rejected > 0
            assert silver_res.status == "PARTIALLY_SUCCEEDED"

            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM bronze.{ds} WHERE batch_id = %s;", (bronze_res.batch_id,))
                bronze_count = cur.fetchone()[0]
                cur.execute(f"SELECT COUNT(*) FROM silver.{ds} WHERE batch_id = %s;", (bronze_res.batch_id,))
                silver_count = cur.fetchone()[0]
                cur.execute(
                    "SELECT COUNT(DISTINCT source_row_number) FROM quarantine.validation_issues WHERE batch_id = %s;",
                    (bronze_res.batch_id,),
                )
                quarantine_count = cur.fetchone()[0]

            assert bronze_count == silver_count + quarantine_count

        # Verify expected failure rule codes were detected in quarantine.validation_issues
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT failed_rule_code FROM quarantine.validation_issues;")
            detected_codes = {row[0] for row in cur.fetchall()}

        expected_codes = {
            "DQ_NULL_REQUIRED",
            "DQ_MALFORMED_ID",
            "DQ_INVALID_DATE",
            "DQ_INVALID_TYPE",
            "DQ_INVALID_CURRENCY",
            "DQ_INVALID_ENUM",
            "DQ_INVALID_AMOUNT",
            "DQ_ORPHAN_FK",
            "DQ_DUPLICATE_KEY",
        }
        assert expected_codes.issubset(detected_codes)

        # Verify normalized Silver data obeys all domain contracts and alias normalization
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT currency FROM silver.transactions;")
            assert {r[0] for r in cur.fetchall()}.issubset(ALLOWED_CURRENCIES)

            cur.execute("SELECT DISTINCT payment_method FROM silver.transactions;")
            assert {r[0] for r in cur.fetchall()}.issubset(ALLOWED_PAYMENT_METHODS)

            cur.execute("SELECT DISTINCT transaction_status FROM silver.transactions;")
            assert {r[0] for r in cur.fetchall()}.issubset(ALLOWED_TRANSACTION_STATUSES)

            # Check normalized whitespace/casing rows were accepted into Silver (e.g., wire_transfer -> WIRE)
            cur.execute("SELECT COUNT(*) FROM silver.transactions WHERE is_late_arrival = TRUE;")
            assert cur.fetchone()[0] == silver_results["transactions"].late_arrival_count > 0

            # Raw dirty records remain untouched in Bronze
            cur.execute("SELECT COUNT(*) FROM bronze.transactions WHERE amount = 'N/A';")
            assert cur.fetchone()[0] > 0

            # Verify incremental batch loads cleanly & preserves both customer versions in silver.customers
        inc_dir = data_dir / "incremental"
        for ds in DATASET_ORDER:
            inc_bronze = ingest_csv_to_bronze(
                conn=conn,
                source_name=ds,
                file_path=inc_dir / SOURCE_SCHEMAS[ds].filename,
                batch_manager=mgr,
                incremental=True,
                finalize_bronze_only=False,
            )
            inc_silver = validate_and_load_silver(
                conn=conn,
                source_name=ds,
                batch_id=inc_bronze.batch_id,
                batch_manager=mgr,
            )
            assert inc_silver.rows_accepted + inc_silver.rows_rejected == inc_silver.rows_received

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM (
                    SELECT customer_id
                    FROM silver.customers
                    GROUP BY customer_id
                    HAVING COUNT(*) > 1
                ) multi_ver;
                """
            )
            assert cur.fetchone()[0] >= 1
