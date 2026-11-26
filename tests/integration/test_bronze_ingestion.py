"""Integration tests for Phase 2 Bronze ingestion, batch metadata, and idempotency."""

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from ingestion.batch_manager import BatchManager
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.fx_rates import sync_fx_rates_to_db
from ingestion.loaders.bronze_loader import ingest_csv_to_bronze
from ingestion.readers.csv_reader import CsvValidationError
from ingestion.sources.generator import GenerationConfig, generate_datasets
from ingestion.sources.schemas import DATASET_ORDER, SOURCE_SCHEMAS


def _reset_warehouse_tables() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    meta.source_watermarks,
                    meta.ingestion_batches
                CASCADE;
                """
            )
        conn.commit()


def test_bronze_ingestion_preserves_raw_values_and_is_idempotent(tmp_path: Path) -> None:
    _reset_warehouse_tables()
    data_dir = tmp_path / "small"
    manifest = generate_datasets(GenerationConfig(profile="small", seed=42, clean=False), data_dir)

    mgr = BatchManager()
    with get_connection() as conn:
        sync_fx_rates_to_db(conn)
        conn.commit()

        first_results = {}
        for ds in DATASET_ORDER:
            res = ingest_csv_to_bronze(
                conn=conn,
                source_name=ds,
                file_path=data_dir / SOURCE_SCHEMAS[ds].filename,
                batch_manager=mgr,
                finalize_bronze_only=True,
            )
            first_results[ds] = res
            assert res.skipped_duplicate is False
            assert res.status == "SUCCEEDED"
            assert res.rows_loaded == manifest["datasets"][ds]["total_rows"]

        # Verify raw dirty strings (whitespace/lowercase/negative amounts/N/A) are untouched in Bronze.
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM bronze.transactions
                WHERE batch_id = %s
                  AND currency <> UPPER(BTRIM(currency));
                """,
                (first_results["transactions"].batch_id,),
            )
            assert cur.fetchone()[0] > 0

            cur.execute(
                """
                SELECT COUNT(*)
                FROM bronze.transactions
                WHERE batch_id = %s
                  AND amount IN ('N/A', 'NOT_A_NUMBER', '-125.50', '');
                """,
                (first_results["transactions"].batch_id,),
            )
            assert cur.fetchone()[0] > 0

        # Re-ingesting identical files must be idempotent and skip duplicates.
        for ds in DATASET_ORDER:
            repeat = ingest_csv_to_bronze(
                conn=conn,
                source_name=ds,
                file_path=data_dir / SOURCE_SCHEMAS[ds].filename,
                batch_manager=mgr,
                finalize_bronze_only=True,
            )
            assert repeat.skipped_duplicate is True
            assert repeat.status == "DUPLICATE_SKIPPED"
            assert repeat.rows_loaded == 0

            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM bronze.{ds};")
                assert cur.fetchone()[0] == manifest["datasets"][ds]["total_rows"]


def test_missing_required_column_is_rejected_and_logged(tmp_path: Path) -> None:
    _reset_warehouse_tables()
    bad_csv = tmp_path / "transactions.csv"
    pd.DataFrame(
        {
            "transaction_id": ["TXN-00000001"],
            "customer_id": ["CUST-000001"],
            # Missing account_id, amount, etc.
        }
    ).to_csv(bad_csv, index=False)

    with get_connection() as conn:
        with pytest.raises(CsvValidationError, match="missing required columns"):
            ingest_csv_to_bronze(conn=conn, source_name="transactions", file_path=bad_csv)

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, error_summary
                FROM meta.ingestion_batches
                WHERE source_name = 'transactions'
                ORDER BY started_at DESC
                LIMIT 1;
                """
            )
            row = cur.fetchone()
            assert row is not None
            assert row[0] == "FAILED"
            assert "missing required columns" in row[1]

            cur.execute("SELECT COUNT(*) FROM bronze.transactions;")
            assert cur.fetchone()[0] == 0

            cur.execute("SELECT COUNT(*) FROM meta.source_watermarks WHERE source_name = 'transactions';")
            assert cur.fetchone()[0] == 0


def test_failed_batch_retry_cleans_up_and_does_not_advance_watermark_until_success(tmp_path: Path) -> None:
    _reset_warehouse_tables()
    data_dir = tmp_path / "small"
    generate_datasets(GenerationConfig(profile="small", seed=42, clean=True), data_dir)
    txn_path = data_dir / "transactions.csv"

    mgr = BatchManager()
    with get_connection() as conn:
        with patch("ingestion.loaders.bronze_loader._copy_chunk_to_bronze", side_effect=RuntimeError("Simulated I/O drop")):
            with pytest.raises(RuntimeError, match="Simulated I/O drop"):
                ingest_csv_to_bronze(conn=conn, source_name="transactions", file_path=txn_path, batch_manager=mgr)

        wm_after_fail, _ = mgr.get_watermark(conn, "transactions")
        assert wm_after_fail is None

        # Retry succeeds cleanly with zero duplicate records.
        retry_res = ingest_csv_to_bronze(conn=conn, source_name="transactions", file_path=txn_path, batch_manager=mgr)
        assert retry_res.status == "SUCCEEDED"
        assert retry_res.rows_loaded == 2_500

        wm_after_success, _ = mgr.get_watermark(conn, "transactions")
        assert wm_after_success is not None

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM bronze.transactions;")
            assert cur.fetchone()[0] == 2_500
            cur.execute("SELECT COUNT(*) FROM meta.ingestion_batches WHERE source_name = 'transactions' AND status = 'FAILED';")
            assert cur.fetchone()[0] == 0
