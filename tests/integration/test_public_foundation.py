"""Integration tests for Stage 1 public data foundation, DDL migration, and granular upsert accounting."""

from __future__ import annotations

from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import psycopg
import pytest

from ingestion.batch_manager import BatchManager
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.public_ingestor import (
    RAW_PAYLOAD_KEY,
    compute_record_hash,
    ingest_api_records_to_bronze,
    validate_and_load_public_silver,
)
from ingestion.sources.public_schemas import PUBLIC_DATASET_ORDER, PUBLIC_SOURCE_SCHEMAS
from ingestion.sources.schemas import DATASET_ORDER
from ingestion.validators.rules import (
    FailureTracker,
    ValidationOutcome,
    build_issues_frame,
    missing_required_mask,
    parse_timestamps,
    summarize_failure_counts,
)


def _cleanup_public_test_rows() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.sec_company_facts,
                    silver.sec_companies,
                    silver.fdic_financials,
                    silver.fdic_institutions,
                    silver.cfpb_complaints,
                    bronze.sec_companyfacts,
                    bronze.sec_submissions,
                    bronze.fdic_financials,
                    bronze.fdic_institutions,
                    bronze.cfpb_complaints
                CASCADE;
                """
            )
            cur.execute(
                "DELETE FROM meta.source_watermarks WHERE source_name = ANY(%s);",
                (list(PUBLIC_DATASET_ORDER),),
            )
            cur.execute(
                "DELETE FROM meta.ingestion_batches WHERE source_name = ANY(%s);",
                (list(PUBLIC_DATASET_ORDER),),
            )
            cur.execute(
                """
                UPDATE meta.source_registry
                SET last_successful_batch_id = NULL,
                    last_successful_ingested_at = NULL
                WHERE source_name = ANY(%s);
                """,
                (list(PUBLIC_DATASET_ORDER),),
            )
        conn.commit()


def _sample_cfpb_validator(
    df: pd.DataFrame,
    batch_id: str,
    _conn: psycopg.Connection,
    watermark_cutoff: datetime | None,
) -> ValidationOutcome:
    """Minimal CFPB validator exercising Stage 1 Silver/Quarantine foundation."""
    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = FailureTracker(n)
    schema = PUBLIC_SOURCE_SCHEMAS["cfpb_complaints"]

    tracker.record(
        missing_required_mask(df, schema.required_columns),
        "CFPB_MISSING_REQUIRED",
        "Required CFPB complaint field missing",
        "COMPLETENESS",
        "One or more required CFPB fields are null or blank.",
    )
    dt_rec = parse_timestamps(df["date_received"])
    tracker.record(
        dt_rec.isna(),
        "CFPB_INVALID_TIMESTAMP",
        "Invalid date_received timestamp",
        "VALIDITY",
        "date_received is not a valid ISO-8601 timestamp.",
    )

    cid = df["complaint_id"].fillna("").astype(str).str.strip()
    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = cid.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "CFPB_DUPLICATE_COMPLAINT_ID",
        "Duplicate complaint_id in batch",
        "UNIQUENESS",
        "Duplicate complaint_id within the same batch.",
    )

    acc = ~tracker.failed
    dt_sent = parse_timestamps(df["date_sent_to_company"])
    timely_norm = df.loc[acc, "timely"].fillna("").astype(str).str.strip().replace({"": None})
    is_timely = timely_norm.map({"Yes": True, "No": False})

    late_flags = np.zeros(int(acc.sum()), dtype=bool)
    if watermark_cutoff is not None and acc.any():
        late_flags = (dt_rec.loc[acc] < pd.Timestamp(watermark_cutoff)).to_numpy()

    def _opt_str(col: str) -> np.ndarray:
        return df.loc[acc, col].fillna("").astype(str).str.strip().replace({"": None}).to_numpy(dtype=object)

    row_hashes = [
        compute_record_hash(
            {
                "complaint_id": c_val,
                "date_received": str(dr_val),
                "product": p_val,
                "issue": i_val,
                "company": co_val,
                "company_response": cr_val,
                "timely": t_val,
            }
        )
        for c_val, dr_val, p_val, i_val, co_val, cr_val, t_val in zip(
            cid.loc[acc].tolist(),
            dt_rec.loc[acc].tolist(),
            df.loc[acc, "product"].astype(str).str.strip().tolist(),
            df.loc[acc, "issue"].astype(str).str.strip().tolist(),
            df.loc[acc, "company"].astype(str).str.strip().tolist(),
            _opt_str("company_response").tolist(),
            timely_norm.tolist(),
        )
    ]

    accepted_df = pd.DataFrame(
        {
            "complaint_id": cid.loc[acc].to_numpy(dtype=object),
            "date_received": dt_rec.loc[acc].to_numpy(),
            "received_date": dt_rec.loc[acc].dt.date.to_numpy(),
            "date_sent_to_company": dt_sent.loc[acc].to_numpy(),
            "product": df.loc[acc, "product"].astype(str).str.strip().to_numpy(dtype=object),
            "sub_product": _opt_str("sub_product"),
            "issue": df.loc[acc, "issue"].astype(str).str.strip().to_numpy(dtype=object),
            "sub_issue": _opt_str("sub_issue"),
            "company": df.loc[acc, "company"].astype(str).str.strip().to_numpy(dtype=object),
            "state": _opt_str("state"),
            "zip_code": _opt_str("zip_code"),
            "tags": _opt_str("tags"),
            "consumer_consent_provided": _opt_str("consumer_consent_provided"),
            "submitted_via": _opt_str("submitted_via"),
            "company_response": _opt_str("company_response"),
            "company_public_response": _opt_str("company_public_response"),
            "timely": timely_norm.to_numpy(dtype=object),
            "is_timely": [None if pd.isna(v) else bool(v) for v in is_timely.tolist()],
            "consumer_disputed": _opt_str("consumer_disputed"),
            "complaint_what_happened": _opt_str("complaint_what_happened"),
            "is_late_arrival": late_flags,
            "record_hash": np.asarray(row_hashes, dtype=object),
            "batch_id": batch_id,
            "bronze_row_id": df.loc[acc, "bronze_row_id"].to_numpy(dtype=np.int64),
        }
    )
    counts = summarize_failure_counts(tracker)
    counts["duplicate_count"] = int(np.sum(tracker.rule_code[tracker.failed] == "CFPB_DUPLICATE_COMPLAINT_ID"))
    counts["null_failure_count"] = int(np.sum(tracker.rule_code[tracker.failed] == "CFPB_MISSING_REQUIRED"))
    counts["invalid_format_count"] = int(np.sum(tracker.rule_code[tracker.failed] == "CFPB_INVALID_TIMESTAMP"))
    return ValidationOutcome(
        source_name="cfpb_complaints",
        accepted_df=accepted_df,
        issues_df=build_issues_frame(df, tracker, batch_id, "cfpb_complaints", "complaint_id"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=int(late_flags.sum()),
        **counts,
    )


def test_ddl_migration_idempotency_source_registry_and_table_contracts() -> None:
    executed_first = ensure_warehouse_ddl()
    executed_second = ensure_warehouse_ddl()
    assert "005_public_data_sources.sql" in executed_first
    assert executed_first == executed_second

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT source_name, data_origin, source_type, gold_model, explorer_supported
                FROM meta.source_registry
                ORDER BY source_name;
                """
            )
            registry_rows = {r[0]: r[1:] for r in cur.fetchall()}

            assert set(registry_rows) == set(DATASET_ORDER) | set(PUBLIC_DATASET_ORDER)
            for syn in DATASET_ORDER:
                assert registry_rows[syn][0] == "SYNTHETIC_DEMO"
                assert registry_rows[syn][1] == "CSV"
            for pub in PUBLIC_DATASET_ORDER:
                assert registry_rows[pub][0] == "REAL_PUBLIC"
                assert registry_rows[pub][1] == "PUBLIC_API"

            assert registry_rows["sec_companyfacts"][2] == "gold.fact_sec_filing_observations"
            assert registry_rows["sec_companyfacts"][3] is True
            assert registry_rows["fdic_financials"][3] is True
            assert registry_rows["cfpb_complaints"][3] is True
            assert registry_rows["sec_submissions"][3] is False
            assert registry_rows["fdic_institutions"][3] is False

            # Verify SEC observation composite PK retains comparative observations across filings
            cur.execute(
                """
                INSERT INTO silver.sec_companies (cik, entity_name, record_hash, batch_id, bronze_row_id)
                VALUES ('0000320193', 'Apple Inc.', %s, 'b_sec_test', 1)
                ON CONFLICT (cik) DO NOTHING;
                """,
                ("a" * 64,),
            )
            for idx, accn in enumerate(("0000320193-25-000079", "0000320193-26-000026"), start=1):
                cur.execute(
                    """
                    INSERT INTO silver.sec_company_facts (
                        fact_id, cik, taxonomy, concept, unit, is_instant,
                        start_date, period_start_date_key, end_date, val_usd,
                        accn, fy, fp, form, filed_date, record_hash, batch_id, bronze_row_id
                    ) VALUES (
                        %s, '0000320193', 'us-gaap', 'Revenues', 'USD', FALSE,
                        '2024-09-29', '2024-09-29', '2025-09-27', 416161000000.00,
                        %s, %s, 'FY', '10-K', '2025-11-01', %s, 'b_sec_test', %s
                    );
                    """,
                    (f"{idx:032d}", accn, 2024 + idx, f"{idx}" * 64, idx),
                )
            cur.execute("SELECT COUNT(*) FROM silver.sec_company_facts WHERE cik = '0000320193';")
            assert cur.fetchone()[0] == 2

            # Verify FDIC financials stores both eq_thousands and eqtot_thousands
            cur.execute(
                """
                INSERT INTO silver.fdic_financials (
                    cert, repdte, institution_name, is_active,
                    asset_thousands, liab_thousands, eq_thousands, eqtot_thousands,
                    record_hash, batch_id, bronze_row_id
                ) VALUES (
                    628, '2026-09-30', 'JPMorgan Chase Bank, N.A.', TRUE,
                    4174631000, 3843018000, 331583000, 331613000,
                    %s, 'b_fdic_test', 1
                );
                """,
                ("b" * 64,),
            )
            cur.execute(
                "SELECT eq_thousands, eqtot_thousands FROM silver.fdic_financials WHERE cert = 628 AND repdte = %s;",
                (date(2026, 9, 30),),
            )
            assert cur.fetchone() == (331583000, 331613000)

        conn.rollback()


def test_granular_upsert_accounting_opaque_cfpb_ids_and_failed_batch_watermark_safety() -> None:
    _cleanup_public_test_rows()
    mgr = BatchManager()
    wm_batch_1 = datetime(2026, 11, 20, 22, 0, 0, tzinfo=timezone.utc)
    wm_batch_2 = datetime(2026, 11, 24, 22, 0, 0, tzinfo=timezone.utc)

    initial_records = [
        {
            "complaint_id": "CFPB-OPAQUE-0001",  # Opaque non-numeric ID must be accepted!
            "date_received": "2026-11-19T15:30:00.000Z",
            "product": "Checking or savings account",
            "issue": "Managing an account",
            "company": "JPMORGAN CHASE & CO.",
            "company_response": "In progress",
            "timely": None,
            RAW_PAYLOAD_KEY: {"complaint_id": "CFPB-OPAQUE-0001", "status": "v1"},
        },
        {
            "complaint_id": "33624989",
            "date_received": "2026-11-20T22:00:00.000Z",
            "product": "Credit card",
            "issue": "Billing disputes",
            "company": "CITIBANK, N.A.",
            "company_response": "Closed with explanation",
            "timely": "Yes",
            RAW_PAYLOAD_KEY: {"complaint_id": "33624989", "status": "v1"},
        },
        {
            # Malformed timestamp -> quarantined
            "complaint_id": "BAD-TS-999",
            "date_received": "NOT-A-DATE",
            "product": "Credit card",
            "issue": "Other",
            "company": "ACME BANK",
            RAW_PAYLOAD_KEY: {"complaint_id": "BAD-TS-999", "date_received": "NOT-A-DATE"},
        },
    ]

    with get_connection() as conn:
        b1 = ingest_api_records_to_bronze(
            conn,
            "cfpb_complaints",
            initial_records,
            source_endpoint="https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
            batch_manager=mgr,
            incremental=False,
            watermark_to=wm_batch_1,
            rows_fetched=5,
        )
        assert b1.skipped_duplicate is False
        assert b1.rows_fetched == 5
        assert b1.rows_loaded == 3

        s1 = validate_and_load_public_silver(
            conn,
            "cfpb_complaints",
            b1.batch_id,
            validator_fn=_sample_cfpb_validator,
            batch_manager=mgr,
            watermark_cursor="1763676000000_33624989",
        )
        assert s1.status == "PARTIALLY_SUCCEEDED"
        assert s1.rows_received == 3
        assert s1.rows_accepted == 2
        assert s1.rows_rejected == 1
        assert s1.rows_inserted == 2
        assert s1.rows_updated == 0
        assert s1.rows_unchanged == 0

        # Duplicate API payload is skipped idempotently
        dup = ingest_api_records_to_bronze(
            conn,
            "cfpb_complaints",
            initial_records,
            source_endpoint="https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
            batch_manager=mgr,
        )
        assert dup.skipped_duplicate is True
        assert dup.status == "DUPLICATE_SKIPPED"

        # Batch 2: 1 unchanged ("33624989"), 1 updated ("CFPB-OPAQUE-0001" -> Closed), 1 new ("33625000")
        second_records = [
            {
                "complaint_id": "CFPB-OPAQUE-0001",
                "date_received": "2026-11-19T15:30:00.000Z",
                "product": "Checking or savings account",
                "issue": "Managing an account",
                "company": "JPMORGAN CHASE & CO.",
                "company_response": "Closed with monetary relief",
                "timely": "Yes",
                RAW_PAYLOAD_KEY: {"complaint_id": "CFPB-OPAQUE-0001", "status": "v2"},
            },
            initial_records[1],
            {
                "complaint_id": "33625000",
                "date_received": "2026-11-24T22:00:00.000Z",
                "product": "Mortgage",
                "issue": "Applying for a mortgage",
                "company": "WELLS FARGO & COMPANY",
                "company_response": "In progress",
                "timely": None,
                RAW_PAYLOAD_KEY: {"complaint_id": "33625000", "status": "v1"},
            },
        ]

        b2 = ingest_api_records_to_bronze(
            conn,
            "cfpb_complaints",
            second_records,
            source_endpoint="https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
            batch_manager=mgr,
            incremental=True,
            watermark_from=wm_batch_1,
            watermark_to=wm_batch_2,
        )
        s2 = validate_and_load_public_silver(
            conn,
            "cfpb_complaints",
            b2.batch_id,
            validator_fn=_sample_cfpb_validator,
            batch_manager=mgr,
            watermark_cursor="1764021600000_33625000",
        )
        assert s2.status == "SUCCEEDED"
        assert (s2.rows_inserted, s2.rows_updated, s2.rows_unchanged) == (1, 1, 1)

        # Verify DB metadata in ingestion_batches, quality_run_metrics, source_registry, and source_watermarks
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT data_origin, rows_inserted, rows_updated, rows_unchanged
                FROM meta.ingestion_batches
                WHERE batch_id = %s;
                """,
                (b2.batch_id,),
            )
            assert cur.fetchone() == ("REAL_PUBLIC", 1, 1, 1)

            cur.execute(
                """
                SELECT rows_inserted, rows_updated, rows_unchanged
                FROM meta.quality_run_metrics
                WHERE batch_id = %s;
                """,
                (b2.batch_id,),
            )
            assert cur.fetchone() == (1, 1, 1)

            cur.execute(
                """
                SELECT last_successful_batch_id, last_successful_ingested_at
                FROM meta.source_registry
                WHERE source_name = 'cfpb_complaints';
                """
            )
            reg_batch, reg_ts = cur.fetchone()
            assert reg_batch == b2.batch_id
            assert reg_ts is not None

        wm_val, wm_cursor, lb_days = mgr.get_watermark_state(conn, "cfpb_complaints")
        assert wm_val == wm_batch_2
        assert wm_cursor == "1764021600000_33625000"
        assert lb_days == 21

        # Simulate a FAILED Batch 3 with a future watermark -> watermark & source_registry MUST NOT advance!
        future_wm = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)
        b3 = ingest_api_records_to_bronze(
            conn,
            "cfpb_complaints",
            [
                {
                    "complaint_id": "33999999",
                    "date_received": "2026-12-10T00:00:00.000Z",
                    "product": "Credit card",
                    "issue": "Fees",
                    "company": "FAIL BANK",
                }
            ],
            source_endpoint="https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
            batch_manager=mgr,
            incremental=True,
            watermark_to=future_wm,
        )

        def exploding_validator(*_args, **_kwargs) -> ValidationOutcome:
            raise RuntimeError("Simulated downstream Silver failure")

        with pytest.raises(RuntimeError, match="Simulated downstream Silver failure"):
            validate_and_load_public_silver(
                conn,
                "cfpb_complaints",
                b3.batch_id,
                validator_fn=exploding_validator,
                batch_manager=mgr,
                watermark_cursor="9999999999999_33999999",
            )

        wm_after_fail, cursor_after_fail, _ = mgr.get_watermark_state(conn, "cfpb_complaints")
        assert wm_after_fail == wm_batch_2
        assert cursor_after_fail == "1764021600000_33625000"

        with conn.cursor() as cur:
            cur.execute(
                "SELECT last_successful_batch_id FROM meta.source_registry WHERE source_name = 'cfpb_complaints';"
            )
            assert cur.fetchone()[0] == b2.batch_id
            cur.execute(
                "SELECT status FROM meta.ingestion_batches WHERE batch_id = %s;",
                (b3.batch_id,),
            )
            assert cur.fetchone()[0] == "FAILED"

    _cleanup_public_test_rows()
