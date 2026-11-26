"""Integration tests for Stage 2 SEC EDGAR Bronze/Silver/Quarantine ingestion, watermarks, and live API sync."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import os

import httpx
import pytest

from ingestion.adapters.sec_edgar import ADAPTER, commit_sec_watermarks
from ingestion.batch_manager import BatchManager
from ingestion.clients.sec_edgar import SecEdgarClient
from ingestion.config import Settings, get_settings
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.http_client import ResilientHttpClient
from ingestion.public_ingestor import (
    ingest_api_records_to_bronze,
    validate_and_load_public_silver,
)
from ingestion.validators.rules import ValidationOutcome

SEC_SOURCES = ["sec_submissions", "sec_companyfacts"]


def _cleanup_sec_rows() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.sec_company_facts,
                    silver.sec_companies,
                    bronze.sec_companyfacts,
                    bronze.sec_submissions
                CASCADE;
                """
            )
            cur.execute(
                "DELETE FROM meta.source_watermarks WHERE source_name = ANY(%s);",
                (SEC_SOURCES,),
            )
            cur.execute(
                "DELETE FROM meta.ingestion_batches WHERE source_name = ANY(%s);",
                (SEC_SOURCES,),
            )
            cur.execute(
                """
                UPDATE meta.source_registry
                SET last_successful_batch_id = NULL,
                    last_successful_ingested_at = NULL
                WHERE source_name = ANY(%s);
                """,
                (SEC_SOURCES,),
            )
        conn.commit()


def test_sec_amendments_comparative_fy_missing_concepts_quarantine_and_watermark_control() -> None:
    _cleanup_sec_rows()
    try:
        # Batch 1 fixtures:
        # - Corporate (0001018724, Amazon-like: has OperatingIncomeLoss & Assets, NO Liabilities)
        #   with comparative multi-year FY25 & FY26 facts sharing fy=2026 inside one 10-K,
        #   plus malformed/negative-Assets rows to verify quarantine without poisoning watermarks.
        # - Bank (0000019617, JPM-like: has RevenuesNetOfInterestExpense & NoninterestExpense,
        #   NO OperatingIncomeLoss, negative OperatingCashFlow).
        sub_corp_v1 = {
            "cik": "0001018724",
            "name": "AMAZON COM INC",
            "entityType": "operating",
            "sic": "5961",
            "sicDescription": "Retail-Catalog & Mail-Order Houses",
            "tickers": ["AMZN"],
            "exchanges": ["Nasdaq"],
            "fiscalYearEnd": "1231",
            "stateOfIncorporation": "DE",
            "category": "Large accelerated filer",
            "filings": {
                "recent": {
                    "form": ["10-K"],
                    "filingDate": ["2026-02-06"],
                    "accessionNumber": ["0001018724-26-000004"],
                }
            },
        }
        sub_bank_v1 = {
            "cik": "0000019617",
            "name": "JPMORGAN CHASE & CO",
            "entityType": "operating",
            "sic": "6021",
            "sicDescription": "National Commercial Banks",
            "tickers": ["JPM", "JPM-PC"],
            "exchanges": ["NYSE", "NYSE"],
            "fiscalYearEnd": "1231",
            "stateOfIncorporation": "DE",
            "category": "Large accelerated filer",
            "filings": {
                "recent": {
                    "form": ["10-K"],
                    "filingDate": ["2026-02-15"],
                    "accessionNumber": ["0000019617-26-000012"],
                }
            },
        }

        cf_corp_v1 = {
            "cik": 1018724,
            "entityName": "AMAZON COM INC",
            "facts": {
                "us-gaap": {
                    "RevenueFromContractWithCustomerExcludingAssessedTax": {
                        "label": "Revenue",
                        "units": {
                            "USD": [
                                {
                                    "start": "2024-01-01",
                                    "end": "2024-12-31",
                                    "val": 637959000000,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                    "frame": "CY2024",
                                },
                                {
                                    "start": "2025-01-01",
                                    "end": "2025-12-31",
                                    "val": 702000000000,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                    "frame": "CY2025",
                                },
                            ]
                        },
                    },
                    "OperatingIncomeLoss": {
                        "label": "Operating Income",
                        "units": {
                            "USD": [
                                {
                                    "start": "2025-01-01",
                                    "end": "2025-12-31",
                                    "val": 68500000000,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                    "frame": "CY2025",
                                }
                            ]
                        },
                    },
                    "Assets": {
                        "label": "Assets",
                        "units": {
                            "USD": [
                                {
                                    "end": "2025-12-31",
                                    "val": 624894000000,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                },
                                {
                                    # Bad negative Assets with bogus future filed date -> quarantined & ignored by watermark!
                                    "end": "2025-09-30",
                                    "val": -999,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2029-12-31",
                                },
                                {
                                    # Malformed accn -> quarantined
                                    "end": "2025-06-30",
                                    "val": 500000000000,
                                    "accn": "BAD-ACCN",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                },
                            ]
                        },
                    },
                }
            },
        }

        cf_bank_v1 = {
            "cik": 19617,
            "entityName": "JPMORGAN CHASE & CO",
            "facts": {
                "us-gaap": {
                    "RevenuesNetOfInterestExpense": {
                        "label": "Revenues Net of Interest Expense",
                        "units": {
                            "USD": [
                                {
                                    "start": "2025-01-01",
                                    "end": "2025-12-31",
                                    "val": 182447000000,
                                    "accn": "0000019617-26-000012",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-15",
                                    "frame": "CY2025",
                                }
                            ]
                        },
                    },
                    "NetCashProvidedByUsedInOperatingActivities": {
                        "label": "Operating Cash Flows",
                        "units": {
                            "USD": [
                                {
                                    "start": "2025-01-01",
                                    "end": "2025-12-31",
                                    "val": -42100000000,
                                    "accn": "0000019617-26-000012",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-15",
                                }
                            ]
                        },
                    },
                }
            },
        }

        state = {"phase": 1, "cf_calls": []}

        # Phase 2 fixtures:
        # - Bank (0000019617) has NO new filing past watermark -> companyfacts MUST BE SKIPPED!
        # - Corporate (0001018724) files a 10-K/A restatement (0001018724-26-000099) on 2026-03-20
        #   plus an out-of-order late-arriving Q3 10-Q (filed 2026-03-12) + frame enrichment on original Assets!
        sub_corp_v2 = {
            **sub_corp_v1,
            "filings": {
                "recent": {
                    "form": ["10-K/A", "10-K"],
                    "filingDate": ["2026-03-20", "2026-02-06"],
                    "accessionNumber": ["0001018724-26-000099", "0001018724-26-000004"],
                }
            },
        }
        cf_corp_v2 = {
            "cik": 1018724,
            "entityName": "AMAZON COM INC",
            "facts": {
                "us-gaap": {
                    "RevenueFromContractWithCustomerExcludingAssessedTax": {
                        "label": "Revenue",
                        "units": {
                            "USD": [
                                # Unchanged original 2025 row (within lookback=45d)
                                {
                                    "start": "2025-01-01",
                                    "end": "2025-12-31",
                                    "val": 702000000000,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                    "frame": "CY2025",
                                },
                                # New 10-K/A restatement for the SAME period (2025-01-01..2025-12-31)
                                {
                                    "start": "2025-01-01",
                                    "end": "2025-12-31",
                                    "val": 703500000000,
                                    "accn": "0001018724-26-000099",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K/A",
                                    "filed": "2026-03-20",
                                    "frame": "CY2025",
                                },
                                # Out-of-order Q3 10-Q/A filed 2026-02-10 (earlier than prior 2026-02-15 watermark -> late arrival!)
                                {
                                    "start": "2025-07-01",
                                    "end": "2025-09-30",
                                    "val": 180100000000,
                                    "accn": "0001018724-26-000015",
                                    "fy": 2025,
                                    "fp": "Q3",
                                    "form": "10-Q/A",
                                    "filed": "2026-02-10",
                                    "frame": "CY2025Q3",
                                },
                            ]
                        },
                    },
                    "Assets": {
                        "label": "Assets",
                        "units": {
                            "USD": [
                                # Same accn, updated frame ("CY2025Q4I" added by SEC frame rebuild) -> rows_updated = 1!
                                {
                                    "end": "2025-12-31",
                                    "val": 624894000000,
                                    "accn": "0001018724-26-000004",
                                    "fy": 2026,
                                    "fp": "FY",
                                    "form": "10-K",
                                    "filed": "2026-02-06",
                                    "frame": "CY2025Q4I",
                                }
                            ]
                        },
                    },
                }
            },
        }

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            p = state["phase"]
            if path == "/submissions/CIK0001018724.json":
                return httpx.Response(200, json=sub_corp_v1 if p == 1 else sub_corp_v2)
            if path == "/submissions/CIK0000019617.json":
                return httpx.Response(200, json=sub_bank_v1)
            if path == "/api/xbrl/companyfacts/CIK0001018724.json":
                state["cf_calls"].append((p, "0001018724"))
                return httpx.Response(200, json=cf_corp_v1 if p == 1 else cf_corp_v2)
            if path == "/api/xbrl/companyfacts/CIK0000019617.json":
                state["cf_calls"].append((p, "0000019617"))
                return httpx.Response(200, json=cf_bank_v1)
            raise AssertionError(f"Unexpected path {path}")

        http = ResilientHttpClient(
            headers={"User-Agent": "FinVaultWarehouse/1.0 (finvault-opensource@proton.me)"},
            min_interval_seconds=0.0,
            transport=httpx.MockTransport(handler),
            sleep_fn=lambda _s: None,
        )
        sec_client = SecEdgarClient(
            user_agent="FinVaultWarehouse/1.0 (finvault-opensource@proton.me)",
            http_client=http,
        )
        cfg = Settings(FINVAULT_SEC_USER_AGENT="FinVaultWarehouse/1.0 (finvault-opensource@proton.me)")
        mgr = BatchManager()

        with get_connection() as conn:
            # Phase 1: Initial load with commit_watermarks=False
            r1 = ADAPTER.ingest(
                conn,
                settings=cfg,
                ciks=["0001018724", "0000019617"],
                incremental=False,
                commit_watermarks=False,
                client=sec_client,
                batch_manager=mgr,
            )
            assert r1.watermarks_committed is False
            assert r1.submissions.status == "SUCCEEDED"
            assert (r1.submissions.rows_inserted, r1.submissions.rows_updated, r1.submissions.rows_unchanged) == (2, 0, 0)

            assert r1.companyfacts.status == "PARTIALLY_SUCCEEDED"
            assert r1.companyfacts.rows_received == 8
            assert r1.companyfacts.rows_accepted == 6
            assert r1.companyfacts.rows_rejected == 2
            assert (r1.companyfacts.rows_inserted, r1.companyfacts.rows_updated, r1.companyfacts.rows_unchanged) == (6, 0, 0)

            # Watermarks MUST still be None before commit_sec_watermarks is called!
            wm_before, cur_before, _ = mgr.get_watermark_state(conn, "sec_companyfacts")
            assert wm_before is None
            assert cur_before is None

            # Commit watermarks explicitly (simulating post-dbt-test commit)
            commit_sec_watermarks(conn, r1, batch_manager=mgr)
            wm_after, cur_after, _ = mgr.get_watermark_state(conn, "sec_companyfacts")
            assert wm_after == datetime(2026, 2, 15, tzinfo=timezone.utc)
            assert cur_after == "2026-02-15:0000019617-26-000012"

            # Verify quarantine recorded both negative Assets and malformed accn
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT failed_rule_code
                    FROM quarantine.validation_issues
                    WHERE batch_id = %s
                    ORDER BY failed_rule_code;
                    """,
                    (r1.companyfacts.batch_id,),
                )
                assert [r[0] for r in cur.fetchall()] == ["SEC_MALFORMED_ACCN", "SEC_NEGATIVE_ASSETS"]

            # Phase 2: Incremental sync!
            # Set lookback_days=2 to test skipping JPM (2026-02-15 < 2026-03-20? Wait: wm is 2026-02-15;
            # with lookback_days=0, JPM (2026-02-15:0000019617-26-000012) == cursor -> JPM is SKIPPED!)
            # Actually let's test lookback_days=0 for skip AND verify AMZN 10-K/A!
            # Wait: in cf_corp_v2 we also included rows filed 2026-02-06 and 2026-02-10 to test unchanged + updated + late_arrival,
            # so let's advance watermark to 2026-03-01 with lookback_days=25 (cutoff = 2026-02-04):
            #Wait: if cutoff=2026-02-04, JPM's 2026-02-15 >= 2026-02-04; if we instead set JPM's 10-K in sub_bank_v1 to 2026-01-15:
            pass

            # Let's advance watermark to 2026-03-10 with lookback_days=35 (cutoff = 2026-02-03) AND update sub_bank_v1 filingDate to 2026-01-20 for Phase 2!
            sub_bank_v1["filings"]["recent"]["filingDate"] = ["2026-01-20"]
            mgr.commit_watermark(
                conn,
                "sec_companyfacts",
                "filed_date",
                datetime(2026, 3, 10, tzinfo=timezone.utc),
                r1.companyfacts.batch_id,
                lookback_days=35,  # cutoff = 2026-02-03 -> JPM (2026-01-20) SKIPPED, AMZN (2026-03-20) FETCHED!
                watermark_cursor="2026-03-10:0000019617-26-000090",
            )
            conn.commit()

            state["phase"] = 2
            r2 = ADAPTER.ingest(
                conn,
                settings=cfg,
                ciks=["0001018724", "0000019617"],
                incremental=True,
                commit_watermarks=True,
                client=sec_client,
                batch_manager=mgr,
            )

            assert r2.skipped_companyfacts_ciks == ("0000019617",)
            assert r2.fetched_companyfacts_ciks == ("0001018724",)
            assert (2, "0000019617") not in state["cf_calls"]
            assert (2, "0001018724") in state["cf_calls"]

            # Verify exact Silver upsert counts on companyfacts:
            # - 2 inserted (10-K/A restated 2025 revenue + out-of-order Q3 10-Q/A)
            # - 1 updated (original 10-K Assets enriched with frame='CY2025Q4I')
            # - 1 unchanged (original 10-K 2025 revenue)
            assert r2.companyfacts.status == "SUCCEEDED"
            assert (
                r2.companyfacts.rows_inserted,
                r2.companyfacts.rows_updated,
                r2.companyfacts.rows_unchanged,
            ) == (2, 1, 1)
            assert r2.companyfacts.late_arrival_count >= 1

            # Verify BOTH original 10-K and restated 10-K/A observations remain in silver.sec_company_facts!
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT accn, form, val_usd
                    FROM silver.sec_company_facts
                    WHERE cik = '0001018724'
                      AND concept = 'RevenueFromContractWithCustomerExcludingAssessedTax'
                      AND end_date = DATE '2025-12-31'
                    ORDER BY filed_date ASC, accn ASC;
                    """
                )
                rows = cur.fetchall()
                assert rows == [
                    ("0001018724-26-000004", "10-K", Decimal("702000000000.00")),
                    ("0001018724-26-000099", "10-K/A", Decimal("703500000000.00")),
                ]

                # Verify absent concepts were NEVER invented
                cur.execute(
                    "SELECT COUNT(*) FROM silver.sec_company_facts WHERE cik = '0001018724' AND concept = 'Liabilities';"
                )
                assert cur.fetchone()[0] == 0
                cur.execute(
                    "SELECT COUNT(*) FROM silver.sec_company_facts WHERE cik = '0000019617' AND concept = 'OperatingIncomeLoss';"
                )
                assert cur.fetchone()[0] == 0

            wm_final, cur_final, _ = mgr.get_watermark_state(conn, "sec_companyfacts")
            assert wm_final == datetime(2026, 3, 20, tzinfo=timezone.utc)
            assert cur_final == "2026-03-20:0001018724-26-000099"
    finally:
        _cleanup_sec_rows()


def test_sec_failed_batch_preserves_existing_watermark_and_source_registry() -> None:
    _cleanup_sec_rows()
    try:
        mgr = BatchManager()
        baseline_wm = datetime(2026, 11, 3, tzinfo=timezone.utc)
        baseline_cursor = "2026-11-03:0000320193-26-000026"

        with get_connection() as conn:
            b_sub = ingest_api_records_to_bronze(
                conn,
                "sec_submissions",
                [
                    {
                        "cik": "0000320193",
                        "entity_name": "Apple Inc.",
                        "entity_type": "operating",
                        "sic": "3571",
                        "sic_description": "Electronic Computers",
                        "tickers_json": '["AAPL"]',
                        "exchanges_json": '["Nasdaq"]',
                        "fiscal_year_end": "0925",
                        "state_of_incorporation": "CA",
                        "filer_category": "Large accelerated filer",
                        "latest_filing_date": "2026-11-03",
                        "latest_accession_number": "0000320193-26-000026",
                    }
                ],
                source_endpoint="https://data.sec.gov/submissions/CIK0000320193.json",
                batch_manager=mgr,
                watermark_to=baseline_wm,
            )
            s_sub = validate_and_load_public_silver(
                conn,
                "sec_submissions",
                b_sub.batch_id,
                batch_manager=mgr,
                commit_watermark=True,
                watermark_cursor=baseline_cursor,
            )
            assert s_sub.status == "SUCCEEDED"

            # Now register a new batch with a future watermark that fails during Silver validation
            future_wm = datetime(2026, 12, 31, tzinfo=timezone.utc)
            b_fail = ingest_api_records_to_bronze(
                conn,
                "sec_submissions",
                [
                    {
                        "cik": "0000789019",
                        "entity_name": "MICROSOFT CORP",
                        "tickers_json": '["MSFT"]',
                        "exchanges_json": '["Nasdaq"]',
                        "latest_filing_date": "2026-12-31",
                        "latest_accession_number": "0000789019-26-000999",
                    }
                ],
                source_endpoint="https://data.sec.gov/submissions/CIK0000789019.json",
                batch_manager=mgr,
                watermark_to=future_wm,
            )

            def broken_validator(*_args, **_kwargs) -> ValidationOutcome:
                raise RuntimeError("Simulated SEC Silver crash")

            with pytest.raises(RuntimeError, match="Simulated SEC Silver crash"):
                validate_and_load_public_silver(
                    conn,
                    "sec_submissions",
                    b_fail.batch_id,
                    validator_fn=broken_validator,
                    batch_manager=mgr,
                    commit_watermark=True,
                    watermark_cursor="2026-12-31:0000789019-26-000999",
                )

            wm_val, wm_cur, _ = mgr.get_watermark_state(conn, "sec_submissions")
            assert wm_val == baseline_wm
            assert wm_cur == baseline_cursor

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT last_successful_batch_id FROM meta.source_registry WHERE source_name = 'sec_submissions';"
                )
                assert cur.fetchone()[0] == b_sub.batch_id
                cur.execute(
                    "SELECT status FROM meta.ingestion_batches WHERE batch_id = %s;",
                    (b_fail.batch_id,),
                )
                assert cur.fetchone()[0] == "FAILED"
    finally:
        _cleanup_sec_rows()


@pytest.mark.skipif(
    os.getenv("FINVAULT_SKIP_LIVE_PUBLIC_APIS") == "1",
    reason="Live SEC EDGAR network check skipped via FINVAULT_SKIP_LIVE_PUBLIC_APIS=1.",
)
def test_live_sec_edgar_apple_and_jpmorgan_end_to_end_ingestion() -> None:
    """Verify real keyless SEC EDGAR Bronze + Silver ingestion for Apple (corporate) and JPMorgan (bank)."""
    _cleanup_sec_rows()
    try:
        base = get_settings()
        cfg = base.model_copy(
            update={
                "sec_user_agent": "FinVaultWarehouse/1.0 (finvault-opensource@proton.me)",
            }
        )
        with get_connection() as conn:
            res = ADAPTER.ingest(
                conn,
                settings=cfg,
                ciks=["0000320193", "0000019617"],
                incremental=False,
                commit_watermarks=True,
                min_end_date="2023-01-01",
            )
            assert res.submissions.status == "SUCCEEDED"
            assert res.submissions.rows_accepted == 2
            assert res.submissions.rows_inserted == 2
            assert res.companyfacts.status == "SUCCEEDED"
            assert res.companyfacts.rows_accepted > 50
            assert res.companyfacts.rows_rejected == 0
            assert res.watermarks_committed is True

            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT cik, primary_ticker, is_bank_or_financial
                    FROM silver.sec_companies
                    ORDER BY cik;
                    """
                )
                companies = cur.fetchall()
                assert companies == [
                    ("0000019617", "JPM", True),
                    ("0000320193", "AAPL", False),
                ]

                cur.execute(
                    "SELECT DISTINCT concept FROM silver.sec_company_facts WHERE cik = '0000320193';"
                )
                aapl_concepts = {r[0] for r in cur.fetchall()}
                assert "OperatingIncomeLoss" in aapl_concepts
                assert "Assets" in aapl_concepts
                assert "NetIncomeLoss" in aapl_concepts

                cur.execute(
                    "SELECT DISTINCT concept FROM silver.sec_company_facts WHERE cik = '0000019617';"
                )
                jpm_concepts = {r[0] for r in cur.fetchall()}
                assert "RevenuesNetOfInterestExpense" in jpm_concepts
                assert "NoninterestExpense" in jpm_concepts
                assert "Assets" in jpm_concepts
                # Banks do not report OperatingIncomeLoss -> never invented!
                assert "OperatingIncomeLoss" not in jpm_concepts

                cur.execute(
                    """
                    SELECT last_successful_batch_id, data_origin
                    FROM meta.source_registry
                    WHERE source_name IN ('sec_submissions', 'sec_companyfacts')
                    ORDER BY source_name;
                    """
                )
                reg = cur.fetchall()
                assert reg == [
                    (res.companyfacts.batch_id, "REAL_PUBLIC"),
                    (res.submissions.batch_id, "REAL_PUBLIC"),
                ]
    finally:
        _cleanup_sec_rows()
