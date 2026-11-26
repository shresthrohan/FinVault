"""Integration tests for Stage 4 CFPB Bronze/Silver/Quarantine ingestion, cursor resume, watermarks, and live API sync."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from typing import Any

import httpx
import pytest

from ingestion.adapters.cfpb import ADAPTER, commit_cfpb_watermarks
from ingestion.batch_manager import BatchManager
from ingestion.clients.cfpb import CfpbApiClient
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.http_client import PublicApiError, ResilientHttpClient

CFPB_SOURCES = ["cfpb_complaints"]


def _cleanup_cfpb_rows() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.cfpb_complaints,
                    bronze.cfpb_complaints
                CASCADE;
                """
            )
            cur.execute(
                "DELETE FROM meta.source_watermarks WHERE source_name = ANY(%s);",
                (CFPB_SOURCES,),
            )
            cur.execute(
                "DELETE FROM meta.ingestion_batches WHERE source_name = ANY(%s);",
                (CFPB_SOURCES,),
            )
            cur.execute(
                """
                UPDATE meta.source_registry
                SET last_successful_batch_id = NULL,
                    last_successful_ingested_at = NULL
                WHERE source_name = ANY(%s);
                """,
                (CFPB_SOURCES,),
            )
        conn.commit()


def _build_mock_cfpb_client(pages: dict[str | None, list[dict[str, Any]]]) -> CfpbApiClient:
    def _handler(request: httpx.Request) -> httpx.Response:
        qp = dict(request.url.params)
        assert qp.get("no_aggs") == "true"
        assert "frm" not in qp
        cursor = qp.get("search_after")
        hits = pages.get(cursor, [])
        return httpx.Response(
            200,
            json={
                "took": 4,
                "timed_out": False,
                "hits": {"total": {"value": len(hits), "relation": "eq"}, "hits": hits},
                "_meta": {"license": "CC0", "last_updated": "2026-11-24T12:00:00-05:00"},
            },
        )

    http = ResilientHttpClient(
        transport=httpx.MockTransport(_handler),
        min_interval_seconds=0.0,
        sleep_fn=lambda _: None,
    )
    return CfpbApiClient(page_size=2, http_client=http)


def _epoch_ms(iso_utc: str) -> int:
    dt = datetime.fromisoformat(iso_utc.replace("Z", "+00:00"))
    return int(round(dt.timestamp() * 1000))


def test_cfpb_lifecycle_upserts_cursor_resume_quarantine_and_watermark_safety() -> None:
    _cleanup_cfpb_rows()
    try:
        c1_cursor = f"{_epoch_ms('2026-11-18T10:00:00.000Z')}_CFPB-OPAQUE_2026-01"
        c2_cursor = f"{_epoch_ms('2026-11-19T15:00:00.000Z')}_33610002"
        c3_cursor = f"{_epoch_ms('2026-11-20T12:00:00.000Z')}_33610003"
        late_cursor = f"{_epoch_ms('2026-11-05T08:00:00.000Z')}_CMP-LATE-2026-11-05"

        # Phase 1: Initial chunked load (max_records=3 across 2 pages) with:
        # - 1 opaque alphanumeric ID ("CFPB-OPAQUE_2026-01") with "In progress" & null optional fields
        # - 1 numeric ID ("33610002") closed with explanation
        # - 1 malformed blank-ID record -> quarantined with CFPB_MISSING_REQUIRED
        phase1_pages: dict[str | None, list[dict[str, Any]]] = {
            None: [
                {
                    "_id": "CFPB-OPAQUE_2026-01",
                    "_source": {
                        "complaint_id": "CFPB-OPAQUE_2026-01",
                        "date_received": "2026-11-18T10:00:00.000Z",
                        "product": "Checking or savings account",
                        "issue": "Managing an account",
                        "company": "BANK OF AMERICA, NATIONAL ASSOCIATION",
                        "company_response": "In progress",
                        "timely": "Yes",
                    },
                    "sort": [_epoch_ms("2026-11-18T10:00:00.000Z"), "CFPB-OPAQUE_2026-01"],
                },
                {
                    "_id": "33610002",
                    "_source": {
                        "complaint_id": "33610002",
                        "date_received": "2026-11-19T15:00:00.000Z",
                        "date_sent_to_company": "2026-11-19T16:10:00.000Z",
                        "product": "Credit card",
                        "sub_product": "General-purpose credit card or charge card",
                        "issue": "Problem with a purchase shown on your statement",
                        "company": "JPMORGAN CHASE & CO.",
                        "state": "NY",
                        "zip_code": "100XX",
                        "submitted_via": "Web",
                        "company_response": "Closed with explanation",
                        "timely": "Yes",
                    },
                    "sort": [_epoch_ms("2026-11-19T15:00:00.000Z"), "33610002"],
                },
            ],
            c2_cursor: [
                {
                    "_id": "",
                    "_source": {
                        "complaint_id": "",
                        "date_received": "2026-11-20T09:00:00.000Z",
                        "product": "Mortgage",
                        "issue": "Applying for a mortgage or refinancing an existing mortgage",
                        "company": "WELLS FARGO & COMPANY",
                    },
                    "sort": [_epoch_ms("2026-11-20T09:00:00.000Z"), "99999999"],
                },
            ],
        }

        with get_connection() as conn:
            mgr = BatchManager()
            client1 = _build_mock_cfpb_client(phase1_pages)
            res1 = ADAPTER.ingest(
                conn,
                client=client1,
                date_received_min="2026-11-01",
                date_received_max="2026-11-25",
                page_size=2,
                max_records=10,
                commit_watermarks=False,
            )
            assert res1.rows_received == 3
            assert res1.rows_accepted == 2
            assert res1.rows_rejected == 1
            assert res1.rows_inserted == 2
            assert res1.rows_updated == 0
            assert res1.rows_unchanged == 0
            assert res1.complaints.status == "PARTIALLY_SUCCEEDED"

            # commit_watermarks=False must NOT commit watermark yet
            wm_before, cur_before, _ = mgr.get_watermark_state(conn, "cfpb_complaints")
            assert wm_before is None
            assert cur_before is None

            # Explicit post-validation commit
            commit_cfpb_watermarks(conn, res1, batch_manager=mgr)
            wm_after_p1, cur_after_p1, lb_after_p1 = mgr.get_watermark_state(conn, "cfpb_complaints")
            assert wm_after_p1 == datetime(2026, 11, 19, 15, 0, tzinfo=timezone.utc)
            assert cur_after_p1 == c2_cursor
            assert lb_after_p1 == 21

            # Phase 2: Resume from saved cursor (use_saved_cursor=True) to pick up next record
            resume_pages: dict[str | None, list[dict[str, Any]]] = {
                c2_cursor: [
                    {
                        "_id": "33610003",
                        "_source": {
                            "complaint_id": "33610003",
                            "date_received": "2026-11-20T12:00:00.000Z",
                            "product": "Debt collection",
                            "issue": "Communication tactics",
                            "company": "CITIBANK, N.A.",
                            "company_response": "Closed with non-monetary relief",
                            "timely": "Yes",
                        },
                        "sort": [_epoch_ms("2026-11-20T12:00:00.000Z"), "33610003"],
                    }
                ]
            }
            client2 = _build_mock_cfpb_client(resume_pages)
            res2 = ADAPTER.ingest(
                conn,
                client=client2,
                use_saved_cursor=True,
                page_size=2,
                max_records=10,
                commit_watermarks=True,
            )
            assert res2.rows_inserted == 1
            assert res2.rows_updated == 0
            assert res2.rows_unchanged == 0

            wm_after_p2, cur_after_p2, _ = mgr.get_watermark_state(conn, "cfpb_complaints")
            assert wm_after_p2 == datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
            assert cur_after_p2 == c3_cursor

            # Phase 3: Rolling lookback sync with:
            # - CFPB-OPAQUE_2026-01 updated from "In progress" -> "Closed with explanation" (rows_updated=1)
            # - 33610002 identical rerun (rows_unchanged=1)
            # - CMP-LATE-2026-11-05 out-of-order late arrival before watermark (rows_inserted=1, is_late_arrival=True)
            phase3_pages: dict[str | None, list[dict[str, Any]]] = {
                None: [
                    {
                        "_id": "CMP-LATE-2026-11-05",
                        "_source": {
                            "complaint_id": "CMP-LATE-2026-11-05",
                            "date_received": "2026-11-05T08:00:00.000Z",
                            "product": "Payday loan, title loan, personal loan, or advance loan",
                            "issue": "Charged fees or interest you didn't expect",
                            "company": "ALLY FINANCIAL INC.",
                            "company_response": "Closed with monetary relief",
                            "timely": "Yes",
                        },
                        "sort": [int(late_cursor.split("_", 1)[0]), "CMP-LATE-2026-11-05"],
                    },
                    {
                        "_id": "CFPB-OPAQUE_2026-01",
                        "_source": {
                            "complaint_id": "CFPB-OPAQUE_2026-01",
                            "date_received": "2026-11-18T10:00:00.000Z",
                            "date_sent_to_company": "2026-11-18T12:00:00.000Z",
                            "product": "Checking or savings account",
                            "issue": "Managing an account",
                            "company": "BANK OF AMERICA, NATIONAL ASSOCIATION",
                            "company_response": "Closed with explanation",
                            "company_public_response": "Company believes it acted appropriately",
                            "timely": "Yes",
                        },
                        "sort": [_epoch_ms("2026-11-18T10:00:00.000Z"), "CFPB-OPAQUE_2026-01"],
                    },
                ],
                c1_cursor: [
                    {
                        "_id": "33610002",
                        "_source": {
                            "complaint_id": "33610002",
                            "date_received": "2026-11-19T15:00:00.000Z",
                            "date_sent_to_company": "2026-11-19T16:10:00.000Z",
                            "product": "Credit card",
                            "sub_product": "General-purpose credit card or charge card",
                            "issue": "Problem with a purchase shown on your statement",
                            "company": "JPMORGAN CHASE & CO.",
                            "state": "NY",
                            "zip_code": "100XX",
                            "submitted_via": "Web",
                            "company_response": "Closed with explanation",
                            "timely": "Yes",
                        },
                        "sort": [_epoch_ms("2026-11-19T15:00:00.000Z"), "33610002"],
                    }
                ],
            }
            client3 = _build_mock_cfpb_client(phase3_pages)
            res3 = ADAPTER.ingest(
                conn,
                client=client3,
                page_size=2,
                max_records=10,
                commit_watermarks=True,
                force=True,
            )
            assert res3.rows_accepted == 3
            assert res3.rows_inserted == 1
            assert res3.rows_updated == 1
            assert res3.rows_unchanged == 1
            assert res3.complaints.late_arrival_count >= 1

            # Watermark must remain monotonic at 2026-11-20T12:00:00Z (never regressed by older batch!)
            wm_after_p3, cur_after_p3, _ = mgr.get_watermark_state(conn, "cfpb_complaints")
            assert wm_after_p3 == datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
            assert cur_after_p3 == c3_cursor

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT company_response FROM silver.cfpb_complaints WHERE complaint_id = %s;",
                    ("CFPB-OPAQUE_2026-01",),
                )
                assert cur.fetchone()[0] == "Closed with explanation"

                cur.execute(
                    "SELECT COUNT(*) FROM quarantine.validation_issues WHERE source_name = 'cfpb_complaints';"
                )
                assert cur.fetchone()[0] == 1

            # Phase 4: Failed API run must preserve committed watermark & source_registry pointer
            saved_reg_batch: str | None
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT last_successful_batch_id FROM meta.source_registry WHERE source_name = 'cfpb_complaints';"
                )
                saved_reg_batch = cur.fetchone()[0]
            assert saved_reg_batch == res3.complaints.batch_id

            failing_http = ResilientHttpClient(
                transport=httpx.MockTransport(lambda req: httpx.Response(503, text="Upstream Down")),
                min_interval_seconds=0.0,
                max_retries=1,
                sleep_fn=lambda _: None,
            )
            failing_client = CfpbApiClient(http_client=failing_http)
            with pytest.raises(PublicApiError):
                ADAPTER.ingest(conn, client=failing_client, commit_watermarks=True)

            wm_after_fail, cur_after_fail, _ = mgr.get_watermark_state(conn, "cfpb_complaints")
            assert wm_after_fail == wm_after_p3
            assert cur_after_fail == cur_after_p3

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT last_successful_batch_id FROM meta.source_registry WHERE source_name = 'cfpb_complaints';"
                )
                assert cur.fetchone()[0] == saved_reg_batch
    finally:
        _cleanup_cfpb_rows()


@pytest.mark.skipif(
    os.getenv("FINVAULT_SKIP_LIVE_PUBLIC_APIS") == "1",
    reason="Live CFPB API network check skipped via FINVAULT_SKIP_LIVE_PUBLIC_APIS=1.",
)
def test_cfpb_live_public_api_bronze_and_silver_ingestion() -> None:
    """Live end-to-end verification against consumerfinance.gov (`max_records=150` across 2 cursor pages)."""
    _cleanup_cfpb_rows()
    try:
        with get_connection() as conn:
            result = ADAPTER.ingest(
                conn,
                incremental=False,
                initial_days=60,
                page_size=75,
                max_records=150,
                commit_watermarks=True,
                force=True,
            )

            assert result.rows_fetched == 150
            assert result.rows_received == 150
            assert result.rows_accepted == 150
            assert result.rows_rejected == 0
            assert result.rows_inserted == 150
            assert result.complaints.status == "SUCCEEDED"
            assert result.complaints.watermark_to is not None
            assert result.complaints.watermark_cursor is not None

            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM bronze.cfpb_complaints;")
                assert cur.fetchone()[0] == 150

                cur.execute("SELECT COUNT(*) FROM silver.cfpb_complaints;")
                assert cur.fetchone()[0] == 150

                cur.execute(
                    """
                    SELECT data_origin, rows_fetched, rows_accepted, rows_rejected, rows_inserted
                    FROM meta.ingestion_batches
                    WHERE batch_id = %s;
                    """,
                    (result.complaints.batch_id,),
                )
                b_row = cur.fetchone()
                assert b_row == ("REAL_PUBLIC", 150, 150, 0, 150)

                cur.execute(
                    """
                    SELECT watermark_column, lookback_days, watermark_cursor
                    FROM meta.source_watermarks
                    WHERE source_name = 'cfpb_complaints';
                    """
                )
                wm_row = cur.fetchone()
                assert wm_row is not None
                assert wm_row[0] == "date_received"
                assert wm_row[1] == 21
                assert "_" in wm_row[2]

                cur.execute(
                    """
                    SELECT data_origin, last_successful_batch_id, last_successful_ingested_at IS NOT NULL
                    FROM meta.source_registry
                    WHERE source_name = 'cfpb_complaints';
                    """
                )
                sr_row = cur.fetchone()
                assert sr_row == ("REAL_PUBLIC", result.complaints.batch_id, True)
    finally:
        _cleanup_cfpb_rows()
