"""Integration tests for Stage 3 FDIC BankFind Bronze/Silver/Quarantine ingestion, watermarks, and live API sync."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import os

import httpx
import pandas as pd
import pytest

from ingestion.adapters.fdic import (
    ADAPTER,
    commit_fdic_watermarks,
    compute_fdic_standalone_quarterly_flows,
)
from ingestion.batch_manager import BatchManager
from ingestion.clients.fdic import FdicApiClient
from ingestion.config import Settings
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.http_client import ResilientHttpClient
from ingestion.public_ingestor import (
    ingest_api_records_to_bronze,
    validate_and_load_public_silver,
)
from ingestion.validators.rules import ValidationOutcome

FDIC_SOURCES = ["fdic_institutions", "fdic_financials"]


def _cleanup_fdic_rows() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.fdic_financials,
                    silver.fdic_institutions,
                    bronze.fdic_financials,
                    bronze.fdic_institutions
                CASCADE;
                """
            )
            cur.execute(
                "DELETE FROM meta.source_watermarks WHERE source_name = ANY(%s);",
                (FDIC_SOURCES,),
            )
            cur.execute(
                "DELETE FROM meta.ingestion_batches WHERE source_name = ANY(%s);",
                (FDIC_SOURCES,),
            )
            cur.execute(
                """
                UPDATE meta.source_registry
                SET last_successful_batch_id = NULL,
                    last_successful_ingested_at = NULL
                WHERE source_name = ANY(%s);
                """,
                (FDIC_SOURCES,),
            )
        conn.commit()


def test_fdic_restatements_eq_eqtot_quarantine_out_of_order_and_watermark_control() -> None:
    _cleanup_fdic_rows()
    try:
        inst_phase1 = [
            {
                "CERT": 628,
                "FED_RSSD": "852218",
                "NAME": "JPMorgan Chase Bank, National Association",
                "CITY": "Columbus",
                "STALP": "OH",
                "STNAME": "Ohio",
                "ZIP": "43240",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CHRTAGNT": "OCC",
                "REGAGNT": "OCC",
                "FDICREGN": "Chicago",
                "ESTYMD": "01/01/1824",
                "INSDATE": "01/01/1934",
                "ENDEFYMD": "12/31/9999",
                "DATEUPDT": "08/15/2026",
                "REPDTE": "06/30/2026",
                "RISDATE": "06/30/2026",
                "LEI": "7H6GLXDRUGQFU57RNE97",
                "RSSDHCR": "1039502",
                "NAMEHCR": "JPMORGAN CHASE&CO",
                "OFFDOM": 5176,
                "WEBADDR": "www.jpmorganchase.com",
            },
            {
                "CERT": 3510,
                "FED_RSSD": "480228",
                "NAME": "Bank of America, National Association",
                "CITY": "Charlotte",
                "STALP": "NC",
                "STNAME": "North Carolina",
                "ZIP": "02825",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CHRTAGNT": "OCC",
                "REGAGNT": "OCC",
                "FDICREGN": "Atlanta",
                "ESTYMD": "10/17/1904",
                "INSDATE": "01/01/1934",
                "ENDEFYMD": "12/31/9999",
                "DATEUPDT": "08/10/2026",
                "REPDTE": "06/30/2026",
                "RISDATE": "06/30/2026",
                "OFFDOM": 3700,
                "WEBADDR": "www.bankofamerica.com",
            },
        ]

        fin_phase1 = [
            # Valid JPM Q1 2026
            {
                "ID": "628_20260331",
                "CERT": 628,
                "RSSDID": 852218,
                "NAME": "JPMORGAN CHASE BANK NA",
                "CITY": "COLUMBUS",
                "STALP": "OH",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CALLFORM": 31,
                "REPDTE": "20260331",
                "RISDATE": "20260331",
                "ASSET": 4016571000,
                "LIAB": 3680610000,
                "EQ": 335931000,
                "EQTOT": 335961000,
                "DEP": 2787994000,
                "DEPDOM": 2209823000,
                "INTINC": 41764000,
                "EINTEXP": 16448000,
                "NETINC": 13974000,
                "ROA": 1.4389,
                "ROE": 16.64,
            },
            # Valid JPM Q2 2026 (initial figure before Q3 restatement)
            {
                "ID": "628_20260630",
                "CERT": 628,
                "RSSDID": 852218,
                "NAME": "JPMORGAN CHASE BANK NA",
                "CITY": "COLUMBUS",
                "STALP": "OH",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CALLFORM": 31,
                "REPDTE": "20260630",
                "RISDATE": "20260630",
                "ASSET": 4091315000,
                "LIAB": 3749705000,
                "EQ": 341580000,
                "EQTOT": 341610000,
                "DEP": 2820284000,
                "DEPDOM": 2226790000,
                "INTINC": 84603000,
                "EINTEXP": 33751000,
                "NETINC": 31000000,
                "ROA": 1.5800,
                "ROE": 18.50,
            },
            # Valid BAC Q2 2026 (note: Q1 omitted in Phase 1!)
            {
                "ID": "3510_20260630",
                "CERT": 3510,
                "RSSDID": 480228,
                "NAME": "BANK OF AMERICA NA",
                "CITY": "CHARLOTTE",
                "STALP": "NC",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CALLFORM": 31,
                "REPDTE": "20260630",
                "RISDATE": "20260630",
                "ASSET": 2610000000,
                "LIAB": 2405000000,
                "EQ": 205000000,
                "EQTOT": 205000000,
                "DEP": 1950000000,
                "DEPDOM": 1840000000,
                "INTINC": 52000000,
                "EINTEXP": 22000000,
                "NETINC": 14200000,
                "ROA": 1.09,
                "ROE": 13.85,
            },
            # Quarantined row 1: negative asset with bogus future repdte (must NOT poison watermark!)
            {
                "ID": "628_20291231",
                "CERT": 628,
                "RSSDID": 852218,
                "NAME": "JPMORGAN CHASE BANK NA",
                "REPDTE": "20291231",
                "ASSET": -500,
                "DEP": 1000,
            },
            # Quarantined row 2: intra-batch duplicate (628, 20260331)
            {
                "ID": "628_20260331_DUP",
                "CERT": 628,
                "RSSDID": 852218,
                "NAME": "JPMORGAN CHASE BANK NA",
                "REPDTE": "20260331",
                "ASSET": 4016571000,
            },
        ]

        # Phase 2 fixtures (incremental sync):
        # - JPM institution updated on 11/11/2026 (OFFDOM 5176 -> 5205) -> 1 updated
        # - Financials rolling 4-quarter lookback returns:
        #   * JPM Q2 2026 RESTATED (NETINC 31,000,000 -> 31,335,000) -> 1 updated
        #   * BAC Q2 2026 UNCHANGED -> 1 unchanged
        #   * JPM Q3 2026 NEW -> 1 inserted
        #   * BAC Q1 2026 OUT-OF-ORDER late-arriving historical filing (< 2026-06-30 wm) -> 1 inserted + late_arrival!
        inst_phase2 = [
            {
                **inst_phase1[0],
                "DATEUPDT": "11/11/2026",
                "REPDTE": "09/30/2026",
                "RISDATE": "09/30/2026",
                "OFFDOM": 5205,
            }
        ]
        fin_phase2 = [
            {
                **fin_phase1[1],
                "NETINC": 31335000,
                "ROA": 1.5852,
            },
            fin_phase1[2],
            {
                "ID": "628_20260930",
                "CERT": 628,
                "RSSDID": 852218,
                "NAME": "JPMORGAN CHASE BANK NA",
                "CITY": "COLUMBUS",
                "STALP": "OH",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CALLFORM": 31,
                "REPDTE": "20260930",
                "RISDATE": "20260930",
                "ASSET": 4174631000,
                "LIAB": 3843018000,
                "EQ": 331583000,
                "EQTOT": 331613000,
                "DEP": 2901316000,
                "DEPDOM": 2285468000,
                "INTINC": 129756000,
                "EINTEXP": 52024000,
                "NETINC": 44485000,
                "ROA": 1.4795,
                "ROE": 17.64,
            },
            {
                "ID": "3510_20260331",
                "CERT": 3510,
                "RSSDID": 480228,
                "NAME": "BANK OF AMERICA NA",
                "CITY": "CHARLOTTE",
                "STALP": "NC",
                "ACTIVE": 1,
                "BKCLASS": "N",
                "CALLFORM": 31,
                "REPDTE": "20260331",
                "RISDATE": "20260331",
                "ASSET": 2580000000,
                "LIAB": 2378000000,
                "EQ": 202000000,
                "EQTOT": 202000000,
                "DEP": 1920000000,
                "DEPDOM": 1815000000,
                "INTINC": 25500000,
                "EINTEXP": 10800000,
                "NETINC": 6900000,
                "ROA": 1.07,
                "ROE": 13.66,
            },
        ]

        state = {"phase": 1, "inst_filters": [], "fin_filters": []}

        def handler(request: httpx.Request) -> httpx.Response:
            params = dict(request.url.params)
            p = state["phase"]
            if request.url.path == "/banks/institutions":
                state["inst_filters"].append(params.get("filters", ""))
                rows = inst_phase1 if p == 1 else inst_phase2
                return httpx.Response(
                    200,
                    json={
                        "meta": {"total": len(rows), "index": {"name": f"institutions_p{p}"}},
                        "data": [{"data": r, "score": 1} for r in rows],
                    },
                )
            if request.url.path == "/banks/financials":
                state["fin_filters"].append(params.get("filters", ""))
                rows = fin_phase1 if p == 1 else fin_phase2
                return httpx.Response(
                    200,
                    json={
                        "meta": {"total": len(rows), "index": {"name": f"risview_p{p}"}},
                        "data": [{"data": r, "score": 1} for r in rows],
                    },
                )
            raise AssertionError(f"Unexpected path {request.url.path}")

        http = ResilientHttpClient(
            min_interval_seconds=0.0,
            transport=httpx.MockTransport(handler),
            sleep_fn=lambda _s: None,
        )
        fdic_client = FdicApiClient(http_client=http)
        cfg = Settings(FINVAULT_FDIC_START_REPDTE="20250101")
        mgr = BatchManager()

        with get_connection() as conn:
            # Phase 1: Initial load with commit_watermarks=False
            r1 = ADAPTER.ingest(
                conn,
                settings=cfg,
                certs=[628, 3510],
                incremental=False,
                commit_watermarks=False,
                client=fdic_client,
                batch_manager=mgr,
            )
            assert r1.watermarks_committed is False
            assert r1.institutions.status == "SUCCEEDED"
            assert (
                r1.institutions.rows_inserted,
                r1.institutions.rows_updated,
                r1.institutions.rows_unchanged,
            ) == (2, 0, 0)

            assert r1.financials.status == "PARTIALLY_SUCCEEDED"
            assert r1.financials.rows_received == 5
            assert r1.financials.rows_accepted == 3
            assert r1.financials.rows_rejected == 2
            assert (
                r1.financials.rows_inserted,
                r1.financials.rows_updated,
                r1.financials.rows_unchanged,
            ) == (3, 0, 0)

            # Verify watermarks remain uncommitted before commit_fdic_watermarks()
            wm_fin_before, cur_fin_before, _ = mgr.get_watermark_state(conn, "fdic_financials")
            assert wm_fin_before is None
            assert cur_fin_before is None

            # Explicitly commit watermarks and verify quarantined 20291231 row did NOT poison watermark!
            commit_fdic_watermarks(conn, r1, batch_manager=mgr)
            wm_inst_1, cur_inst_1, _ = mgr.get_watermark_state(conn, "fdic_institutions")
            wm_fin_1, cur_fin_1, _ = mgr.get_watermark_state(conn, "fdic_financials")
            assert wm_inst_1 == datetime(2026, 8, 15, tzinfo=timezone.utc)
            assert cur_inst_1 == "2026-08-15"
            assert wm_fin_1 == datetime(2026, 6, 30, tzinfo=timezone.utc)
            assert cur_fin_1 == "20260630"

            # Verify quarantine rule codes for rejected rows
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT failed_rule_code, severity
                    FROM quarantine.validation_issues
                    WHERE batch_id = %s
                    ORDER BY failed_rule_code;
                    """,
                    (r1.financials.batch_id,),
                )
                assert cur.fetchall() == [
                    ("FDIC_DUPLICATE_KEY", "ERROR"),
                    ("FDIC_NEGATIVE_BALANCE", "ERROR"),
                ]

            # Phase 2: Incremental sync with restatement + late arrival + new quarter
            state["phase"] = 2
            r2 = ADAPTER.ingest(
                conn,
                settings=cfg,
                certs=[628, 3510],
                incremental=True,
                commit_watermarks=True,
                client=fdic_client,
                batch_manager=mgr,
            )
            assert r2.watermarks_committed is True
            # Verify 14-day DATEUPDT lookback (2026-08-15 - 14d = 2026-08-01) and 365-day REPDTE lookback (2026-06-30 - 365d = 2025-06-30)
            assert 'DATEUPDT:["2026-08-01" TO "9999-12-31"]' in state["inst_filters"][-1]
            assert "REPDTE:[20250630 TO 99991231]" in state["fin_filters"][-1]

            assert (
                r2.institutions.rows_inserted,
                r2.institutions.rows_updated,
                r2.institutions.rows_unchanged,
            ) == (0, 1, 0)
            assert (
                r2.financials.rows_inserted,
                r2.financials.rows_updated,
                r2.financials.rows_unchanged,
            ) == (2, 1, 1)
            assert r2.financials.late_arrival_count == 1

            # Re-running identical Phase 2 payload with force=False hits DUPLICATE_SKIPPED
            r3_dup = ADAPTER.ingest(
                conn,
                settings=cfg,
                certs=[628, 3510],
                incremental=True,
                commit_watermarks=True,
                client=fdic_client,
                batch_manager=mgr,
            )
            assert r3_dup.financials.skipped_duplicate is True
            assert r3_dup.financials.status == "DUPLICATE_SKIPPED"

            # Verify Silver state: EQ vs EQTOT, restated JPM Q2 netinc, leading-zero ZIP on BAC, and YTD->Qtr flows
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT zip_code, domestic_offices
                    FROM silver.fdic_institutions
                    WHERE cert = 628;
                    """
                )
                assert cur.fetchone() == ("43240", 5205)

                cur.execute("SELECT zip_code FROM silver.fdic_institutions WHERE cert = 3510;")
                assert cur.fetchone() == ("02825",)

                cur.execute(
                    """
                    SELECT cert, repdte, eq_thousands, eqtot_thousands, netinc_ytd_thousands, roa_pct
                    FROM silver.fdic_financials
                    ORDER BY cert ASC, repdte ASC;
                    """
                )
                fin_rows = cur.fetchall()
                assert len(fin_rows) == 5
                # JPM Q2 restated to 31,335,000 while preserving distinct EQ (341,580,000) vs EQTOT (341,610,000)
                jpm_q2 = [r for r in fin_rows if r[0] == 628 and r[1] == date(2026, 6, 30)][0]
                assert jpm_q2 == (
                    628,
                    date(2026, 6, 30),
                    341_580_000,
                    341_610_000,
                    31_335_000,
                    Decimal("1.5852"),
                )

                silver_df = pd.DataFrame(
                    fin_rows,
                    columns=[
                        "cert",
                        "repdte",
                        "eq_thousands",
                        "eqtot_thousands",
                        "netinc_ytd_thousands",
                        "roa_pct",
                    ],
                )
                qtr_df = compute_fdic_standalone_quarterly_flows(silver_df)
                qtr_map = {(int(r["cert"]), r["repdte"]): r["netinc_qtr_thousands"] for _, r in qtr_df.iterrows()}
                assert qtr_map[(628, date(2026, 3, 31))] == 13_974_000
                assert qtr_map[(628, date(2026, 6, 30))] == 17_361_000
                assert qtr_map[(628, date(2026, 9, 30))] == 13_150_000
                # BAC Q1 arrived out-of-order in Phase 2, so BAC Q2 now resolves cleanly (14,200,000 - 6,900,000 = 7,300,000)!
                assert qtr_map[(3510, date(2026, 3, 31))] == 6_900_000
                assert qtr_map[(3510, date(2026, 6, 30))] == 7_300_000

            wm_fin_final, cur_fin_final, _ = mgr.get_watermark_state(conn, "fdic_financials")
            assert wm_fin_final == datetime(2026, 9, 30, tzinfo=timezone.utc)
            assert cur_fin_final == "20260930"
    finally:
        _cleanup_fdic_rows()


def test_fdic_failed_batch_preserves_existing_watermark_and_source_registry() -> None:
    _cleanup_fdic_rows()
    try:
        mgr = BatchManager()
        baseline_wm = datetime(2026, 6, 30, tzinfo=timezone.utc)
        baseline_cursor = "20260630"

        with get_connection() as conn:
            b_ok = ingest_api_records_to_bronze(
                conn,
                "fdic_financials",
                [
                    {
                        "fdic_row_id": "628_20260630",
                        "cert": "628",
                        "rssdid": "852218",
                        "name": "JPMORGAN CHASE BANK NA",
                        "stalp": "OH",
                        "active": "1",
                        "repdte": "20260630",
                        "asset": "4091315000",
                        "liab": "3749705000",
                        "eq": "341580000",
                        "eqtot": "341610000",
                        "dep": "2820284000",
                    }
                ],
                source_endpoint="https://api.fdic.gov/banks/financials?filters=CERT:628",
                batch_manager=mgr,
                watermark_to=baseline_wm,
            )
            s_ok = validate_and_load_public_silver(
                conn,
                "fdic_financials",
                b_ok.batch_id,
                batch_manager=mgr,
                commit_watermark=True,
                watermark_cursor=baseline_cursor,
            )
            assert s_ok.status == "SUCCEEDED"

            future_wm = datetime(2026, 12, 31, tzinfo=timezone.utc)
            b_fail = ingest_api_records_to_bronze(
                conn,
                "fdic_financials",
                [
                    {
                        "fdic_row_id": "628_20261231",
                        "cert": "628",
                        "name": "JPMORGAN CHASE BANK NA",
                        "repdte": "20261231",
                        "asset": "4250000000",
                    }
                ],
                source_endpoint="https://api.fdic.gov/banks/financials?filters=CERT:628",
                batch_manager=mgr,
                watermark_to=future_wm,
            )

            def broken_validator(*_args, **_kwargs) -> ValidationOutcome:
                raise RuntimeError("Simulated FDIC Silver crash")

            with pytest.raises(RuntimeError, match="Simulated FDIC Silver crash"):
                validate_and_load_public_silver(
                    conn,
                    "fdic_financials",
                    b_fail.batch_id,
                    validator_fn=broken_validator,
                    batch_manager=mgr,
                    commit_watermark=True,
                    watermark_cursor="20261231",
                )

            wm_val, wm_cur, _ = mgr.get_watermark_state(conn, "fdic_financials")
            assert wm_val == baseline_wm
            assert wm_cur == baseline_cursor

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT last_successful_batch_id FROM meta.source_registry WHERE source_name = 'fdic_financials';"
                )
                assert cur.fetchone()[0] == b_ok.batch_id
                cur.execute(
                    "SELECT status FROM meta.ingestion_batches WHERE batch_id = %s;",
                    (b_fail.batch_id,),
                )
                assert cur.fetchone()[0] == "FAILED"
    finally:
        _cleanup_fdic_rows()


@pytest.mark.skipif(
    os.getenv("FINVAULT_SKIP_LIVE_PUBLIC_APIS") == "1",
    reason="Live FDIC BankFind network check skipped via FINVAULT_SKIP_LIVE_PUBLIC_APIS=1.",
)
def test_live_fdic_bankfind_three_banks_end_to_end_ingestion() -> None:
    """Verify real keyless FDIC BankFind Bronze + Silver ingestion for CERTs 628, 3510, and 7213."""
    _cleanup_fdic_rows()
    try:
        with get_connection() as conn:
            res = ADAPTER.ingest(
                conn,
                certs=[628, 3510, 7213],
                start_repdte="20250101",
                incremental=False,
                commit_watermarks=True,
            )
            assert res.institutions.status == "SUCCEEDED"
            assert res.institutions.rows_accepted == 3
            assert res.institutions.rows_rejected == 0

            assert res.financials.status == "SUCCEEDED"
            assert res.financials.rows_accepted >= 12
            assert res.financials.rows_rejected == 0
            assert res.watermarks_committed is True

            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT cert, state_code, is_active
                    FROM silver.fdic_institutions
                    ORDER BY cert ASC;
                    """
                )
                inst_rows = cur.fetchall()
                assert [r[0] for r in inst_rows] == [628, 3510, 7213]
                assert all(r[2] is True for r in inst_rows)

                cur.execute(
                    """
                    SELECT cert, repdte, asset_thousands, liab_thousands, eq_thousands, eqtot_thousands, netinc_ytd_thousands
                    FROM silver.fdic_financials
                    WHERE cert = 628
                    ORDER BY repdte DESC
                    LIMIT 1;
                    """
                )
                jpm_latest = cur.fetchone()
                assert jpm_latest is not None
                _, _, asset_k, liab_k, eq_k, eqtot_k, _ = jpm_latest
                # JPMorgan total assets exceed $3 trillion -> > 3,000,000,000 in USD thousands
                assert asset_k > 3_000_000_000
                assert eq_k is not None and eqtot_k is not None
                assert abs(asset_k - (liab_k + eqtot_k)) <= 5

                cur.execute(
                    """
                    SELECT last_successful_batch_id, data_origin
                    FROM meta.source_registry
                    WHERE source_name IN ('fdic_institutions', 'fdic_financials')
                    ORDER BY source_name;
                    """
                )
                assert cur.fetchall() == [
                    (res.financials.batch_id, "REAL_PUBLIC"),
                    (res.institutions.batch_id, "REAL_PUBLIC"),
                ]
    finally:
        _cleanup_fdic_rows()
