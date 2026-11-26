"""Unit tests for Stage 3 FDIC BankFind client, Silver/Quarantine validators, and YTD-to-quarter helpers."""

from __future__ import annotations

from datetime import date, datetime, timezone

import httpx
import pandas as pd
import pytest

from ingestion.adapters import get_domain_adapter, get_source_validator
from ingestion.clients.fdic import (
    FDIC_MIN_INTERVAL_SECONDS,
    FdicApiClient,
    build_fdic_cert_filter,
    build_financials_filter,
    build_institutions_filter,
)
from ingestion.http_client import PublicApiError, ResilientHttpClient
from ingestion.validators.fdic_rules import (
    compute_fdic_standalone_quarterly_flows,
    derive_standalone_quarterly_value,
    validate_fdic_financials,
    validate_fdic_institutions,
)


def _make_bronze_institutions_df(rows: list[dict]) -> pd.DataFrame:
    defaults = {
        "cert": "628",
        "fed_rssd": "852218",
        "name": "JPMorgan Chase Bank, National Association",
        "city": "Columbus",
        "stalp": "OH",
        "stname": "Ohio",
        "zip": "43240",
        "active": "1",
        "bkclass": "N",
        "chrtagnt": "OCC",
        "regagnt": "OCC",
        "fdicregn": "Chicago",
        "estymd": "01/01/1824",
        "insdate": "01/01/1934",
        "endefymd": "12/31/9999",
        "dateupdt": "11/11/2026",
        "repdte": "09/30/2026",
        "risdate": "09/30/2026",
        "lei": "7H6GLXDRUGQFU57RNE97",
        "rssdhcr": "1039502",
        "namehcr": "JPMORGAN CHASE&CO",
        "offdom": "5205",
        "webaddr": "www.jpmorganchase.com",
    }
    built = []
    for idx, r in enumerate(rows, start=1):
        merged = {**defaults, **r}
        merged.setdefault("bronze_row_id", idx)
        merged.setdefault("source_row_number", idx)
        merged.setdefault("record_hash", f"{idx:064x}")
        merged.setdefault("raw_payload_json", "{}")
        built.append(merged)
    return pd.DataFrame(built)


def _make_bronze_financials_df(rows: list[dict]) -> pd.DataFrame:
    defaults = {
        "fdic_row_id": "628_20260930",
        "cert": "628",
        "rssdid": "852218",
        "name": "JPMORGAN CHASE BANK NA",
        "city": "COLUMBUS",
        "stalp": "OH",
        "active": "1",
        "bkclass": "N",
        "callform": "31",
        "repdte": "20260930",
        "risdate": "20260930",
        "effdate": "20250201",
        "asset": "4174631000",
        "liab": "3843018000",
        "eq": "331583000",
        "eqtot": "331613000",
        "dep": "2901316000",
        "depdom": "2285468000",
        "depfor": "615848000",
        "depins": "905857000",
        "coredep": "2028871000",
        "lnlsnet": "1582013000",
        "sc": "822299000",
        "chbal": "330677000",
        "intinc": "129756000",
        "eintexp": "52024000",
        "nim": "77732000",
        "nonii": "57092000",
        "nonix": "73788000",
        "elnatr": "7958000",
        "netinc": "44485000",
        "roa": "1.479543",
        "roaptx": "1.895618",
        "roe": "17.64",
        "nimy": "2.8818",
        "idt1cer": "14.1854",
        "rbcrwaj": "15.3676",
        "rbc1aaj": "7.2408",
        "numemp": "228342",
        "offdom": "5205",
    }
    built = []
    for idx, r in enumerate(rows, start=1):
        merged = {**defaults, **r}
        merged.setdefault("bronze_row_id", idx)
        merged.setdefault("source_row_number", idx)
        merged.setdefault("record_hash", f"{idx:064x}")
        merged.setdefault("raw_payload_json", "{}")
        built.append(merged)
    return pd.DataFrame(built)


def test_fdic_filter_builders_and_sort_guard() -> None:
    assert build_fdic_cert_filter([628]) == "CERT:628"
    assert build_fdic_cert_filter([628, "3510", 628, 7213]) == "(CERT:628 OR CERT:3510 OR CERT:7213)"

    inst_flt = build_institutions_filter(
        certs=[628, 3510],
        updated_since="11/01/2026",
        active_only=True,
    )
    assert inst_flt == '(CERT:628 OR CERT:3510) AND ACTIVE:1 AND DATEUPDT:["2026-11-01" TO "9999-12-31"]'

    fin_flt = build_financials_filter(
        certs=[628],
        start_repdte="2025-03-31",
        end_repdte="20260930",
    )
    assert fin_flt == "CERT:628 AND REPDTE:[20250331 TO 20260930]"

    with pytest.raises(ValueError, match="start_repdte"):
        build_financials_filter(start_repdte="20260930", end_repdte="20250331")

    with FdicApiClient(min_interval_seconds=0.05) as client:
        # Enforces minimum 0.4s spacing on owned ResilientHttpClient
        assert client._http.min_interval_seconds >= FDIC_MIN_INTERVAL_SECONDS
        with pytest.raises(ValueError, match="sort_by='ID'"):
            client._paginate_endpoint(
                "financials",
                filters="",
                fields="CERT,REPDTE",
                sort_by="ID",
                field_map=(("CERT", "cert"),),
            )


def test_fdic_client_pagination_301_redirect_and_429_503_retries() -> None:
    calls: list[tuple[str, dict[str, str], int]] = []
    sleeps: list[float] = []
    attempts = {"inst": 0, "fin_p2": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        calls.append((str(request.url.host) + request.url.path, params, len(calls) + 1))

        # Simulate legacy 301 redirect from banks.data.fdic.gov/api/* -> api.fdic.gov/banks/*
        if request.url.host == "banks.data.fdic.gov":
            new_path = request.url.path.replace("/api/", "/banks/", 1)
            q = f"?{request.url.query.decode()}" if request.url.query else ""
            return httpx.Response(
                301,
                headers={"Location": f"https://api.fdic.gov{new_path}{q}"},
            )

        if request.url.path == "/banks/institutions":
            attempts["inst"] += 1
            if attempts["inst"] == 1:
                return httpx.Response(429, headers={"Retry-After": "1.25"}, text="rate limited")
            assert params["sort_by"] == "CERT"
            return httpx.Response(
                200,
                json={
                    "meta": {
                        "total": 1,
                        "index": {
                            "name": "institutions_20261124151804",
                            "createTimestamp": "2026-11-24T18:30:22Z",
                        },
                    },
                    "data": [
                        {
                            "data": {
                                "CERT": 628,
                                "FED_RSSD": "852218",
                                "NAME": "JPMorgan Chase Bank, National Association",
                                "ACTIVE": 1,
                                "STALP": "OH",
                                "DATEUPDT": "11/11/2026",
                                "REPDTE": "09/30/2026",
                            },
                            "score": 1,
                        }
                    ],
                },
            )

        if request.url.path == "/banks/financials":
            assert params["sort_by"] == "REPDTE"
            offset = int(params["offset"])
            if offset == 0:
                return httpx.Response(
                    200,
                    json={
                        "meta": {
                            "total": 3,
                            "index": {
                                "name": "risview_20261119164126",
                                "createTimestamp": "2026-11-19T16:41:28Z",
                            },
                        },
                        "data": [
                            {"data": {"ID": "628_20260331", "CERT": 628, "REPDTE": "20260331", "ASSET": 4016571000}},
                            {"data": {"ID": "628_20260630", "CERT": 628, "REPDTE": "20260630", "ASSET": 4091315000}},
                        ],
                    },
                )
            if offset == 2:
                attempts["fin_p2"] += 1
                if attempts["fin_p2"] == 1:
                    return httpx.Response(503, text="upstream unavailable")
                return httpx.Response(
                    200,
                    json={
                        "meta": {"total": 3},
                        "data": [
                            {"data": {"ID": "628_20260930", "CERT": 628, "REPDTE": "20260930", "ASSET": 4174631000}},
                        ],
                    },
                )

        raise AssertionError(f"Unexpected request: {request.url}")

    http = ResilientHttpClient(
        min_interval_seconds=0.0,
        max_retries=2,
        backoff_base_seconds=0.5,
        transport=httpx.MockTransport(handler),
        sleep_fn=sleeps.append,
    )
    client = FdicApiClient(
        base_url="https://banks.data.fdic.gov/api",
        page_size=2,
        http_client=http,
    )

    sync = client.fetch_sync_payloads(
        incremental=False,
        certs=[628],
        start_repdte="20260101",
    )
    assert sync.institutions.rows_fetched == 1
    assert sync.institutions.watermark_to == datetime(2026, 11, 11, tzinfo=timezone.utc)
    assert sync.institutions.watermark_cursor == "2026-11-11"

    assert sync.financials.rows_fetched == 3
    assert sync.financials.pages_fetched == 2
    assert sync.financials.watermark_to == datetime(2026, 9, 30, tzinfo=timezone.utc)
    assert sync.financials.watermark_cursor == "20260930"
    assert 1.25 in sleeps  # Retry-After honored on 429
    assert 0.5 in sleeps  # Exponential backoff honored on 503


def test_fdic_client_raises_after_exhausting_retries() -> None:
    http = ResilientHttpClient(
        min_interval_seconds=0.0,
        max_retries=1,
        transport=httpx.MockTransport(lambda _req: httpx.Response(503, text="down")),
        sleep_fn=lambda _s: None,
    )
    client = FdicApiClient(http_client=http)
    with pytest.raises(PublicApiError) as exc_info:
        client.fetch_institutions(certs=[628])
    assert exc_info.value.status_code == 503


def test_eq_vs_eqtot_distinction_and_native_thousands_preservation() -> None:
    df = _make_bronze_financials_df(
        [
            {
                # JPMorgan: EQ=331,583,000 ($331.583B bank equity) vs EQTOT=331,613,000 ($331.613B incl. $30M minority interest)
                "cert": "628",
                "repdte": "20260930",
                "asset": "4174631000",
                "liab": "3843018000",
                "eq": "331583000",
                "eqtot": "331613000",
                "dep": "2901316000",
                "depdom": "2285468000",
                "depfor": "615848000",
            },
            {
                # Distressed community bank: negative equity & net loss, ROE reported as None/'NA'
                "fdic_row_id": "99999_20260930",
                "cert": "99999",
                "rssdid": "0",
                "name": "DISTRESSED COMMUNITY BANK",
                "repdte": "20260930",
                "asset": "120000",
                "liab": "125000",
                "eq": "-5000",
                "eqtot": "-5000",
                "dep": "110000",
                "depdom": "110000",
                "depfor": None,
                "netinc": "-8400",
                "roa": "-2.75",
                "roe": "NA",
            },
        ]
    )

    outcome = validate_fdic_financials(df, batch_id="batch_fdic_fin_1")
    assert outcome.rows_received == 2
    assert outcome.rows_accepted == 2
    assert outcome.rows_rejected == 0

    jpm = outcome.accepted_df.iloc[0]
    assert jpm["asset_thousands"] == 4_174_631_000
    assert jpm["liab_thousands"] == 3_843_018_000
    assert jpm["eq_thousands"] == 331_583_000
    assert jpm["eqtot_thousands"] == 331_613_000
    assert jpm["eq_thousands"] != jpm["eqtot_thousands"]
    assert jpm["liab_thousands"] + jpm["eqtot_thousands"] == jpm["asset_thousands"]
    assert jpm["cet1_ratio_pct"] == pytest.approx(14.1854)
    assert jpm["total_rbc_ratio_pct"] == pytest.approx(15.3676)
    assert jpm["tier1_leverage_ratio_pct"] == pytest.approx(7.2408)

    distressed = outcome.accepted_df.iloc[1]
    assert distressed["rssdid"] is None  # '0' normalized to None
    assert distressed["eq_thousands"] == -5000
    assert distressed["eqtot_thousands"] == -5000
    assert distressed["netinc_ytd_thousands"] == -8400
    assert distressed["roe_pct"] is None
    assert distressed["depfor_thousands"] is None


def test_ytd_to_standalone_quarterly_conversion_year_rollover_and_missing_prior_quarters() -> None:
    # Direct scalar checks
    assert derive_standalone_quarterly_value(report_quarter=1, current_ytd=13_974_000) == 13_974_000
    assert (
        derive_standalone_quarterly_value(
            report_quarter=2,
            current_ytd=31_335_000,
            prev_ytd=13_974_000,
            prev_report_quarter=1,
            same_calendar_year=True,
        )
        == 17_361_000
    )
    # Q3 when only Q1 exists (prev_report_quarter=1 != 2) -> MUST return None!
    assert (
        derive_standalone_quarterly_value(
            report_quarter=3,
            current_ytd=44_485_000,
            prev_ytd=13_974_000,
            prev_report_quarter=1,
            same_calendar_year=True,
        )
        is None
    )
    # Q2 when prior observation is Q4 of previous year (same_calendar_year=False) -> MUST return None!
    assert (
        derive_standalone_quarterly_value(
            report_quarter=2,
            current_ytd=31_335_000,
            prev_ytd=49_644_000,
            prev_report_quarter=4,
            same_calendar_year=False,
        )
        is None
    )

    # DataFrame check with intentionally out-of-order rows, year rollover, and missing prior quarters!
    fin_df = pd.DataFrame(
        [
            # Bank 628: Full 2025 Q4 + full 2026 Q1..Q4 supplied OUT OF ORDER
            {"cert": 628, "repdte": date(2026, 9, 30), "netinc_ytd_thousands": 44_485_000, "intinc_ytd_thousands": 129_756_000, "eintexp_ytd_thousands": 52_024_000},
            {"cert": 628, "repdte": date(2025, 12, 31), "netinc_ytd_thousands": 49_644_000, "intinc_ytd_thousands": 166_696_000, "eintexp_ytd_thousands": 68_850_000},
            {"cert": 628, "repdte": date(2026, 3, 31), "netinc_ytd_thousands": 13_974_000, "intinc_ytd_thousands": 41_764_000, "eintexp_ytd_thousands": 16_448_000},
            {"cert": 628, "repdte": date(2026, 12, 31), "netinc_ytd_thousands": 58_485_000, "intinc_ytd_thousands": 173_756_000, "eintexp_ytd_thousands": 69_024_000},
            {"cert": 628, "repdte": date(2026, 6, 30), "netinc_ytd_thousands": 31_335_000, "intinc_ytd_thousands": 84_603_000, "eintexp_ytd_thousands": 33_751_000},
            # Bank 3510: Missing Q2 (has Q1, Q3, Q4)!
            # -> Q1 is valid (7,000), Q3 MUST be None (missing Q2!), Q4 IS valid (29,000 - 20,500 = 8,500 because Q3 exists!)
            {"cert": 3510, "repdte": date(2026, 3, 31), "netinc_ytd_thousands": 7_000, "intinc_ytd_thousands": 20_000, "eintexp_ytd_thousands": 8_000},
            {"cert": 3510, "repdte": date(2026, 9, 30), "netinc_ytd_thousands": 20_500, "intinc_ytd_thousands": 61_000, "eintexp_ytd_thousands": 25_000},
            {"cert": 3510, "repdte": date(2026, 12, 31), "netinc_ytd_thousands": 29_000, "intinc_ytd_thousands": 82_000, "eintexp_ytd_thousands": 34_000},
            # Bank 7213: Starts mid-year at Q2 (missing Q1) -> Q2 MUST be None!
            {"cert": 7213, "repdte": date(2026, 6, 30), "netinc_ytd_thousands": 12_000, "intinc_ytd_thousands": 35_000, "eintexp_ytd_thousands": 15_000},
        ]
    )

    enriched = compute_fdic_standalone_quarterly_flows(fin_df)
    # Preserves input row count and order
    assert len(enriched) == len(fin_df)
    by_key = {(int(r["cert"]), r["repdte"]): r for _, r in enriched.iterrows()}

    # 2025 Q4 without 2025 Q3 -> None!
    assert by_key[(628, date(2025, 12, 31))]["netinc_qtr_thousands"] is None

    # Year rollover: 2026 Q1 = 2026 Q1 YTD (does NOT subtract 2025 Q4!)
    assert by_key[(628, date(2026, 3, 31))]["netinc_qtr_thousands"] == 13_974_000
    assert by_key[(628, date(2026, 6, 30))]["netinc_qtr_thousands"] == 17_361_000
    assert by_key[(628, date(2026, 9, 30))]["netinc_qtr_thousands"] == 13_150_000
    assert by_key[(628, date(2026, 12, 31))]["netinc_qtr_thousands"] == 14_000_000
    assert by_key[(628, date(2026, 9, 30))]["intinc_qtr_thousands"] == 45_153_000
    assert by_key[(628, date(2026, 9, 30))]["eintexp_qtr_thousands"] == 18_273_000

    # Bank 3510: Q1 valid, Q3 is None (Q2 missing!), Q4 valid (Q3 present!)
    assert by_key[(3510, date(2026, 3, 31))]["netinc_qtr_thousands"] == 7_000
    assert by_key[(3510, date(2026, 9, 30))]["netinc_qtr_thousands"] is None
    assert by_key[(3510, date(2026, 9, 30))]["intinc_qtr_thousands"] is None
    assert by_key[(3510, date(2026, 9, 30))]["has_prior_same_year_quarter"] is False
    assert by_key[(3510, date(2026, 12, 31))]["netinc_qtr_thousands"] == 8_500
    assert by_key[(3510, date(2026, 12, 31))]["has_prior_same_year_quarter"] is True

    # Bank 7213: Q2 without Q1 -> None!
    assert by_key[(7213, date(2026, 6, 30))]["netinc_qtr_thousands"] is None


def test_fdic_institutions_and_financials_quarantine_reconciliation() -> None:
    inst_df = _make_bronze_institutions_df(
        [
            {"cert": "628", "dateupdt": "11/11/2026"},  # Valid
            {"cert": "628", "dateupdt": "11/12/2026"},  # Duplicate CERT
            {"cert": "", "name": "Missing Cert Bank"},  # Null key
            {"cert": "3510", "dateupdt": "99/99/2026"},  # Bad date
            {"cert": "7213", "active": "9"},  # Invalid flag
        ]
    )
    inst_out = validate_fdic_institutions(
        inst_df,
        batch_id="b_inst_q",
        watermark_cutoff=datetime(2026, 11, 15, tzinfo=timezone.utc),
    )
    assert inst_out.rows_received == 5
    assert inst_out.rows_accepted == 1
    assert inst_out.rows_rejected == 4
    assert inst_out.rows_received == inst_out.rows_accepted + inst_out.rows_rejected
    assert inst_out.late_arrival_count == 1
    assert set(inst_out.issues_df["severity"]) == {"ERROR"}
    assert set(inst_out.issues_df["failed_rule_code"]) == {
        "FDIC_DUPLICATE_KEY",
        "FDIC_NULL_KEY",
        "FDIC_INVALID_DATE",
        "FDIC_INVALID_FLAG",
    }

    fin_df = _make_bronze_financials_df(
        [
            {"cert": "628", "repdte": "20260930"},  # Valid
            {"cert": "628", "repdte": "20260930"},  # Duplicate (cert, repdte)
            {"cert": "3510", "repdte": "99991231"},  # Sentinel repdte rejected!
            {"cert": "7213", "repdte": "20260930", "asset": "-100"},  # Negative asset
            {"cert": "3511", "repdte": "20260930", "dep": "1000", "depdom": "1500"},  # depdom > dep + 5
            {"cert": "3512", "repdte": "", "asset": "50000"},  # Missing repdte
            {"cert": "3513", "repdte": "20260930", "asset": "NOT_A_NUM"},  # Non-numeric asset
        ]
    )
    fin_out = validate_fdic_financials(fin_df, batch_id="b_fin_q")
    assert fin_out.rows_received == 7
    assert fin_out.rows_accepted == 1
    assert fin_out.rows_rejected == 6
    assert fin_out.rows_received == fin_out.rows_accepted + fin_out.rows_rejected
    assert set(fin_out.issues_df["severity"]) == {"ERROR"}
    assert set(fin_out.issues_df["failed_rule_code"]) == {
        "FDIC_DUPLICATE_KEY",
        "FDIC_INVALID_DATE",
        "FDIC_NEGATIVE_BALANCE",
        "FDIC_NULL_KEY",
        "FDIC_INVALID_NUMERIC",
    }


def test_fdic_domain_adapter_and_validator_registry() -> None:
    adapter = get_domain_adapter("fdic")
    assert adapter.domain == "fdic"
    assert adapter.dag_id == "finvault_fdic_pipeline"
    assert adapter.sources == ("fdic_institutions", "fdic_financials")
    assert callable(get_source_validator("fdic_institutions"))
    assert callable(get_source_validator("fdic_financials"))
