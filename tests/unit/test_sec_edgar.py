"""Unit tests for SEC EDGAR client, Fair Access rate/header rules, XBRL extraction, and Silver validators."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json

import httpx
import pandas as pd
import pytest

from ingestion.adapters import get_domain_adapter, get_source_validator
from ingestion.clients.sec_edgar import (
    SecEdgarClient,
    extract_companyfacts_records,
    extract_submission_record,
    normalize_cik_10,
    should_fetch_companyfacts,
    validate_sec_user_agent,
)
from ingestion.http_client import PublicApiError, ResilientHttpClient
from ingestion.validators.sec_rules import (
    INSTANT_PERIOD_START_SENTINEL,
    validate_sec_companyfacts,
    validate_sec_submissions,
)


def test_user_agent_and_fair_access_rate_limit_validation() -> None:
    ua = validate_sec_user_agent("FinVaultWarehouse/1.0 (finvault-opensource@proton.me)")
    assert "FinVaultWarehouse/1.0" in ua

    for bad_ua in ("", "   ", "FinVaultWarehouse/1.0", "python-httpx/0.28.1 (bot@example.com)"):
        with pytest.raises(ValueError, match="SEC Fair Access"):
            validate_sec_user_agent(bad_ua)

    with pytest.raises(ValueError, match="min_interval_seconds >= 0.25"):
        SecEdgarClient(
            user_agent="FinVaultWarehouse/1.0 (finvault-opensource@proton.me)",
            min_interval_seconds=0.05,
        )


def test_cik_normalization_preserves_malformed_values_for_quarantine() -> None:
    assert normalize_cik_10(320193) == "0000320193"
    assert normalize_cik_10("19617") == "0000019617"
    assert normalize_cik_10("0000789019") == "0000789019"
    assert normalize_cik_10("BAD-CIK") == "BAD-CIK"
    assert normalize_cik_10(None) == ""


def test_extract_companyfacts_comparative_fy_amendments_and_absent_concepts() -> None:
    # Simulates a bank (JPM-style: no OperatingIncomeLoss) and comparative multi-year facts
    # inside a single 2026 10-K that all carry fy=2026, plus a 10-K/A restatement.
    payload = {
        "cik": 19617,
        "entityName": "JPMORGAN CHASE & CO",
        "facts": {
            "us-gaap": {
                "RevenuesNetOfInterestExpense": {
                    "label": "Revenues, Net of Interest Expense",
                    "units": {
                        "USD": [
                            {
                                "start": "2024-01-01",
                                "end": "2024-12-31",
                                "val": 177500000000,
                                "accn": "0000019617-26-000010",
                                "fy": 2026,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2026-02-18",
                                "frame": "CY2024",
                            },
                            {
                                "start": "2025-01-01",
                                "end": "2025-12-31",
                                "val": 182447000000,
                                "accn": "0000019617-26-000010",
                                "fy": 2026,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2026-02-18",
                                "frame": "CY2025",
                            },
                            {
                                # 10-K/A restatement of 2025 revenue
                                "start": "2025-01-01",
                                "end": "2025-12-31",
                                "val": 182900000000,
                                "accn": "0000019617-26-000055",
                                "fy": 2026,
                                "fp": "FY",
                                "form": "10-K/A",
                                "filed": "2026-03-15",
                                "frame": "CY2025",
                            },
                            {
                                # Pre-2020 historical row filtered by min_end_date
                                "start": "2018-01-01",
                                "end": "2018-12-31",
                                "val": 109000000000,
                                "accn": "0000019617-19-000010",
                                "fy": 2018,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2019-02-20",
                            },
                            {
                                # Non-periodic 8-K filtered out
                                "start": "2025-01-01",
                                "end": "2025-12-31",
                                "val": 182447000000,
                                "accn": "0000019617-26-000003",
                                "fy": 2026,
                                "fp": "FY",
                                "form": "8-K",
                                "filed": "2026-01-15",
                            },
                        ]
                    },
                },
                "Assets": {
                    "label": "Assets",
                    "units": {
                        "USD": [
                            {
                                "end": "2025-12-31",
                                "val": 4985000000000,
                                "accn": "0000019617-26-000010",
                                "fy": 2026,
                                "fp": "FY",
                                "form": "10-K",
                                "filed": "2026-02-18",
                                "frame": "CY2025Q4I",
                            }
                        ]
                    },
                },
            }
        },
    }

    records, inspected = extract_companyfacts_records(payload, min_end_date="2020-01-01")
    assert inspected == 6
    assert len(records) == 4
    concepts = {r["concept"] for r in records}
    assert concepts == {"RevenuesNetOfInterestExpense", "Assets"}
    # OperatingIncomeLoss and Liabilities were absent in payload -> never synthesized!
    assert "OperatingIncomeLoss" not in concepts
    assert "Liabilities" not in concepts

    rev_rows = [r for r in records if r["concept"] == "RevenuesNetOfInterestExpense"]
    assert len(rev_rows) == 3
    assert {(r["end_date"], r["accn"], r["val"]) for r in rev_rows} == {
        ("2024-12-31", "0000019617-26-000010", 177500000000),
        ("2025-12-31", "0000019617-26-000010", 182447000000),
        ("2025-12-31", "0000019617-26-000055", 182900000000),
    }


def test_incremental_submissions_skip_logic_and_http_429_503_retries() -> None:
    sub_aapl = {
        "cik": "0000320193",
        "name": "Apple Inc.",
        "entityType": "operating",
        "sic": "3571",
        "sicDescription": "Electronic Computers",
        "tickers": ["AAPL"],
        "exchanges": ["Nasdaq"],
        "fiscalYearEnd": "0925",
        "stateOfIncorporation": "CA",
        "category": "Large accelerated filer",
        "filings": {
            "recent": {
                "form": ["4", "10-K"],
                "filingDate": ["2026-11-19", "2026-10-01"],
                "accessionNumber": ["0000320193-26-000050", "0000320193-26-000026"],
            }
        },
    }
    sub_jpm = {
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
                "form": ["10-Q"],
                "filingDate": ["2026-11-12"],
                "accessionNumber": ["0000019617-26-000099"],
            }
        },
    }
    cf_jpm = {
        "cik": 19617,
        "entityName": "JPMORGAN CHASE & CO",
        "facts": {
            "us-gaap": {
                "NetIncomeLoss": {
                    "label": "Net Income (Loss)",
                    "units": {
                        "USD": [
                            {
                                "start": "2026-07-01",
                                "end": "2026-09-30",
                                "val": 15305000000,
                                "accn": "0000019617-26-000099",
                                "fy": 2026,
                                "fp": "Q3",
                                "form": "10-Q",
                                "filed": "2026-11-12",
                                "frame": "CY2026Q3",
                            }
                        ]
                    },
                }
            }
        },
    }

    call_counts: dict[str, int] = {}
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert "FinVaultWarehouse/1.0" in request.headers.get("User-Agent", "")
        path = request.url.path
        call_counts[path] = call_counts.get(path, 0) + 1
        attempt = call_counts[path]

        if path.endswith("CIK0000320193.json") and "/submissions/" in path:
            if attempt == 1:
                return httpx.Response(429, headers={"Retry-After": "1.5"}, text="rate limited")
            return httpx.Response(200, json=sub_aapl)
        if path.endswith("CIK0000019617.json") and "/submissions/" in path:
            return httpx.Response(200, json=sub_jpm)
        if path.endswith("CIK0000019617.json") and "/companyfacts/" in path:
            if attempt == 1:
                return httpx.Response(503, text="service unavailable")
            return httpx.Response(200, json=cf_jpm)
        raise AssertionError(f"Unexpected HTTP call to {path}")

    http = ResilientHttpClient(
        headers={"User-Agent": "FinVaultWarehouse/1.0 (finvault-opensource@proton.me)"},
        min_interval_seconds=0.0,
        max_retries=2,
        backoff_base_seconds=0.5,
        transport=httpx.MockTransport(handler),
        sleep_fn=sleeps.append,
    )
    client = SecEdgarClient(
        user_agent="FinVaultWarehouse/1.0 (finvault-opensource@proton.me)",
        http_client=http,
    )

    wm = datetime(2026, 11, 10, tzinfo=timezone.utc)
    sync = client.fetch_sync_payloads(
        ["0000320193", "0000019617"],
        incremental=True,
        companyfacts_watermark=wm,
        lookback_days=7,  # cutoff = 2026-11-03 -> AAPL 2026-10-01 skipped, JPM 2026-11-12 fetched!
        populated_ciks={"0000320193", "0000019617"},
    )

    assert sync.skipped_companyfacts_ciks == ("0000320193",)
    assert sync.fetched_companyfacts_ciks == ("0000019617",)
    assert "/api/xbrl/companyfacts/CIK0000320193.json" not in call_counts
    assert call_counts["/submissions/CIK0000320193.json"] == 2  # 429 -> 200
    assert call_counts["/api/xbrl/companyfacts/CIK0000019617.json"] == 2  # 503 -> 200
    assert 1.5 in sleeps  # Retry-After honored
    assert len(sync.companyfact_records) == 1
    assert sync.companyfacts_watermark_cursor == "2026-11-12:0000019617-26-000099"

    # Unpopulated CIK is backfilled even if its latest filing predates lookback cutoff
    rec, periodic = extract_submission_record(sub_aapl)
    assert rec["latest_filing_date"] == "2026-10-01"
    assert (
        should_fetch_companyfacts(
            "0000320193",
            periodic,
            incremental=True,
            watermark_value=wm,
            lookback_days=7,
            populated_ciks={"0000019617"},  # AAPL not yet populated!
        )
        is True
    )


def test_sec_http_exhausted_retries_raises_public_api_error() -> None:
    http = ResilientHttpClient(
        headers={"User-Agent": "FinVaultWarehouse/1.0 (finvault-opensource@proton.me)"},
        min_interval_seconds=0.0,
        max_retries=1,
        backoff_base_seconds=0.01,
        transport=httpx.MockTransport(lambda _req: httpx.Response(503, text="down")),
        sleep_fn=lambda _s: None,
    )
    client = SecEdgarClient(
        user_agent="FinVaultWarehouse/1.0 (finvault-opensource@proton.me)",
        http_client=http,
    )
    with pytest.raises(PublicApiError) as exc_info:
        client.fetch_submissions("0000320193")
    assert exc_info.value.status_code == 503


def test_validate_sec_submissions_and_companyfacts_edge_cases_and_quarantine() -> None:
    sub_df = pd.DataFrame(
        [
            {
                "bronze_row_id": 1,
                "source_row_number": 1,
                "record_hash": "h1",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "entity_type": "operating",
                "sic": "6021",
                "sic_description": "National Commercial Banks",
                "tickers_json": json.dumps(["JPM", "JPM-PC"]),
                "exchanges_json": json.dumps(["NYSE", "NYSE"]),
                "fiscal_year_end": "1231",
                "state_of_incorporation": "DE",
                "filer_category": "Large accelerated filer",
                "latest_filing_date": "2026-11-04",
                "latest_accession_number": "0000019617-26-000090",
            },
            {
                # Malformed CIK
                "bronze_row_id": 2,
                "source_row_number": 2,
                "record_hash": "h2",
                "raw_payload_json": "{}",
                "cik": "BADCIK",
                "entity_name": "Bad Corp",
                "entity_type": "operating",
                "sic": "3571",
                "sic_description": "Computers",
                "tickers_json": "[]",
                "exchanges_json": "[]",
                "fiscal_year_end": "1231",
                "state_of_incorporation": "CA",
                "filer_category": None,
                "latest_filing_date": None,
                "latest_accession_number": None,
            },
            {
                # Duplicate CIK
                "bronze_row_id": 3,
                "source_row_number": 3,
                "record_hash": "h3",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "entity_type": "operating",
                "sic": "6021",
                "sic_description": "National Commercial Banks",
                "tickers_json": "[]",
                "exchanges_json": "[]",
                "fiscal_year_end": "1231",
                "state_of_incorporation": "DE",
                "filer_category": None,
                "latest_filing_date": None,
                "latest_accession_number": None,
            },
        ]
    )
    sub_out = validate_sec_submissions(sub_df, "batch_sub_unit")
    assert sub_out.rows_received == 3
    assert sub_out.rows_accepted == 1
    assert sub_out.rows_rejected == 2
    assert sub_out.invalid_format_count == 1
    assert sub_out.duplicate_count == 1
    assert bool(sub_out.accepted_df.iloc[0]["is_bank_or_financial"]) is True
    assert sub_out.accepted_df.iloc[0]["primary_ticker"] == "JPM"

    facts_df = pd.DataFrame(
        [
            # 1. Valid original 10-K duration fact
            {
                "bronze_row_id": 10,
                "source_row_number": 1,
                "record_hash": "f1",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "NetCashProvidedByUsedInOperatingActivities",
                "concept_label": "Operating Cash Flow",
                "unit": "USD",
                "start_date": "2026-01-01",
                "end_date": "2026-09-30",
                "val": "-203883000000",  # Negative cash flow is valid!
                "accn": "0000019617-26-000080",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": None,
            },
            # 2. Valid 10-Q/A restatement for the SAME period -> BOTH preserved!
            {
                "bronze_row_id": 11,
                "source_row_number": 2,
                "record_hash": "f2",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "NetCashProvidedByUsedInOperatingActivities",
                "concept_label": "Operating Cash Flow",
                "unit": "USD",
                "start_date": "2026-01-01",
                "end_date": "2026-09-30",
                "val": "-201000000000",
                "accn": "0000019617-26-000095",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q/A",
                "filed": "2026-11-18",
                "frame": None,
            },
            # 3. Valid instant Assets fact (start_date=None -> period_start_date_key=1900-01-01)
            {
                "bronze_row_id": 12,
                "source_row_number": 3,
                "record_hash": "f3",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "Assets",
                "concept_label": "Assets",
                "unit": "USD",
                "start_date": None,
                "end_date": "2026-09-30",
                "val": "5091545000000",
                "accn": "0000019617-26-000080",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": "CY2026Q3I",
            },
            # 4. Negative Assets -> quarantined (SEC_NEGATIVE_ASSETS)
            {
                "bronze_row_id": 13,
                "source_row_number": 4,
                "record_hash": "f4",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "Assets",
                "concept_label": "Assets",
                "unit": "USD",
                "start_date": None,
                "end_date": "2025-12-31",
                "val": "-100",
                "accn": "0000019617-26-000080",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": None,
            },
            # 5. Malformed accession number -> quarantined (SEC_MALFORMED_ACCN)
            {
                "bronze_row_id": 14,
                "source_row_number": 5,
                "record_hash": "f5",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "Assets",
                "concept_label": "Assets",
                "unit": "USD",
                "start_date": None,
                "end_date": "2025-12-31",
                "val": "100",
                "accn": "INVALID_ACCN",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": None,
            },
            # 6. Invalid date -> quarantined (SEC_INVALID_DATE)
            {
                "bronze_row_id": 15,
                "source_row_number": 6,
                "record_hash": "f6",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "Assets",
                "concept_label": "Assets",
                "unit": "USD",
                "start_date": None,
                "end_date": "2026-99-99",
                "val": "100",
                "accn": "0000019617-26-000080",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": None,
            },
            # 7. Orphan CIK -> quarantined (SEC_ORPHAN_CIK)
            {
                "bronze_row_id": 16,
                "source_row_number": 7,
                "record_hash": "f7",
                "raw_payload_json": "{}",
                "cik": "0000999999",
                "entity_name": "Unknown Corp",
                "taxonomy": "us-gaap",
                "concept": "Assets",
                "concept_label": "Assets",
                "unit": "USD",
                "start_date": None,
                "end_date": "2026-09-30",
                "val": "500",
                "accn": "0000999999-26-000001",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": None,
            },
            # 8. Exact duplicate of row 3 -> quarantined (SEC_DUPLICATE_OBSERVATION)
            {
                "bronze_row_id": 17,
                "source_row_number": 8,
                "record_hash": "f3_dup",
                "raw_payload_json": "{}",
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "taxonomy": "us-gaap",
                "concept": "Assets",
                "concept_label": "Assets",
                "unit": "USD",
                "start_date": None,
                "end_date": "2026-09-30",
                "val": "5091545000000",
                "accn": "0000019617-26-000080",
                "fy": "2026",
                "fp": "Q3",
                "form": "10-Q",
                "filed": "2026-11-04",
                "frame": "CY2026Q3I",
            },
        ]
    )

    facts_out = validate_sec_companyfacts(
        facts_df,
        "batch_facts_unit",
        valid_ciks_override={"0000019617"},
    )
    assert facts_out.rows_received == 8
    assert facts_out.rows_accepted == 3
    assert facts_out.rows_rejected == 5
    assert facts_out.invalid_domain_or_range_count == 1  # negative Assets
    assert facts_out.invalid_format_count == 2  # bad accn + bad date
    assert facts_out.referential_failure_count == 1  # orphan CIK
    assert facts_out.duplicate_count == 1  # duplicate observation

    accepted_accns = set(facts_out.accepted_df["accn"].tolist())
    assert accepted_accns == {"0000019617-26-000080", "0000019617-26-000095"}
    instant_row = facts_out.accepted_df.loc[facts_out.accepted_df["concept"] == "Assets"].iloc[0]
    assert bool(instant_row["is_instant"]) is True
    assert instant_row["start_date"] is None
    assert instant_row["period_start_date_key"] == INSTANT_PERIOD_START_SENTINEL


def test_adapter_and_validator_registry_discovery() -> None:
    adapter = get_domain_adapter("sec_edgar")
    assert adapter.domain == "sec_edgar"
    assert adapter.sources == ("sec_submissions", "sec_companyfacts")
    assert callable(get_source_validator("sec_submissions"))
    assert callable(get_source_validator("sec_companyfacts"))
