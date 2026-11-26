"""Unit tests for Stage 4 CFPB API client, search_after cursor pagination, and Silver validation rules."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any

import httpx
import pandas as pd
import pytest

from ingestion.adapters import get_domain_adapter, get_source_validator
from ingestion.adapters.cfpb import ADAPTER
from ingestion.clients.cfpb import (
    CFPB_COMPLAINTS_API_URL,
    CFPB_MIN_INTERVAL_SECONDS,
    CfpbApiClient,
    compute_cfpb_watermark,
    format_search_after_cursor,
    parse_search_after_cursor,
    resolve_cfpb_date_window,
)
from ingestion.http_client import PublicApiError, ResilientHttpClient
from ingestion.validators.cfpb_rules import validate_cfpb_complaints


def _make_bronze_df(rows: list[dict[str, Any]]) -> pd.DataFrame:
    records: list[dict[str, Any]] = []
    base_cols = [
        "complaint_id",
        "date_received",
        "date_sent_to_company",
        "product",
        "sub_product",
        "issue",
        "sub_issue",
        "company",
        "state",
        "zip_code",
        "tags",
        "consumer_consent_provided",
        "submitted_via",
        "company_response",
        "company_public_response",
        "timely",
        "consumer_disputed",
        "complaint_what_happened",
    ]
    for idx, r in enumerate(rows, start=1):
        rec: dict[str, Any] = {
            "bronze_row_id": idx,
            "source_row_number": idx,
            "record_hash": f"{idx:064x}",
            "raw_payload_json": json.dumps(r, sort_keys=True, default=str),
        }
        for col in base_cols:
            rec[col] = r.get(col)
        records.append(rec)
    return pd.DataFrame(records)


def test_cfpb_opaque_complaint_ids_and_all_optional_nulls_accepted() -> None:
    df = _make_bronze_df(
        [
            # Opaque alphanumeric complaint_id + ALL optional fields absent/None
            {
                "complaint_id": "CFPB-2026_ALPHA:001/A",
                "date_received": "2026-11-20T14:22:10.000Z",
                "product": "Checking or savings account",
                "issue": "Managing an account",
                "company": "JPMORGAN CHASE & CO.",
                "date_sent_to_company": None,
                "sub_product": None,
                "sub_issue": None,
                "state": None,
                "zip_code": None,
                "tags": None,
                "consumer_consent_provided": None,
                "submitted_via": None,
                "company_response": None,
                "company_public_response": None,
                "timely": None,
                "consumer_disputed": None,
                "complaint_what_happened": None,
            },
            # Standard numeric string ID + masked ZIP + territory alias + legacy fields populated
            {
                "complaint_id": "33624989",
                "date_received": "2026-11-21T08:00:00.000Z",
                "date_sent_to_company": "2026-11-21T09:30:00.000Z",
                "product": "Credit card",
                "sub_product": "General-purpose credit card or charge card",
                "issue": "Billing disputes",
                "sub_issue": "Problem with a purchase shown on your statement",
                "company": "BANK OF AMERICA, NATIONAL ASSOCIATION",
                "state": "United States Minor Outlying Islands",
                "zip_code": "953XX",
                "tags": "Older American, Servicemember",
                "consumer_consent_provided": "Consent provided",
                "submitted_via": "Web",
                "company_response": "Closed with explanation",
                "company_public_response": "Company has responded to the consumer and the CFPB",
                "timely": "Yes",
                "consumer_disputed": "No",
                "complaint_what_happened": "Redacted narrative text XXXX.",
            },
        ]
    )

    outcome = validate_cfpb_complaints(df, batch_id="batch_cfpb_unit_1")
    assert outcome.rows_received == 2
    assert outcome.rows_accepted == 2
    assert outcome.rows_rejected == 0
    assert outcome.issues_df.empty

    row0 = outcome.accepted_df.iloc[0]
    assert row0["complaint_id"] == "CFPB-2026_ALPHA:001/A"
    assert row0["sub_product"] is None
    assert row0["state"] is None
    assert row0["submitted_via"] is None
    assert row0["company_response"] is None
    assert row0["timely"] is None
    assert row0["is_timely"] is None
    assert row0["consumer_consent_provided"] is None
    assert row0["consumer_disputed"] is None
    assert row0["complaint_what_happened"] is None

    row1 = outcome.accepted_df.iloc[1]
    assert row1["state"] == "UM"
    assert row1["zip_code"] == "953XX"
    assert row1["is_timely"] is True


def test_cfpb_validation_quarantines_only_error_rows_with_exact_reconciliation() -> None:
    wm_cutoff = datetime(2026, 11, 15, 0, 0, tzinfo=timezone.utc)
    df = _make_bronze_df(
        [
            # 1. Valid on-time row
            {
                "complaint_id": "CMP-VALID-01",
                "date_received": "2026-11-18T12:00:00.000Z",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
                "timely": "No",
            },
            # 2. Valid late-arrival row (accepted, flagged is_late_arrival=True, NOT quarantined)
            {
                "complaint_id": "CMP-LATE-02",
                "date_received": "2026-11-10T05:00:00.000Z",
                "product": "Debt collection",
                "issue": "Attempts to collect debt not owed",
                "company": "CITIBANK, N.A.",
            },
            # 3. Blank complaint_id -> CFPB_MISSING_REQUIRED
            {
                "complaint_id": "   ",
                "date_received": "2026-11-18T12:00:00.000Z",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
            },
            # 4. Overlong (>64 chars) complaint_id -> CFPB_INVALID_ID
            {
                "complaint_id": "ID-" + ("X" * 65),
                "date_received": "2026-11-18T12:00:00.000Z",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
            },
            # 5. Malformed date_received -> CFPB_INVALID_TIMESTAMP
            {
                "complaint_id": "CMP-BAD-TS",
                "date_received": "not-a-timestamp",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
            },
            # 6. Chronologically inverted date_sent_to_company -> CFPB_INVALID_TIMESTAMP
            {
                "complaint_id": "CMP-INVERTED-TS",
                "date_received": "2026-11-18T12:00:00.000Z",
                "date_sent_to_company": "2026-11-01T12:00:00.000Z",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
            },
            # 7. Invalid timely flag -> CFPB_INVALID_TIMELY
            {
                "complaint_id": "CMP-BAD-TIMELY",
                "date_received": "2026-11-18T12:00:00.000Z",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
                "timely": "Pending",
            },
            # 8. Intra-batch duplicate complaint_id -> CFPB_DUPLICATE_COMPLAINT_ID
            {
                "complaint_id": "CMP-VALID-01",
                "date_received": "2026-11-18T12:05:00.000Z",
                "product": "Mortgage",
                "issue": "Trouble during payment process",
                "company": "WELLS FARGO & COMPANY",
            },
        ]
    )

    outcome = validate_cfpb_complaints(df, batch_id="batch_cfpb_unit_2", watermark_cutoff=wm_cutoff)
    assert outcome.rows_received == 8
    assert outcome.rows_accepted == 2
    assert outcome.rows_rejected == 6
    assert outcome.rows_received == outcome.rows_accepted + outcome.rows_rejected
    assert len(outcome.issues_df) == outcome.rows_rejected
    assert set(outcome.issues_df["severity"].tolist()) == {"ERROR"}

    assert outcome.null_failure_count == 1
    assert outcome.invalid_format_count == 3
    assert outcome.invalid_domain_or_range_count == 1
    assert outcome.duplicate_count == 1
    assert outcome.late_arrival_count == 1

    accepted_by_id = outcome.accepted_df.set_index("complaint_id")
    assert bool(accepted_by_id.loc["CMP-VALID-01", "is_late_arrival"]) is False
    assert bool(accepted_by_id.loc["CMP-VALID-01", "is_timely"]) is False
    assert bool(accepted_by_id.loc["CMP-LATE-02", "is_late_arrival"]) is True


def test_cfpb_search_after_pagination_cursor_resume_and_overlap_deduplication() -> None:
    captured_requests: list[dict[str, str]] = []

    def _hit(cid: str, epoch_ms: int, dt_iso: str) -> dict[str, Any]:
        return {
            "_index": "complaint-public-v1",
            "_id": cid,
            "_source": {
                "complaint_id": cid,
                "date_received": dt_iso,
                "product": "Credit card",
                "issue": "Advertising and marketing",
                "company": "CAPITAL ONE FINANCIAL CORPORATION",
            },
            "sort": [epoch_ms, cid],
        }

    all_pages = {
        None: [
            _hit("CMP_A1", 1763600001000, "2025-11-20T00:53:21.000Z"),
            _hit("CMP_A2", 1763600002000, "2025-11-20T00:53:22.000Z"),
        ],
        "1763600002000_CMP_A2": [
            # Intentional overlap of CMP_A2 to verify cross-page duplicate prevention
            _hit("CMP_A2", 1763600002000, "2025-11-20T00:53:22.000Z"),
            _hit("CMP_A3", 1763600003000, "2025-11-20T00:53:23.000Z"),
        ],
        "1763600003000_CMP_A3": [
            _hit("CMP_A4", 1763600004000, "2025-11-20T00:53:24.000Z"),
        ],
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        qp = dict(request.url.params)
        captured_requests.append(qp)
        assert "frm" not in qp
        assert qp.get("no_aggs") == "true"
        assert qp.get("sort") == "created_date_asc"
        cursor = qp.get("search_after")
        hits = all_pages.get(cursor, [])
        return httpx.Response(
            200,
            json={
                "took": 5,
                "timed_out": False,
                "hits": {"total": {"value": 4, "relation": "eq"}, "hits": hits},
                "_meta": {"license": "CC0", "last_updated": "2026-11-24T12:00:00-05:00"},
            },
        )

    http = ResilientHttpClient(
        transport=httpx.MockTransport(_handler),
        min_interval_seconds=0.0,
        sleep_fn=lambda _: None,
    )
    client = CfpbApiClient(page_size=2, http_client=http)

    # Part 1: Fetch first 2 complaints and save next_search_after cursor
    part1 = client.fetch_complaints(
        date_received_min="2025-11-20",
        date_received_max="2025-11-21",
        page_size=2,
        max_records=2,
    )
    assert [r["complaint_id"] for r in part1.records] == ["CMP_A1", "CMP_A2"]
    assert part1.pages_fetched == 1
    assert part1.next_search_after == "1763600002000_CMP_A2"
    assert part1.license_name == "CC0"

    # Part 2: Resume from part1.next_search_after across overlapping page 2 + final page 3
    # Pre-seed CMP_A2 scenario: also test full 4-record walk across overlap in one call
    full_walk = client.fetch_complaints(
        date_received_min="2025-11-20",
        date_received_max="2025-11-21",
        page_size=2,
        max_records=10,
    )
    assert [r["complaint_id"] for r in full_walk.records] == [
        "CMP_A1",
        "CMP_A2",
        "CMP_A3",
        "CMP_A4",
    ]
    assert full_walk.duplicates_skipped == 1
    assert full_walk.rows_fetched == 5
    assert full_walk.watermark_cursor == "1763600004000_CMP_A4"

    # Explicit resume from saved cursor 1763600003000_CMP_A3 fetches only CMP_A4
    resumed = client.fetch_complaints(
        date_received_min="2025-11-20",
        date_received_max="2025-11-21",
        page_size=2,
        max_records=10,
        resume_search_after="1763600003000_CMP_A3",
    )
    assert [r["complaint_id"] for r in resumed.records] == ["CMP_A4"]
    assert captured_requests[-1]["search_after"] == "1763600003000_CMP_A3"


def test_cfpb_retries_on_429_424_503_and_rejects_standalone_frm() -> None:
    attempts = 0
    sleeps: list[float] = []

    def _flaky_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "1.5"}, json={"detail": "rate limited"})
        if attempts == 2:
            return httpx.Response(424, json={"error": "There was an error calling OpenSearch"})
        if attempts == 3:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(
            200,
            json={
                "took": 3,
                "timed_out": False,
                "hits": {
                    "total": {"value": 1, "relation": "eq"},
                    "hits": [
                        {
                            "_id": "CMP-RETRY-OK",
                            "_source": {
                                "complaint_id": "CMP-RETRY-OK",
                                "date_received": "2026-11-22T10:00:00.000Z",
                                "product": "Checking or savings account",
                                "issue": "Opening an account",
                                "company": "ALLY FINANCIAL INC.",
                            },
                            "sort": [1795341600000, "CMP-RETRY-OK"],
                        }
                    ],
                },
            },
        )

    http = ResilientHttpClient(
        transport=httpx.MockTransport(_flaky_handler),
        min_interval_seconds=0.0,
        max_retries=3,
        backoff_base_seconds=0.5,
        sleep_fn=sleeps.append,
    )
    client = CfpbApiClient(http_client=http)
    payload = client.fetch_complaints(max_records=5)
    assert attempts == 4
    assert len(payload.records) == 1
    assert payload.records[0]["complaint_id"] == "CMP-RETRY-OK"
    assert sleeps[0] == pytest.approx(1.5)

    with pytest.raises(ValueError, match="frm"):
        client.fetch_complaints(extra_params={"frm": 100})

    with pytest.raises(ValueError, match="page_size"):
        CfpbApiClient(page_size=1001)

    default_client = CfpbApiClient(min_interval_seconds=0.1)
    try:
        assert default_client._http.min_interval_seconds >= CFPB_MIN_INTERVAL_SECONDS
    finally:
        default_client.close()


def test_cfpb_cursor_helpers_date_window_and_registry_wiring() -> None:
    cursor = format_search_after_cursor([1795471287000, "CFPB_OPAQUE_ID_99"])
    assert cursor == "1795471287000_CFPB_OPAQUE_ID_99"
    assert parse_search_after_cursor(cursor) == (1795471287000, "CFPB_OPAQUE_ID_99")

    with pytest.raises(ValueError):
        parse_search_after_cursor("invalidcursorwithoutunderscore")

    wm_dt, wm_cur = compute_cfpb_watermark(
        [
            ("2026-11-20T10:00:00.000Z", "A-100"),
            ("2026-11-22T15:30:00.000Z", "B-200"),
            ("2026-11-22T15:30:00.000Z", "B-205"),
        ]
    )
    assert wm_dt == datetime(2026, 11, 22, 15, 30, tzinfo=timezone.utc)
    assert wm_cur is not None and wm_cur.endswith("_B-205")

    min_iso, max_iso, _ = resolve_cfpb_date_window(
        incremental=True,
        watermark_value=datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc),
        lookback_days=21,
    )
    assert min_iso == "2026-11-04"
    assert max_iso is None

    assert get_domain_adapter("cfpb") is ADAPTER
    assert get_source_validator("cfpb_complaints") is not None
    assert CFPB_COMPLAINTS_API_URL.endswith("/search/api/v1/")
