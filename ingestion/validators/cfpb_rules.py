"""Vectorized Silver validation and quarantine rules for CFPB Consumer Complaints."""

from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any

import numpy as np
import pandas as pd
import psycopg

from ingestion.public_ingestor import compute_record_hash
from ingestion.sources.public_schemas import CFPB_COMPLAINTS_SCHEMA
from ingestion.validators.rules import (
    FailureTracker,
    ValidationOutcome,
    build_issues_frame,
    parse_dates,
    parse_timestamps,
)

CFPB_REQUIRED_COLUMNS: tuple[str, ...] = (
    "complaint_id",
    "date_received",
    "product",
    "issue",
    "company",
)

MAX_COMPLAINT_ID_LENGTH = 64
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")

_STATE_TERRITORY_ALIASES: dict[str, str] = {
    "UNITED STATES MINOR OUTLYING ISLANDS": "UM",
    "ARMED FORCES AMERICAS": "AA",
    "ARMED FORCES EUROPE": "AE",
    "ARMED FORCES PACIFIC": "AP",
}

_DISPUTED_CANONICAL_MAP: dict[str, str] = {
    "YES": "Yes",
    "NO": "No",
    "N/A": "N/A",
}


def _clean_text_series(df: pd.DataFrame, col: str) -> pd.Series:
    """Return a stripped string Series with None/NaN mapped to empty string."""
    if col not in df.columns:
        return pd.Series([""] * len(df), index=df.index, dtype=object)
    raw = df[col]
    return raw.where(~raw.isna(), "").astype(str).str.strip()


def _parse_cfpb_timestamps(series: pd.Series) -> pd.Series:
    """Parse CFPB ISO-8601 timestamps (including `.000Z` ms, microsecond offsets, and `YYYY-MM-DD`)."""
    cleaned = series.where(~series.isna(), "").astype(str).str.strip()
    parsed = parse_timestamps(cleaned)
    still_missing = (cleaned != "") & parsed.isna()
    if still_missing.any():
        iso_flex = pd.to_datetime(
            cleaned.where(still_missing, ""),
            format="ISO8601",
            utc=True,
            errors="coerce",
        ).dt.as_unit("ns")
        parsed = parsed.fillna(iso_flex)

    still_missing = (cleaned != "") & parsed.isna()
    if still_missing.any():
        date_only = parse_dates(cleaned.where(still_missing, ""))
        date_utc = date_only.dt.tz_localize("UTC").dt.as_unit("ns")
        parsed = parsed.fillna(date_utc)
    return parsed


def _normalize_optional_str(val: str, *, max_len: int | None = None) -> str | None:
    if not val:
        return None
    return val[:max_len] if max_len is not None else val


def _normalize_state(val: str) -> str | None:
    if not val:
        return None
    upper = val.upper()
    mapped = _STATE_TERRITORY_ALIASES.get(upper, upper)
    return mapped[:16]


def _normalize_disputed(val: str) -> str | None:
    if not val:
        return None
    upper = val.upper()
    if upper in _DISPUTED_CANONICAL_MAP:
        return _DISPUTED_CANONICAL_MAP[upper]
    return val[:16]


def _summarize_cfpb_failure_counts(tracker: FailureTracker) -> dict[str, int]:
    if not tracker.failed.any():
        return {
            "duplicate_count": 0,
            "null_failure_count": 0,
            "invalid_format_count": 0,
            "invalid_domain_or_range_count": 0,
            "referential_failure_count": 0,
        }
    codes = pd.Series(tracker.rule_code[tracker.failed])
    return {
        "duplicate_count": int(codes.isin({"CFPB_DUPLICATE_COMPLAINT_ID"}).sum()),
        "null_failure_count": int(codes.isin({"CFPB_MISSING_REQUIRED"}).sum()),
        "invalid_format_count": int(codes.isin({"CFPB_INVALID_ID", "CFPB_INVALID_TIMESTAMP"}).sum()),
        "invalid_domain_or_range_count": int(codes.isin({"CFPB_INVALID_TIMELY"}).sum()),
        "referential_failure_count": 0,
    }


def validate_cfpb_complaints(
    bronze_df: pd.DataFrame,
    batch_id: str,
    conn: psycopg.Connection | None = None,
    watermark_cutoff: datetime | None = None,
) -> ValidationOutcome:
    """Validate Bronze CFPB complaint rows into standardized Silver rows and Quarantine ERROR issues.

    Enforces Mandatory Correction #2:
    - `complaint_id` is validated as an opaque, non-empty trimmed string (`<= 64` chars), NEVER numeric-only.
    - All optional attributes (`date_sent_to_company`, `sub_product`, `sub_issue`, `state`, `zip_code`,
      `tags`, `submitted_via`, `company_response`, `company_public_response`, `timely`,
      `consumer_consent_provided`, `consumer_disputed`, `complaint_what_happened`) are strictly nullable.
    - Quarantine receives ONLY rejected `ERROR` rows so `rows_received == rows_accepted + rows_rejected`.
    """
    del conn  # CFPB complaints have no Silver parent foreign-key table lookup.

    n = len(bronze_df)
    if n == 0:
        empty_accepted = pd.DataFrame(columns=list(CFPB_COMPLAINTS_SCHEMA.silver_columns))
        empty_tracker = FailureTracker(0)
        return ValidationOutcome(
            source_name="cfpb_complaints",
            accepted_df=empty_accepted,
            issues_df=build_issues_frame(
                bronze_df,
                empty_tracker,
                batch_id,
                "cfpb_complaints",
                "complaint_id",
            ),
            rows_received=0,
            rows_accepted=0,
            rows_rejected=0,
            duplicate_count=0,
            null_failure_count=0,
            invalid_format_count=0,
            invalid_domain_or_range_count=0,
            referential_failure_count=0,
            late_arrival_count=0,
        )

    df = bronze_df.reset_index(drop=True).copy()
    tracker = FailureTracker(n)

    cid_s = _clean_text_series(df, "complaint_id")
    date_rec_s = _clean_text_series(df, "date_received")
    date_sent_s = _clean_text_series(df, "date_sent_to_company")
    product_s = _clean_text_series(df, "product")
    sub_product_s = _clean_text_series(df, "sub_product")
    issue_s = _clean_text_series(df, "issue")
    sub_issue_s = _clean_text_series(df, "sub_issue")
    company_s = _clean_text_series(df, "company")
    state_s = _clean_text_series(df, "state")
    zip_s = _clean_text_series(df, "zip_code")
    tags_s = _clean_text_series(df, "tags")
    consent_s = _clean_text_series(df, "consumer_consent_provided")
    submitted_via_s = _clean_text_series(df, "submitted_via")
    comp_resp_s = _clean_text_series(df, "company_response")
    comp_pub_resp_s = _clean_text_series(df, "company_public_response")
    timely_s = _clean_text_series(df, "timely")
    disputed_s = _clean_text_series(df, "consumer_disputed")
    narrative_s = _clean_text_series(df, "complaint_what_happened")

    df["_issue_record_id"] = cid_s

    # 1. Required fields check (opaque non-empty complaint_id, date_received, product, issue, company)
    missing_mask = (
        (cid_s == "")
        | (date_rec_s == "")
        | (product_s == "")
        | (issue_s == "")
        | (company_s == "")
    )
    tracker.record(
        missing_mask,
        "CFPB_MISSING_REQUIRED",
        "Missing Required CFPB Complaint Field",
        "COMPLETENESS",
        "One or more required fields (complaint_id, date_received, product, issue, company) are null or empty.",
        severity="ERROR",
    )

    # 2. Opaque complaint_id length & printable character validation (never numeric-only!)
    invalid_id_mask = np.array(
        [
            bool(val) and (len(val) > MAX_COMPLAINT_ID_LENGTH or bool(_CONTROL_CHAR_RE.search(val)))
            for val in cid_s.tolist()
        ],
        dtype=bool,
    )
    tracker.record(
        invalid_id_mask,
        "CFPB_INVALID_ID",
        "Invalid CFPB Complaint Identifier",
        "VALIDITY",
        f"complaint_id must be a non-empty opaque string of at most {MAX_COMPLAINT_ID_LENGTH} printable characters.",
        severity="ERROR",
    )

    # 3. Timestamp format & chronological consistency validation
    parsed_rec = _parse_cfpb_timestamps(date_rec_s)
    parsed_sent = _parse_cfpb_timestamps(date_sent_s)

    bad_rec_ts = (date_rec_s != "") & parsed_rec.isna()
    bad_sent_ts = (date_sent_s != "") & parsed_sent.isna()
    # Allow up to 24h tolerance for legacy pre-2018 CFPB date-granularity EST midnight timestamps,
    # while rejecting genuinely inverted date_sent_to_company timestamps before date_received.
    inverted_sent_ts = (
        (~parsed_rec.isna())
        & (~parsed_sent.isna())
        & (parsed_sent < (parsed_rec - pd.Timedelta(days=1)))
    )
    tracker.record(
        bad_rec_ts | bad_sent_ts | inverted_sent_ts,
        "CFPB_INVALID_TIMESTAMP",
        "Invalid or Chronologically Inverted CFPB Timestamp",
        "VALIDITY",
        "date_received or date_sent_to_company is malformed or date_sent_to_company precedes date_received.",
        severity="ERROR",
    )

    # 4. Optional timely indicator domain validation ('Yes' / 'No' when provided)
    timely_upper = timely_s.str.upper()
    bad_timely_mask = (timely_s != "") & (~timely_upper.isin({"YES", "NO"}))
    tracker.record(
        bad_timely_mask,
        "CFPB_INVALID_TIMELY",
        "Invalid CFPB Timely Response Flag",
        "VALIDITY",
        "Non-empty timely value must be 'Yes' or 'No'.",
        severity="ERROR",
    )

    # 5. Deterministic intra-batch complaint_id deduplication (keep first valid row, quarantine extras)
    dup_mask = np.zeros(n, dtype=bool)
    seen_batch_ids: set[str] = set()
    cid_list = cid_s.tolist()
    for idx in range(n):
        if tracker.failed[idx]:
            continue
        cid_val = cid_list[idx]
        if cid_val in seen_batch_ids:
            dup_mask[idx] = True
        else:
            seen_batch_ids.add(cid_val)

    tracker.record(
        dup_mask,
        "CFPB_DUPLICATE_COMPLAINT_ID",
        "Duplicate CFPB Complaint ID in Batch",
        "UNIQUENESS",
        "Duplicate complaint_id encountered within the same Bronze ingestion batch.",
        severity="ERROR",
    )

    wm_cutoff_utc: datetime | None = None
    if watermark_cutoff is not None:
        wm_cutoff_utc = (
            watermark_cutoff.astimezone(timezone.utc)
            if watermark_cutoff.tzinfo is not None
            else watermark_cutoff.replace(tzinfo=timezone.utc)
        )

    accepted_indices = np.flatnonzero(~tracker.failed)
    late_count = 0
    rows_out: list[dict[str, Any]] = []

    for idx in accepted_indices:
        cid_val = cid_list[idx]
        rec_ts: pd.Timestamp = parsed_rec.iat[idx]
        rec_dt = rec_ts.to_pydatetime()
        rec_date = rec_dt.date()

        sent_ts = parsed_sent.iat[idx]
        sent_dt = None if pd.isna(sent_ts) else sent_ts.to_pydatetime()

        prod_v = product_s.iat[idx]
        sub_prod_v = _normalize_optional_str(sub_product_s.iat[idx])
        issue_v = issue_s.iat[idx]
        sub_issue_v = _normalize_optional_str(sub_issue_s.iat[idx])
        comp_v = company_s.iat[idx]
        state_v = _normalize_state(state_s.iat[idx])
        zip_v = _normalize_optional_str(zip_s.iat[idx], max_len=16)
        tags_v = _normalize_optional_str(tags_s.iat[idx])
        consent_v = _normalize_optional_str(consent_s.iat[idx], max_len=64)
        sub_via_v = _normalize_optional_str(submitted_via_s.iat[idx])
        comp_resp_v = _normalize_optional_str(comp_resp_s.iat[idx])
        comp_pub_v = _normalize_optional_str(comp_pub_resp_s.iat[idx])

        t_up = timely_upper.iat[idx]
        if t_up == "YES":
            timely_v: str | None = "Yes"
            is_timely_v: bool | None = True
        elif t_up == "NO":
            timely_v = "No"
            is_timely_v = False
        else:
            timely_v = None
            is_timely_v = None

        disputed_v = _normalize_disputed(disputed_s.iat[idx])
        narrative_v = _normalize_optional_str(narrative_s.iat[idx])

        is_late = bool(wm_cutoff_utc is not None and rec_dt < wm_cutoff_utc)
        if is_late:
            late_count += 1

        hash_payload: dict[str, Any] = {
            "complaint_id": cid_val,
            "date_received": rec_dt.isoformat(),
            "received_date": rec_date.isoformat(),
            "date_sent_to_company": sent_dt.isoformat() if sent_dt is not None else None,
            "product": prod_v,
            "sub_product": sub_prod_v,
            "issue": issue_v,
            "sub_issue": sub_issue_v,
            "company": comp_v,
            "state": state_v,
            "zip_code": zip_v,
            "tags": tags_v,
            "consumer_consent_provided": consent_v,
            "submitted_via": sub_via_v,
            "company_response": comp_resp_v,
            "company_public_response": comp_pub_v,
            "timely": timely_v,
            "is_timely": is_timely_v,
            "consumer_disputed": disputed_v,
            "complaint_what_happened": narrative_v,
        }
        rec_hash = compute_record_hash(hash_payload)

        rows_out.append(
            {
                "complaint_id": cid_val,
                "date_received": rec_dt,
                "received_date": rec_date,
                "date_sent_to_company": sent_dt,
                "product": prod_v,
                "sub_product": sub_prod_v,
                "issue": issue_v,
                "sub_issue": sub_issue_v,
                "company": comp_v,
                "state": state_v,
                "zip_code": zip_v,
                "tags": tags_v,
                "consumer_consent_provided": consent_v,
                "submitted_via": sub_via_v,
                "company_response": comp_resp_v,
                "company_public_response": comp_pub_v,
                "timely": timely_v,
                "is_timely": is_timely_v,
                "consumer_disputed": disputed_v,
                "complaint_what_happened": narrative_v,
                "is_late_arrival": is_late,
                "record_hash": rec_hash,
                "batch_id": batch_id,
                "bronze_row_id": int(df["bronze_row_id"].iat[idx]),
            }
        )

    if rows_out:
        accepted_df = pd.DataFrame(rows_out, columns=list(CFPB_COMPLAINTS_SCHEMA.silver_columns))
        for obj_col in ("date_sent_to_company", "is_timely", "bronze_row_id"):
            accepted_df[obj_col] = pd.Series([r[obj_col] for r in rows_out], dtype=object)
    else:
        accepted_df = pd.DataFrame(columns=list(CFPB_COMPLAINTS_SCHEMA.silver_columns))

    counts = _summarize_cfpb_failure_counts(tracker)
    return ValidationOutcome(
        source_name="cfpb_complaints",
        accepted_df=accepted_df,
        issues_df=build_issues_frame(
            df,
            tracker,
            batch_id,
            "cfpb_complaints",
            "_issue_record_id",
        ),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=late_count,
        **counts,
    )


VALIDATORS = {
    "cfpb_complaints": validate_cfpb_complaints,
}
