"""Vectorized Silver validation and quarantine rules for SEC EDGAR Bronze datasets."""

from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import json
import re
from typing import Any

import numpy as np
import pandas as pd
import psycopg

from ingestion.clients.sec_edgar import (
    ALLOWED_SEC_FORMS,
    DURATION_US_GAAP_CONCEPTS,
    INSTANT_US_GAAP_CONCEPTS,
    NON_NEGATIVE_US_GAAP_CONCEPTS,
)
from ingestion.public_ingestor import compute_record_hash
from ingestion.sources.public_schemas import (
    SEC_COMPANYFACTS_SCHEMA,
    SEC_SUBMISSIONS_SCHEMA,
)
from ingestion.validators.rules import (
    FailureTracker,
    ValidationOutcome,
    build_issues_frame,
    missing_required_mask,
    parse_dates,
    parse_decimals,
)

INSTANT_PERIOD_START_SENTINEL = date(1900, 1, 1)

_CIK_10_RE = re.compile(r"^(?!0000000000$)\d{10}$")
_ACCN_RE = re.compile(r"^\d{10}-\d{2}-\d{6}$")
_FYE_RE = re.compile(r"^(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])$")


def _empty_issues_frame() -> pd.DataFrame:
    return pd.DataFrame(
        columns=[
            "batch_id",
            "source_name",
            "bronze_row_id",
            "source_row_number",
            "source_record_id",
            "raw_record",
            "failed_rule_code",
            "failed_rule_name",
            "quality_dimension",
            "explanation",
            "severity",
        ]
    )


def _summarize_sec_counts(
    tracker: FailureTracker,
    *,
    duplicate_codes: set[str],
    null_codes: set[str],
    format_codes: set[str],
    domain_codes: set[str],
    referential_codes: set[str],
) -> dict[str, int]:
    if not tracker.failed.any():
        return {
            "duplicate_count": 0,
            "null_failure_count": 0,
            "invalid_format_count": 0,
            "invalid_domain_or_range_count": 0,
            "referential_failure_count": 0,
        }
    codes = tracker.rule_code[tracker.failed]
    return {
        "duplicate_count": int(np.sum(np.isin(codes, list(duplicate_codes)))),
        "null_failure_count": int(np.sum(np.isin(codes, list(null_codes)))),
        "invalid_format_count": int(np.sum(np.isin(codes, list(format_codes)))),
        "invalid_domain_or_range_count": int(np.sum(np.isin(codes, list(domain_codes)))),
        "referential_failure_count": int(np.sum(np.isin(codes, list(referential_codes)))),
    }


def _parse_string_list_json(raw_val: Any) -> list[str] | None:
    """Parse a JSON-encoded list of strings; return None if malformed."""
    if raw_val is None:
        return []
    text = str(raw_val).strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, list):
        return None
    cleaned: list[str] = []
    for item in parsed:
        if item is None:
            continue
        s = str(item).strip()
        if s:
            cleaned.append(s)
    return cleaned


def _is_bank_or_financial_sic(sic_val: str | None) -> bool:
    if not sic_val:
        return False
    digits = sic_val.strip()
    if not digits.isdigit():
        return False
    code = int(digits)
    return 6000 <= code <= 6799


def _load_valid_sec_ciks(conn: psycopg.Connection | None) -> set[str]:
    if conn is None:
        return set()
    with conn.cursor() as cur:
        cur.execute("SELECT cik FROM silver.sec_companies;")
        return {str(r[0]).strip() for r in cur.fetchall() if r and r[0]}


def validate_sec_submissions(
    df: pd.DataFrame,
    batch_id: str,
    conn: psycopg.Connection | None = None,
    watermark_cutoff: datetime | None = None,
) -> ValidationOutcome:
    """Validate `bronze.sec_submissions` into `silver.sec_companies`."""
    del conn  # unused; sec_submissions is the parent entity dimension
    if df.empty:
        return ValidationOutcome(
            source_name="sec_submissions",
            accepted_df=pd.DataFrame(columns=list(SEC_SUBMISSIONS_SCHEMA.silver_columns)),
            issues_df=_empty_issues_frame(),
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

    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = FailureTracker(n)

    tracker.record(
        missing_required_mask(df, SEC_SUBMISSIONS_SCHEMA.required_columns),
        "SEC_SUB_MISSING_REQUIRED",
        "Required SEC submission field missing",
        "COMPLETENESS",
        "cik or entity_name is null or blank.",
    )

    cik_s = df["cik"].fillna("").astype(str).str.strip()
    tracker.record(
        ~cik_s.str.match(_CIK_10_RE),
        "SEC_MALFORMED_CIK",
        "Malformed SEC CIK",
        "VALIDITY",
        "cik must be a 10-digit zero-padded numeric identifier (e.g. 0000320193).",
    )

    fye_s = df["fiscal_year_end"].fillna("").astype(str).str.strip()
    bad_fye = (fye_s != "") & (~fye_s.str.match(_FYE_RE))
    tracker.record(
        bad_fye,
        "SEC_INVALID_FISCAL_YEAR_END",
        "Invalid fiscal_year_end MMDD string",
        "VALIDITY",
        "fiscal_year_end must be empty or a valid 4-digit MMDD calendar code.",
    )

    latest_dt_raw = df["latest_filing_date"].fillna("").astype(str).str.strip()
    latest_dt_parsed = parse_dates(latest_dt_raw)
    bad_filing_dt = (latest_dt_raw != "") & latest_dt_parsed.isna()
    tracker.record(
        bad_filing_dt,
        "SEC_INVALID_FILING_DATE",
        "Invalid latest_filing_date",
        "VALIDITY",
        "latest_filing_date is not a valid ISO YYYY-MM-DD date.",
    )

    latest_accn_s = df["latest_accession_number"].fillna("").astype(str).str.strip()
    bad_accn = (latest_accn_s != "") & (~latest_accn_s.str.match(_ACCN_RE))
    tracker.record(
        bad_accn,
        "SEC_MALFORMED_ACCN",
        "Malformed latest_accession_number",
        "VALIDITY",
        "latest_accession_number must match ^\\d{10}-\\d{2}-\\d{6}$.",
    )

    parsed_tickers = [_parse_string_list_json(v) for v in df["tickers_json"].tolist()]
    parsed_exchanges = [_parse_string_list_json(v) for v in df["exchanges_json"].tolist()]
    bad_json_arr = np.array(
        [t is None or e is None for t, e in zip(parsed_tickers, parsed_exchanges)],
        dtype=bool,
    )
    tracker.record(
        bad_json_arr,
        "SEC_INVALID_JSON_ARRAY",
        "Malformed tickers_json or exchanges_json",
        "VALIDITY",
        "tickers_json and exchanges_json must be valid JSON string arrays.",
    )

    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = cik_s.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "SEC_DUPLICATE_CIK",
        "Duplicate CIK in SEC submissions batch",
        "UNIQUENESS",
        "Duplicate cik record within the same SEC submissions batch.",
    )

    acc = ~tracker.failed
    acc_indices = np.flatnonzero(acc)

    late_count = 0
    if watermark_cutoff is not None and len(acc_indices) > 0:
        wm_date = (
            watermark_cutoff.astimezone(timezone.utc).date()
            if watermark_cutoff.tzinfo is not None
            else watermark_cutoff.date()
        )
        acc_dates = latest_dt_parsed.loc[acc].dt.date
        late_count = int(sum(1 for d in acc_dates.tolist() if d is not None and not pd.isna(d) and d < wm_date))

    rows_out: list[dict[str, Any]] = []
    for idx in acc_indices:
        cik_val = cik_s.iat[idx]
        entity_name_val = str(df["entity_name"].iat[idx]).strip()
        t_list = parsed_tickers[idx] or []
        e_list = parsed_exchanges[idx] or []
        primary_ticker = t_list[0][:16] if t_list else None
        primary_exchange = e_list[0][:32] if e_list else None
        entity_type = str(df["entity_type"].iat[idx] or "").strip()[:32] or None
        sic_val = str(df["sic"].iat[idx] or "").strip()[:8] or None
        sic_desc = str(df["sic_description"].iat[idx] or "").strip() or None
        is_fin = _is_bank_or_financial_sic(sic_val)
        fye_val = fye_s.iat[idx] or None
        state_inc = str(df["state_of_incorporation"].iat[idx] or "").strip()[:16] or None
        filer_cat = str(df["filer_category"].iat[idx] or "").strip() or None
        l_dt_ts = latest_dt_parsed.iat[idx]
        l_dt_val = None if pd.isna(l_dt_ts) else l_dt_ts.date()
        l_accn_val = latest_accn_s.iat[idx][:24] or None

        rec_hash = compute_record_hash(
            {
                "cik": cik_val,
                "entity_name": entity_name_val,
                "primary_ticker": primary_ticker,
                "tickers": t_list,
                "primary_exchange": primary_exchange,
                "exchanges": e_list,
                "entity_type": entity_type,
                "sic": sic_val,
                "sic_description": sic_desc,
                "is_bank_or_financial": is_fin,
                "fiscal_year_end": fye_val,
                "state_of_incorporation": state_inc,
                "filer_category": filer_cat,
                "latest_filing_date": l_dt_val.isoformat() if l_dt_val else None,
                "latest_accession_number": l_accn_val,
            }
        )
        rows_out.append(
            {
                "cik": cik_val,
                "entity_name": entity_name_val,
                "primary_ticker": primary_ticker,
                "tickers": t_list,
                "primary_exchange": primary_exchange,
                "exchanges": e_list,
                "entity_type": entity_type,
                "sic": sic_val,
                "sic_description": sic_desc,
                "is_bank_or_financial": is_fin,
                "fiscal_year_end": fye_val,
                "state_of_incorporation": state_inc,
                "filer_category": filer_cat,
                "latest_filing_date": l_dt_val,
                "latest_accession_number": l_accn_val,
                "record_hash": rec_hash,
                "batch_id": batch_id,
                "bronze_row_id": int(df["bronze_row_id"].iat[idx]),
            }
        )

    accepted_df = (
        pd.DataFrame(rows_out, columns=list(SEC_SUBMISSIONS_SCHEMA.silver_columns))
        if rows_out
        else pd.DataFrame(columns=list(SEC_SUBMISSIONS_SCHEMA.silver_columns))
    )
    counts = _summarize_sec_counts(
        tracker,
        duplicate_codes={"SEC_DUPLICATE_CIK"},
        null_codes={"SEC_SUB_MISSING_REQUIRED"},
        format_codes={
            "SEC_MALFORMED_CIK",
            "SEC_INVALID_FISCAL_YEAR_END",
            "SEC_INVALID_FILING_DATE",
            "SEC_MALFORMED_ACCN",
            "SEC_INVALID_JSON_ARRAY",
        },
        domain_codes=set(),
        referential_codes=set(),
    )
    return ValidationOutcome(
        source_name="sec_submissions",
        accepted_df=accepted_df,
        issues_df=build_issues_frame(df, tracker, batch_id, "sec_submissions", "cik"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=late_count,
        **counts,
    )


def validate_sec_companyfacts(
    df: pd.DataFrame,
    batch_id: str,
    conn: psycopg.Connection | None = None,
    watermark_cutoff: datetime | None = None,
    *,
    valid_ciks_override: set[str] | None = None,
) -> ValidationOutcome:
    """Validate `bronze.sec_companyfacts` into `silver.sec_company_facts`.

    Preserves all distinct filing-level observations keyed by
    `(cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)`, including
    comparative prior-year facts and `10-K/A` or `10-Q/A` restatements.
    """
    if df.empty:
        return ValidationOutcome(
            source_name="sec_companyfacts",
            accepted_df=pd.DataFrame(columns=list(SEC_COMPANYFACTS_SCHEMA.silver_columns)),
            issues_df=_empty_issues_frame(),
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

    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = FailureTracker(n)

    cik_s = df["cik"].fillna("").astype(str).str.strip()
    taxonomy_s = df["taxonomy"].fillna("").astype(str).str.strip()
    concept_s = df["concept"].fillna("").astype(str).str.strip()
    unit_s = df["unit"].fillna("").astype(str).str.strip()
    start_raw_s = df["start_date"].fillna("").astype(str).str.strip()
    end_raw_s = df["end_date"].fillna("").astype(str).str.strip()
    accn_s = df["accn"].fillna("").astype(str).str.strip()
    form_s = df["form"].fillna("").astype(str).str.strip().str.upper()
    filed_raw_s = df["filed"].fillna("").astype(str).str.strip()

    df = df.copy()
    df["_issue_record_id"] = (
        cik_s + ":" + concept_s + ":" + end_raw_s + ":" + accn_s
    ).str.strip(":")

    tracker.record(
        missing_required_mask(df, SEC_COMPANYFACTS_SCHEMA.required_columns),
        "SEC_FACT_MISSING_REQUIRED",
        "Required SEC XBRL fact field missing",
        "COMPLETENESS",
        "One or more required XBRL fact fields (cik, entity_name, taxonomy, concept, unit, end_date, val, accn, form, filed) are missing.",
    )

    tracker.record(
        ~cik_s.str.match(_CIK_10_RE),
        "SEC_MALFORMED_CIK",
        "Malformed SEC CIK on XBRL fact",
        "VALIDITY",
        "cik must be a 10-digit zero-padded numeric identifier.",
    )

    tracker.record(
        ~accn_s.str.match(_ACCN_RE),
        "SEC_MALFORMED_ACCN",
        "Malformed SEC accession number",
        "VALIDITY",
        "accn must match ^\\d{10}-\\d{2}-\\d{6}$.",
    )

    has_start = start_raw_s != ""
    start_dt = parse_dates(start_raw_s)
    end_dt = parse_dates(end_raw_s)
    filed_dt = parse_dates(filed_raw_s)
    bad_dates = end_dt.isna() | filed_dt.isna() | (has_start & start_dt.isna())
    tracker.record(
        bad_dates,
        "SEC_INVALID_DATE",
        "Invalid XBRL start_date, end_date, or filed date",
        "VALIDITY",
        "start_date, end_date, or filed is not a valid YYYY-MM-DD date.",
    )

    val_num = parse_decimals(df["val"]).round(2)
    tracker.record(
        val_num.isna(),
        "SEC_INVALID_NUMERIC_VAL",
        "Non-numeric XBRL val",
        "VALIDITY",
        "val cannot be parsed as a finite decimal USD amount.",
    )

    fy_raw = df["fy"].fillna("").astype(str).str.strip()
    has_fy = fy_raw != ""
    fy_num = pd.to_numeric(fy_raw, errors="coerce")
    bad_fy = has_fy & (
        fy_num.isna()
        | (~np.isfinite(fy_num.fillna(0.0)))
        | ((fy_num % 1) != 0)
        | (fy_num < 1900)
        | (fy_num > 2100)
    )
    tracker.record(
        bad_fy,
        "SEC_INVALID_FY",
        "Invalid fiscal year (fy)",
        "VALIDITY",
        "fy must be empty or a 4-digit integer year between 1900 and 2100.",
    )

    tracker.record(
        unit_s != "USD",
        "SEC_UNSUPPORTED_UNIT",
        "Unsupported XBRL unit",
        "VALIDITY",
        "Only USD monetary facts are permitted in silver.sec_company_facts.",
    )

    tracker.record(
        ~form_s.isin(ALLOWED_SEC_FORMS),
        "SEC_UNSUPPORTED_FORM",
        "Unsupported SEC filing form",
        "VALIDITY",
        "form must be one of 10-K, 10-Q, 10-K/A, or 10-Q/A.",
    )

    bad_period_semantics = (
        (has_start & (start_dt > end_dt))
        | (concept_s.isin(DURATION_US_GAAP_CONCEPTS) & (~has_start))
        | (concept_s.isin(INSTANT_US_GAAP_CONCEPTS) & has_start)
    )
    tracker.record(
        bad_period_semantics,
        "SEC_INVALID_PERIOD_RANGE",
        "Invalid XBRL period semantics or start_date > end_date",
        "CONSISTENCY",
        "start_date > end_date, duration concept missing start_date, or instant concept carrying start_date.",
    )

    bad_negative_assets = concept_s.isin(NON_NEGATIVE_US_GAAP_CONCEPTS) & (val_num < 0.0)
    tracker.record(
        bad_negative_assets,
        "SEC_NEGATIVE_ASSETS",
        "Negative total assets or liabilities+equity value",
        "CONSISTENCY",
        "Assets, AssetsCurrent, and LiabilitiesAndStockholdersEquity must be >= 0.",
    )

    valid_ciks = (
        valid_ciks_override if valid_ciks_override is not None else _load_valid_sec_ciks(conn)
    )
    if valid_ciks or conn is not None:
        tracker.record(
            ~cik_s.isin(valid_ciks),
            "SEC_ORPHAN_CIK",
            "Orphan CIK not present in silver.sec_companies",
            "REFERENTIAL_INTEGRITY",
            "sec_company_facts.cik does not exist in silver.sec_companies.",
        )

    period_key_str = np.where(
        has_start & start_dt.notna(),
        start_dt.dt.strftime("%Y-%m-%d"),
        INSTANT_PERIOD_START_SENTINEL.isoformat(),
    )
    end_key_str = end_dt.dt.strftime("%Y-%m-%d").fillna("")

    key_df = pd.DataFrame(
        {
            "cik": cik_s,
            "taxonomy": taxonomy_s,
            "concept": concept_s,
            "unit": unit_s,
            "period_start_date_key": period_key_str,
            "end_date": end_key_str,
            "accn": accn_s,
        }
    )
    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = key_df.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "SEC_DUPLICATE_OBSERVATION",
        "Duplicate XBRL filing observation key in batch",
        "UNIQUENESS",
        "Duplicate (cik, taxonomy, concept, unit, period_start_date_key, end_date, accn) in batch.",
    )

    acc = ~tracker.failed
    acc_indices = np.flatnonzero(acc)

    late_count = 0
    if watermark_cutoff is not None and len(acc_indices) > 0:
        wm_date = (
            watermark_cutoff.astimezone(timezone.utc).date()
            if watermark_cutoff.tzinfo is not None
            else watermark_cutoff.date()
        )
        acc_filed_dates = filed_dt.loc[acc].dt.date
        late_count = int(sum(1 for d in acc_filed_dates.tolist() if d is not None and d < wm_date))

    label_s = df["concept_label"].fillna("").astype(str).str.strip()
    fp_s = df["fp"].fillna("").astype(str).str.strip().str.upper()
    frame_s = df["frame"].fillna("").astype(str).str.strip()

    rows_out: list[dict[str, Any]] = []
    for idx in acc_indices:
        c_val = cik_s.iat[idx]
        tax_val = taxonomy_s.iat[idx][:24]
        con_val = concept_s.iat[idx][:128]
        lbl_val = label_s.iat[idx] or None
        u_val = unit_s.iat[idx][:16]
        is_inst = not bool(has_start.iat[idx])
        e_date = end_dt.iat[idx].date()
        if is_inst:
            s_date = None
            p_key_date = INSTANT_PERIOD_START_SENTINEL
            p_days = None
        else:
            s_date = start_dt.iat[idx].date()
            p_key_date = s_date
            p_days = int((e_date - s_date).days)

        v_usd = float(val_num.iat[idx])
        ac_val = accn_s.iat[idx][:24]
        fy_val = int(fy_num.iat[idx]) if bool(has_fy.iat[idx]) else None
        fp_val = fp_s.iat[idx][:8] or None
        fm_val = form_s.iat[idx][:16]
        fl_date = filed_dt.iat[idx].date()
        fr_val = frame_s.iat[idx][:24] or None

        fact_key_raw = (
            f"{c_val}|{tax_val}|{con_val}|{u_val}|"
            f"{p_key_date.isoformat()}|{e_date.isoformat()}|{ac_val}"
        )
        fact_id = hashlib.md5(fact_key_raw.encode("utf-8")).hexdigest()
        rec_hash = compute_record_hash(
            {
                "cik": c_val,
                "taxonomy": tax_val,
                "concept": con_val,
                "concept_label": lbl_val,
                "unit": u_val,
                "is_instant": is_inst,
                "start_date": s_date.isoformat() if s_date else None,
                "period_start_date_key": p_key_date.isoformat(),
                "end_date": e_date.isoformat(),
                "period_days": p_days,
                "val_usd": f"{v_usd:.2f}",
                "accn": ac_val,
                "fy": fy_val,
                "fp": fp_val,
                "form": fm_val,
                "filed_date": fl_date.isoformat(),
                "frame": fr_val,
            }
        )
        rows_out.append(
            {
                "fact_id": fact_id,
                "cik": c_val,
                "taxonomy": tax_val,
                "concept": con_val,
                "concept_label": lbl_val,
                "unit": u_val,
                "is_instant": is_inst,
                "start_date": s_date,
                "period_start_date_key": p_key_date,
                "end_date": e_date,
                "period_days": p_days,
                "val_usd": v_usd,
                "accn": ac_val,
                "fy": fy_val,
                "fp": fp_val,
                "form": fm_val,
                "filed_date": fl_date,
                "frame": fr_val,
                "record_hash": rec_hash,
                "batch_id": batch_id,
                "bronze_row_id": int(df["bronze_row_id"].iat[idx]),
            }
        )

    if rows_out:
        accepted_df = pd.DataFrame(rows_out, columns=list(SEC_COMPANYFACTS_SCHEMA.silver_columns))
        for int_col in ("period_days", "fy"):
            accepted_df[int_col] = pd.Series(
                [r[int_col] for r in rows_out],
                dtype=object,
            )
    else:
        accepted_df = pd.DataFrame(columns=list(SEC_COMPANYFACTS_SCHEMA.silver_columns))
    counts = _summarize_sec_counts(
        tracker,
        duplicate_codes={"SEC_DUPLICATE_OBSERVATION"},
        null_codes={"SEC_FACT_MISSING_REQUIRED"},
        format_codes={
            "SEC_MALFORMED_CIK",
            "SEC_MALFORMED_ACCN",
            "SEC_INVALID_DATE",
            "SEC_INVALID_NUMERIC_VAL",
            "SEC_INVALID_FY",
        },
        domain_codes={
            "SEC_UNSUPPORTED_UNIT",
            "SEC_UNSUPPORTED_FORM",
            "SEC_INVALID_PERIOD_RANGE",
            "SEC_NEGATIVE_ASSETS",
        },
        referential_codes={"SEC_ORPHAN_CIK"},
    )
    return ValidationOutcome(
        source_name="sec_companyfacts",
        accepted_df=accepted_df,
        issues_df=build_issues_frame(
            df,
            tracker,
            batch_id,
            "sec_companyfacts",
            "_issue_record_id",
        ),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=late_count,
        **counts,
    )


VALIDATORS = {
    "sec_submissions": validate_sec_submissions,
    "sec_companyfacts": validate_sec_companyfacts,
}
