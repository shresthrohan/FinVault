"""Vectorized Silver validation, quarantine rules, and YTD-to-quarter helpers for FDIC BankFind."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime, timezone
import re
from typing import Any

import numpy as np
import pandas as pd
import psycopg

from ingestion.public_ingestor import compute_record_hash
from ingestion.sources.public_schemas import (
    FDIC_FINANCIALS_SCHEMA,
    FDIC_INSTITUTIONS_SCHEMA,
)
from ingestion.validators.rules import (
    FailureTracker,
    ValidationOutcome,
    build_issues_frame,
    missing_required_mask,
    parse_decimals,
)

# FFIEC Call Report income statement items are cumulative calendar-year YTD in USD thousands ($000s).
FDIC_YTD_TO_QTR_COLUMN_MAP: tuple[tuple[str, str], ...] = (
    ("netinc_ytd_thousands", "netinc_qtr_thousands"),
    ("intinc_ytd_thousands", "intinc_qtr_thousands"),
    ("eintexp_ytd_thousands", "eintexp_qtr_thousands"),
    ("nim_ytd_thousands", "nim_qtr_thousands"),
    ("nonii_ytd_thousands", "nonii_qtr_thousands"),
    ("nonix_ytd_thousands", "nonix_qtr_thousands"),
    ("credit_loss_prov_ytd_thousands", "credit_loss_prov_qtr_thousands"),
)
FDIC_YTD_FLOW_COLUMNS: tuple[str, ...] = tuple(ytd for ytd, _ in FDIC_YTD_TO_QTR_COLUMN_MAP)

_MONTH_TO_CALL_REPORT_QUARTER: dict[int, int] = {
    3: 1,
    6: 2,
    9: 3,
    12: 4,
}

_STATE_ALPHA_RE = re.compile(r"^[A-Z]{2}$")
_SENTINEL_EMPTY_DATES: frozenset[str] = frozenset(
    {"", "0", "00000000", "99991231", "12/31/9999", "9999-12-31"}
)

# Rounding tolerance ($5k = 5 units of $000s) for Call Report schedule domestic vs total deposit check.
DEPDOM_ROUNDING_TOLERANCE_THOUSANDS = 5


def call_report_quarter_from_date(repdte: date | None) -> int | None:
    """Return FFIEC Call Report calendar quarter `1..4` for quarter-end months (3, 6, 9, 12)."""
    if repdte is None or pd.isna(repdte):
        return None
    return _MONTH_TO_CALL_REPORT_QUARTER.get(repdte.month)


def derive_standalone_quarterly_value(
    *,
    report_quarter: int | None,
    current_ytd: int | None,
    prev_ytd: int | None = None,
    prev_report_quarter: int | None = None,
    same_calendar_year: bool = False,
) -> int | None:
    """Convert cumulative FFIEC Call Report YTD ($000s) into standalone single-quarter flow ($000s).

    Exact regulatory accounting rule (mirrored identically in Stage 5 dbt SQL):
    - Q1 (`report_quarter == 1`): 3-month cumulative YTD equals standalone Q1 (`current_ytd`).
    - Q2..Q4 (`report_quarter in (2, 3, 4)`): `current_ytd - prev_ytd` STRICTLY when an observation
      for the immediately preceding quarter (`prev_report_quarter == report_quarter - 1`) in the
      SAME calendar year (`same_calendar_year is True`) exists with a non-null `prev_ytd`.
    - Otherwise returns `None` (`NULL`) — missing prior-quarter observations are NEVER inferred,
      interpolated, or carried across calendar year boundaries.
    """
    if current_ytd is None or report_quarter is None:
        return None
    if report_quarter == 1:
        return int(current_ytd)
    if report_quarter in (2, 3, 4):
        if (
            same_calendar_year
            and prev_report_quarter == (report_quarter - 1)
            and prev_ytd is not None
        ):
            return int(current_ytd) - int(prev_ytd)
        return None
    return None


def compute_fdic_standalone_quarterly_flows(
    df: pd.DataFrame,
    *,
    cert_col: str = "cert",
    repdte_col: str = "repdte",
    column_map: Sequence[tuple[str, str]] = FDIC_YTD_TO_QTR_COLUMN_MAP,
) -> pd.DataFrame:
    """Enrich an FDIC financials DataFrame with standalone quarterly flow columns (`*_qtr_thousands`).

    Works deterministically regardless of input row order:
    - Sorts internally by `(cert, repdte)` to inspect immediately preceding observations per bank.
    - Sets `report_year`, `report_quarter`, `has_prior_same_year_quarter`, and each mapped
      `*_qtr_thousands` column (`None` whenever Q2..Q4 lacks `q - 1` in the same year).
    - Preserves original DataFrame index/row ordering on output.
    """
    active_pairs = [(ytd_c, qtr_c) for ytd_c, qtr_c in column_map if ytd_c in df.columns]
    out = df.copy()
    if out.empty:
        out["report_year"] = pd.Series(dtype=object)
        out["report_quarter"] = pd.Series(dtype=object)
        out["has_prior_same_year_quarter"] = pd.Series(dtype=bool)
        for _, qtr_c in active_pairs:
            out[qtr_c] = pd.Series(dtype=object)
        return out

    parsed_dates: list[date | None] = []
    for raw_d in out[repdte_col].tolist():
        if isinstance(raw_d, datetime):
            parsed_dates.append(raw_d.date())
        elif isinstance(raw_d, date):
            parsed_dates.append(raw_d)
        elif raw_d is None or pd.isna(raw_d):
            parsed_dates.append(None)
        else:
            ts = pd.to_datetime(str(raw_d).strip(), errors="coerce")
            parsed_dates.append(None if pd.isna(ts) else ts.date())

    n = len(out)
    order = sorted(
        range(n),
        key=lambda i: (
            int(out[cert_col].iat[i]),
            parsed_dates[i] or date.min,
        ),
    )

    report_years: list[int | None] = [None] * n
    report_quarters: list[int | None] = [None] * n
    has_prior_flags: list[bool] = [False] * n
    qtr_results: dict[str, list[int | None]] = {qtr_c: [None] * n for _, qtr_c in active_pairs}

    def _to_opt_int(val: Any) -> int | None:
        if val is None:
            return None
        try:
            if pd.isna(val):
                return None
        except (TypeError, ValueError):
            pass
        return int(val)

    prev_pos: int | None = None
    for pos in order:
        cur_cert = int(out[cert_col].iat[pos])
        cur_dt = parsed_dates[pos]
        cur_yr = cur_dt.year if cur_dt is not None else None
        cur_qtr = call_report_quarter_from_date(cur_dt)
        report_years[pos] = cur_yr
        report_quarters[pos] = cur_qtr

        same_bank_and_year = False
        prev_qtr: int | None = None
        if prev_pos is not None and cur_dt is not None:
            prev_cert = int(out[cert_col].iat[prev_pos])
            prev_dt = parsed_dates[prev_pos]
            if prev_cert == cur_cert and prev_dt is not None and prev_dt.year == cur_yr:
                same_bank_and_year = True
                prev_qtr = call_report_quarter_from_date(prev_dt)

        has_contiguous_prior = bool(
            cur_qtr in (2, 3, 4)
            and same_bank_and_year
            and prev_qtr == (cur_qtr - 1)
        )
        has_prior_flags[pos] = has_contiguous_prior

        for ytd_c, qtr_c in active_pairs:
            cur_ytd = _to_opt_int(out[ytd_c].iat[pos])
            p_ytd = _to_opt_int(out[ytd_c].iat[prev_pos]) if prev_pos is not None else None
            qtr_results[qtr_c][pos] = derive_standalone_quarterly_value(
                report_quarter=cur_qtr,
                current_ytd=cur_ytd,
                prev_ytd=p_ytd,
                prev_report_quarter=prev_qtr,
                same_calendar_year=same_bank_and_year,
            )

        prev_pos = pos

    out["report_year"] = pd.Series(report_years, index=out.index, dtype=object)
    out["report_quarter"] = pd.Series(report_quarters, index=out.index, dtype=object)
    out["has_prior_same_year_quarter"] = pd.Series(has_prior_flags, index=out.index, dtype=bool)
    for _, qtr_c in active_pairs:
        out[qtr_c] = pd.Series(qtr_results[qtr_c], index=out.index, dtype=object)
    return out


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


def _summarize_fdic_counts(
    tracker: FailureTracker,
    *,
    duplicate_codes: set[str],
    null_codes: set[str],
    format_codes: set[str],
    domain_codes: set[str],
    referential_codes: set[str] | None = None,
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
    ref_set = referential_codes or set()
    return {
        "duplicate_count": int(np.sum(np.isin(codes, list(duplicate_codes)))),
        "null_failure_count": int(np.sum(np.isin(codes, list(null_codes)))),
        "invalid_format_count": int(np.sum(np.isin(codes, list(format_codes)))),
        "invalid_domain_or_range_count": int(np.sum(np.isin(codes, list(domain_codes)))),
        "referential_failure_count": int(np.sum(np.isin(codes, list(ref_set)))),
    }


def _parse_fdic_dates_vectorized(
    series: pd.Series,
    *,
    allow_sentinels: bool = True,
) -> tuple[pd.Series, np.ndarray]:
    """Parse FDIC dates (`MM/DD/YYYY`, `YYYYMMDD`, `YYYY-MM-DD`) and return `(parsed_ts, invalid_mask)`."""
    cleaned = series.fillna("").astype(str).str.strip()
    if allow_sentinels:
        is_empty_or_sentinel = cleaned.isin(_SENTINEL_EMPTY_DATES).to_numpy()
        work = cleaned.where(~cleaned.isin(_SENTINEL_EMPTY_DATES), "")
    else:
        is_empty_or_sentinel = (cleaned == "").to_numpy()
        work = cleaned

    mmddyyyy = pd.to_datetime(work, format="%m/%d/%Y", errors="coerce")
    yyyymmdd = pd.to_datetime(work, format="%Y%m%d", errors="coerce")
    iso = pd.to_datetime(work, format="%Y-%m-%d", errors="coerce")
    parsed = mmddyyyy.fillna(yyyymmdd).fillna(iso)

    year_series = parsed.dt.year
    out_of_bounds = parsed.notna() & ((year_series < 1750) | (year_series > 2100))
    parsed = parsed.where(~out_of_bounds)

    invalid_mask = (~is_empty_or_sentinel) & parsed.isna().to_numpy()
    return parsed, invalid_mask


def _parse_optional_integers(
    series: pd.Series,
    *,
    zero_as_none: bool = False,
) -> tuple[list[int | None], np.ndarray]:
    """Parse an optional integer column, returning `(values_list, invalid_mask)`."""
    cleaned = series.fillna("").astype(str).str.strip()
    has_val = (cleaned != "").to_numpy()
    nums = pd.to_numeric(cleaned, errors="coerce")
    finite = np.isfinite(nums.fillna(0.0).to_numpy())
    exact_int = ((nums.fillna(0.0) % 1) == 0).to_numpy()
    valid_num = (~has_val) | (nums.notna().to_numpy() & finite & exact_int)
    invalid_mask = ~valid_num

    out: list[int | None] = []
    num_arr = nums.to_numpy()
    for idx in range(len(cleaned)):
        if not has_val[idx] or invalid_mask[idx]:
            out.append(None)
        else:
            ival = int(num_arr[idx])
            if zero_as_none and ival == 0:
                out.append(None)
            else:
                out.append(ival)
    return out, invalid_mask


def _parse_optional_ratios(
    series: pd.Series,
    *,
    max_abs: float = 999_999.9999,
) -> tuple[list[float | None], np.ndarray]:
    """Parse optional annualized percentage ratios (`NUMERIC(10, 4)`), treating 'NA' as None."""
    cleaned = series.fillna("").astype(str).str.strip()
    upper = cleaned.str.upper()
    is_na_token = upper.isin({"", "NA", "N/A"}).to_numpy()
    work = cleaned.where(~upper.isin({"NA", "N/A"}), "")
    decs = parse_decimals(work).round(4)
    in_bounds = decs.abs() <= max_abs
    invalid_mask = (~is_na_token) & (decs.isna() | (~in_bounds)).to_numpy()

    out: list[float | None] = []
    dec_arr = decs.to_numpy()
    for idx in range(len(cleaned)):
        if is_na_token[idx] or invalid_mask[idx]:
            out.append(None)
        else:
            out.append(float(dec_arr[idx]))
    return out, invalid_mask


def validate_fdic_institutions(
    df: pd.DataFrame,
    batch_id: str,
    conn: psycopg.Connection | None = None,
    watermark_cutoff: datetime | None = None,
) -> ValidationOutcome:
    """Validate `bronze.fdic_institutions` into `silver.fdic_institutions`."""
    del conn  # unused; fdic_institutions is the parent bank entity dimension
    if df.empty:
        return ValidationOutcome(
            source_name="fdic_institutions",
            accepted_df=pd.DataFrame(columns=list(FDIC_INSTITUTIONS_SCHEMA.silver_columns)),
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
        missing_required_mask(df, FDIC_INSTITUTIONS_SCHEMA.required_columns),
        "FDIC_NULL_KEY",
        "Required FDIC institution field missing",
        "COMPLETENESS",
        "cert, name, or active is null or blank.",
    )

    cert_vals, bad_cert_fmt = _parse_optional_integers(df["cert"])
    bad_cert_pos = np.array([v is not None and v <= 0 for v in cert_vals], dtype=bool)
    tracker.record(
        bad_cert_fmt | bad_cert_pos,
        "FDIC_INVALID_NUMERIC",
        "Invalid FDIC CERT identifier",
        "VALIDITY",
        "cert must be a positive integer.",
    )

    active_vals, bad_active_fmt = _parse_optional_integers(df["active"])
    bad_active_dom = np.array([v is not None and v not in (0, 1) for v in active_vals], dtype=bool)
    tracker.record(
        bad_active_fmt | bad_active_dom,
        "FDIC_INVALID_FLAG",
        "Invalid FDIC ACTIVE status flag",
        "VALIDITY",
        "active must be 0 or 1.",
    )

    fed_rssd_vals, bad_rssd = _parse_optional_integers(df["fed_rssd"], zero_as_none=True)
    hcr_rssd_vals, bad_hcr = _parse_optional_integers(df["rssdhcr"], zero_as_none=True)
    offdom_vals, bad_offdom = _parse_optional_integers(df["offdom"])
    neg_ints = np.array(
        [
            (r is not None and r < 0)
            or (h is not None and h < 0)
            or (o is not None and o < 0)
            for r, h, o in zip(fed_rssd_vals, hcr_rssd_vals, offdom_vals)
        ],
        dtype=bool,
    )
    tracker.record(
        bad_rssd | bad_hcr | bad_offdom | neg_ints,
        "FDIC_INVALID_NUMERIC",
        "Invalid numeric attribute on FDIC institution",
        "VALIDITY",
        "fed_rssd, rssdhcr, and offdom must be non-negative integers when provided.",
    )

    est_dt, bad_est = _parse_fdic_dates_vectorized(df["estymd"], allow_sentinels=True)
    ins_dt, bad_ins = _parse_fdic_dates_vectorized(df["insdate"], allow_sentinels=True)
    end_dt, bad_end = _parse_fdic_dates_vectorized(df["endefymd"], allow_sentinels=True)
    upd_dt, bad_upd = _parse_fdic_dates_vectorized(df["dateupdt"], allow_sentinels=True)
    rep_dt, bad_rep = _parse_fdic_dates_vectorized(df["repdte"], allow_sentinels=True)
    _, bad_ris = _parse_fdic_dates_vectorized(df["risdate"], allow_sentinels=True)
    tracker.record(
        bad_est | bad_ins | bad_end | bad_upd | bad_rep | bad_ris,
        "FDIC_INVALID_DATE",
        "Malformed date on FDIC institution",
        "VALIDITY",
        "One or more institution dates (estymd, insdate, endefymd, dateupdt, repdte, risdate) could not be parsed.",
    )

    stalp_s = df["stalp"].fillna("").astype(str).str.strip().str.upper()
    bad_state = (stalp_s != "") & (~stalp_s.str.match(_STATE_ALPHA_RE))
    tracker.record(
        bad_state,
        "FDIC_INVALID_STATE_CODE",
        "Invalid two-letter state/territory postal code",
        "VALIDITY",
        "stalp must be empty or a 2-letter uppercase postal code.",
    )

    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        cert_series = pd.Series(cert_vals, dtype=object)
        dup_mask[valid_so_far] = cert_series.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "FDIC_DUPLICATE_KEY",
        "Duplicate CERT in FDIC institutions batch",
        "UNIQUENESS",
        "Duplicate cert encountered within the same fdic_institutions batch.",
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
        for idx in acc_indices:
            ts = upd_dt.iat[idx]
            if not pd.isna(ts) and ts.date() < wm_date:
                late_count += 1

    rows_out: list[dict[str, Any]] = []
    for idx in acc_indices:
        cert_i = int(cert_vals[idx])  # type: ignore[arg-type]
        fed_rssd_i = fed_rssd_vals[idx]
        inst_name = str(df["name"].iat[idx]).strip()
        city_v = str(df["city"].iat[idx] or "").strip() or None
        state_code_v = stalp_s.iat[idx] or None
        state_name_v = str(df["stname"].iat[idx] or "").strip() or None
        raw_zip = str(df["zip"].iat[idx] or "").strip()
        zip_v = raw_zip[:10] if raw_zip and raw_zip != "0" else None
        is_active_v = bool(active_vals[idx] == 1)
        bkclass_v = str(df["bkclass"].iat[idx] or "").strip().upper()[:16] or None
        chrtagnt_v = str(df["chrtagnt"].iat[idx] or "").strip()[:32] or None
        regagnt_v = str(df["regagnt"].iat[idx] or "").strip()[:32] or None
        fdicregn_v = str(df["fdicregn"].iat[idx] or "").strip()[:64] or None
        est_d = None if pd.isna(est_dt.iat[idx]) else est_dt.iat[idx].date()
        ins_d = None if pd.isna(ins_dt.iat[idx]) else ins_dt.iat[idx].date()
        end_d = None if pd.isna(end_dt.iat[idx]) else end_dt.iat[idx].date()
        lei_v = str(df["lei"].iat[idx] or "").strip()[:32] or None
        hcr_rssd_i = hcr_rssd_vals[idx]
        hcr_name_v = str(df["namehcr"].iat[idx] or "").strip() or None
        offdom_i = offdom_vals[idx]
        web_v = str(df["webaddr"].iat[idx] or "").strip() or None
        upd_d = None if pd.isna(upd_dt.iat[idx]) else upd_dt.iat[idx].date()
        rep_d = None if pd.isna(rep_dt.iat[idx]) else rep_dt.iat[idx].date()

        rec_hash = compute_record_hash(
            {
                "cert": cert_i,
                "fed_rssd": fed_rssd_i,
                "institution_name": inst_name,
                "city": city_v,
                "state_code": state_code_v,
                "state_name": state_name_v,
                "zip_code": zip_v,
                "is_active": is_active_v,
                "bank_class": bkclass_v,
                "charter_agent": chrtagnt_v,
                "primary_regulator": regagnt_v,
                "fdic_region": fdicregn_v,
                "established_date": est_d.isoformat() if est_d else None,
                "insured_date": ins_d.isoformat() if ins_d else None,
                "inactive_date": end_d.isoformat() if end_d else None,
                "lei": lei_v,
                "holding_company_rssd": hcr_rssd_i,
                "holding_company_name": hcr_name_v,
                "domestic_offices": offdom_i,
                "website_url": web_v,
                "source_updated_date": upd_d.isoformat() if upd_d else None,
                "latest_repdte": rep_d.isoformat() if rep_d else None,
            }
        )
        rows_out.append(
            {
                "cert": cert_i,
                "fed_rssd": fed_rssd_i,
                "institution_name": inst_name,
                "city": city_v,
                "state_code": state_code_v,
                "state_name": state_name_v,
                "zip_code": zip_v,
                "is_active": is_active_v,
                "bank_class": bkclass_v,
                "charter_agent": chrtagnt_v,
                "primary_regulator": regagnt_v,
                "fdic_region": fdicregn_v,
                "established_date": est_d,
                "insured_date": ins_d,
                "inactive_date": end_d,
                "lei": lei_v,
                "holding_company_rssd": hcr_rssd_i,
                "holding_company_name": hcr_name_v,
                "domestic_offices": offdom_i,
                "website_url": web_v,
                "source_updated_date": upd_d,
                "latest_repdte": rep_d,
                "record_hash": rec_hash,
                "batch_id": batch_id,
                "bronze_row_id": int(df["bronze_row_id"].iat[idx]),
            }
        )

    if rows_out:
        accepted_df = pd.DataFrame(rows_out, columns=list(FDIC_INSTITUTIONS_SCHEMA.silver_columns))
        for int_col in ("cert", "fed_rssd", "holding_company_rssd", "domestic_offices", "bronze_row_id"):
            accepted_df[int_col] = pd.Series([r[int_col] for r in rows_out], dtype=object)
    else:
        accepted_df = pd.DataFrame(columns=list(FDIC_INSTITUTIONS_SCHEMA.silver_columns))

    counts = _summarize_fdic_counts(
        tracker,
        duplicate_codes={"FDIC_DUPLICATE_KEY"},
        null_codes={"FDIC_NULL_KEY"},
        format_codes={"FDIC_INVALID_NUMERIC", "FDIC_INVALID_DATE", "FDIC_INVALID_STATE_CODE"},
        domain_codes={"FDIC_INVALID_FLAG"},
    )
    return ValidationOutcome(
        source_name="fdic_institutions",
        accepted_df=accepted_df,
        issues_df=build_issues_frame(df, tracker, batch_id, "fdic_institutions", "cert"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=late_count,
        **counts,
    )


_FINANCIALS_THOUSANDS_FIELD_PAIRS: tuple[tuple[str, str], ...] = (
    ("asset", "asset_thousands"),
    ("liab", "liab_thousands"),
    ("eq", "eq_thousands"),
    ("eqtot", "eqtot_thousands"),
    ("dep", "dep_thousands"),
    ("depdom", "depdom_thousands"),
    ("depfor", "depfor_thousands"),
    ("depins", "depins_thousands"),
    ("coredep", "coredep_thousands"),
    ("lnlsnet", "lnlsnet_thousands"),
    ("sc", "securities_thousands"),
    ("chbal", "cash_balances_thousands"),
    ("netinc", "netinc_ytd_thousands"),
    ("intinc", "intinc_ytd_thousands"),
    ("eintexp", "eintexp_ytd_thousands"),
    ("nim", "nim_ytd_thousands"),
    ("nonii", "nonii_ytd_thousands"),
    ("nonix", "nonix_ytd_thousands"),
    ("elnatr", "credit_loss_prov_ytd_thousands"),
)

_FINANCIALS_RATIO_FIELD_PAIRS: tuple[tuple[str, str], ...] = (
    ("roa", "roa_pct"),
    ("roaptx", "roaptx_pct"),
    ("roe", "roe_pct"),
    ("nimy", "nim_pct"),
    ("idt1cer", "cet1_ratio_pct"),
    ("rbcrwaj", "total_rbc_ratio_pct"),
    ("rbc1aaj", "tier1_leverage_ratio_pct"),
)


def validate_fdic_financials(
    df: pd.DataFrame,
    batch_id: str,
    conn: psycopg.Connection | None = None,
    watermark_cutoff: datetime | None = None,
) -> ValidationOutcome:
    """Validate `bronze.fdic_financials` into `silver.fdic_financials`.

    Preserves native FFIEC Call Report units in USD thousands (`*_thousands BIGINT`) and
    retains `eq_thousands` (bank equity) and `eqtot_thousands` (total equity incl. minority
    interests) separately.
    """
    del conn  # financials carries self-contained institution attributes for active & closed banks
    if df.empty:
        return ValidationOutcome(
            source_name="fdic_financials",
            accepted_df=pd.DataFrame(columns=list(FDIC_FINANCIALS_SCHEMA.silver_columns)),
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

    cert_raw_s = df["cert"].fillna("").astype(str).str.strip()
    repdte_raw_s = df["repdte"].fillna("").astype(str).str.strip()
    df = df.copy()
    df["_issue_record_id"] = (cert_raw_s + "_" + repdte_raw_s).str.strip("_")

    tracker.record(
        missing_required_mask(df, FDIC_FINANCIALS_SCHEMA.required_columns),
        "FDIC_NULL_KEY",
        "Required FDIC Call Report field missing",
        "COMPLETENESS",
        "One or more required fields (cert, name, repdte, asset) are null or blank.",
    )

    cert_vals, bad_cert_fmt = _parse_optional_integers(df["cert"])
    bad_cert_pos = np.array([v is not None and v <= 0 for v in cert_vals], dtype=bool)

    rssdid_vals, bad_rssdid = _parse_optional_integers(df["rssdid"], zero_as_none=True)
    bad_rssdid_neg = np.array([v is not None and v < 0 for v in rssdid_vals], dtype=bool)

    numemp_vals, bad_numemp = _parse_optional_integers(df["numemp"])
    offdom_vals, bad_offdom = _parse_optional_integers(df["offdom"])
    bad_counts_neg = np.array(
        [
            (e is not None and e < 0) or (o is not None and o < 0)
            for e, o in zip(numemp_vals, offdom_vals)
        ],
        dtype=bool,
    )

    thousands_parsed: dict[str, list[int | None]] = {}
    bad_thousands_fmt = np.zeros(n, dtype=bool)
    for bronze_col, silver_col in _FINANCIALS_THOUSANDS_FIELD_PAIRS:
        vals, inv = _parse_optional_integers(df[bronze_col])
        thousands_parsed[silver_col] = vals
        bad_thousands_fmt |= inv

    ratios_parsed: dict[str, list[float | None]] = {}
    bad_ratios_fmt = np.zeros(n, dtype=bool)
    for bronze_col, silver_col in _FINANCIALS_RATIO_FIELD_PAIRS:
        vals, inv = _parse_optional_ratios(df[bronze_col])
        ratios_parsed[silver_col] = vals
        bad_ratios_fmt |= inv

    tracker.record(
        bad_cert_fmt
        | bad_cert_pos
        | bad_rssdid
        | bad_rssdid_neg
        | bad_numemp
        | bad_offdom
        | bad_counts_neg
        | bad_thousands_fmt
        | bad_ratios_fmt,
        "FDIC_INVALID_NUMERIC",
        "Invalid numeric field on FDIC Call Report",
        "VALIDITY",
        "cert, monetary thousands fields, counts, or ratios contain non-numeric or malformed values.",
    )

    active_vals, bad_active_fmt = _parse_optional_integers(df["active"])
    bad_active_dom = np.array(
        [v is not None and v not in (0, 1) for v in active_vals],
        dtype=bool,
    )
    tracker.record(
        bad_active_fmt | bad_active_dom,
        "FDIC_INVALID_FLAG",
        "Invalid ACTIVE flag on FDIC Call Report",
        "VALIDITY",
        "active must be empty, 0, or 1.",
    )

    # repdte is required and must NOT accept sentinel 99991231 / 0.
    repdte_dt, bad_repdte = _parse_fdic_dates_vectorized(df["repdte"], allow_sentinels=False)
    repdte_is_sentinel = repdte_raw_s.isin(_SENTINEL_EMPTY_DATES - {""}).to_numpy()
    risdate_dt, bad_risdate = _parse_fdic_dates_vectorized(df["risdate"], allow_sentinels=True)
    _, bad_effdate = _parse_fdic_dates_vectorized(df["effdate"], allow_sentinels=True)
    tracker.record(
        bad_repdte | repdte_is_sentinel | bad_risdate | bad_effdate,
        "FDIC_INVALID_DATE",
        "Invalid Call Report date (repdte, risdate, or effdate)",
        "VALIDITY",
        "repdte, risdate, or effdate is not a valid calendar date.",
    )

    stalp_s = df["stalp"].fillna("").astype(str).str.strip().str.upper()
    bad_state = (stalp_s != "") & (~stalp_s.str.match(_STATE_ALPHA_RE))
    tracker.record(
        bad_state,
        "FDIC_INVALID_STATE_CODE",
        "Invalid two-letter state/territory code on FDIC Call Report",
        "VALIDITY",
        "stalp must be empty or a 2-letter uppercase postal code.",
    )

    asset_list = thousands_parsed["asset_thousands"]
    liab_list = thousands_parsed["liab_thousands"]
    dep_list = thousands_parsed["dep_thousands"]
    depdom_list = thousands_parsed["depdom_thousands"]
    depfor_list = thousands_parsed["depfor_thousands"]
    chbal_list = thousands_parsed["cash_balances_thousands"]

    bad_neg_balance = np.array(
        [
            (asset_list[i] is not None and asset_list[i] < 0)  # type: ignore[operator]
            or (liab_list[i] is not None and liab_list[i] < 0)  # type: ignore[operator]
            or (dep_list[i] is not None and dep_list[i] < 0)  # type: ignore[operator]
            or (depdom_list[i] is not None and depdom_list[i] < 0)  # type: ignore[operator]
            or (depfor_list[i] is not None and depfor_list[i] < 0)  # type: ignore[operator]
            or (chbal_list[i] is not None and chbal_list[i] < 0)  # type: ignore[operator]
            or (
                dep_list[i] is not None
                and depdom_list[i] is not None
                and depdom_list[i] > dep_list[i] + DEPDOM_ROUNDING_TOLERANCE_THOUSANDS  # type: ignore[operator]
            )
            for i in range(n)
        ],
        dtype=bool,
    )
    tracker.record(
        bad_neg_balance,
        "FDIC_NEGATIVE_BALANCE",
        "Negative non-negative balance sheet item or domestic deposits > total deposits",
        "CONSISTENCY",
        "asset, liab, dep, depdom, depfor, and chbal must be >= 0, and depdom must not exceed dep.",
    )

    repdte_iso_s = repdte_dt.dt.strftime("%Y-%m-%d").fillna("")
    key_df = pd.DataFrame(
        {
            "cert": pd.Series(cert_vals, dtype=object),
            "repdte": repdte_iso_s,
        }
    )
    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = key_df.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "FDIC_DUPLICATE_KEY",
        "Duplicate (cert, repdte) in FDIC financials batch",
        "UNIQUENESS",
        "Duplicate (cert, repdte) Call Report filing encountered within the same batch.",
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
        for idx in acc_indices:
            if repdte_dt.iat[idx].date() < wm_date:
                late_count += 1

    rows_out: list[dict[str, Any]] = []
    for idx in acc_indices:
        cert_i = int(cert_vals[idx])  # type: ignore[arg-type]
        rssdid_i = rssdid_vals[idx]
        rep_d = repdte_dt.iat[idx].date()
        ris_d = None if pd.isna(risdate_dt.iat[idx]) else risdate_dt.iat[idx].date()
        inst_name = str(df["name"].iat[idx]).strip()
        city_v = str(df["city"].iat[idx] or "").strip() or None
        state_v = stalp_s.iat[idx] or None
        act_raw = active_vals[idx]
        is_active_v = True if act_raw is None else bool(act_raw == 1)
        bkclass_v = str(df["bkclass"].iat[idx] or "").strip().upper()[:16] or None
        callform_v = str(df["callform"].iat[idx] or "").strip()[:16] or None
        numemp_i = numemp_vals[idx]
        offdom_i = offdom_vals[idx]

        th_row = {col: thousands_parsed[col][idx] for _, col in _FINANCIALS_THOUSANDS_FIELD_PAIRS}
        rt_row = {col: ratios_parsed[col][idx] for _, col in _FINANCIALS_RATIO_FIELD_PAIRS}

        hash_payload: dict[str, Any] = {
            "cert": cert_i,
            "rssdid": rssdid_i,
            "repdte": rep_d.isoformat(),
            "risdate": ris_d.isoformat() if ris_d else None,
            "institution_name": inst_name,
            "city": city_v,
            "state_code": state_v,
            "is_active": is_active_v,
            "bank_class": bkclass_v,
            "call_form": callform_v,
            **th_row,
            **{k: (f"{v:.4f}" if v is not None else None) for k, v in rt_row.items()},
            "full_time_employees": numemp_i,
            "domestic_offices": offdom_i,
        }
        rec_hash = compute_record_hash(hash_payload)

        rows_out.append(
            {
                "cert": cert_i,
                "rssdid": rssdid_i,
                "repdte": rep_d,
                "risdate": ris_d,
                "institution_name": inst_name,
                "city": city_v,
                "state_code": state_v,
                "is_active": is_active_v,
                "bank_class": bkclass_v,
                "call_form": callform_v,
                **th_row,
                **rt_row,
                "full_time_employees": numemp_i,
                "domestic_offices": offdom_i,
                "record_hash": rec_hash,
                "batch_id": batch_id,
                "bronze_row_id": int(df["bronze_row_id"].iat[idx]),
            }
        )

    if rows_out:
        accepted_df = pd.DataFrame(rows_out, columns=list(FDIC_FINANCIALS_SCHEMA.silver_columns))
        obj_cols = (
            "cert",
            "rssdid",
            *(col for _, col in _FINANCIALS_THOUSANDS_FIELD_PAIRS),
            *(col for _, col in _FINANCIALS_RATIO_FIELD_PAIRS),
            "full_time_employees",
            "domestic_offices",
            "bronze_row_id",
        )
        for obj_col in obj_cols:
            accepted_df[obj_col] = pd.Series([r[obj_col] for r in rows_out], dtype=object)
    else:
        accepted_df = pd.DataFrame(columns=list(FDIC_FINANCIALS_SCHEMA.silver_columns))

    counts = _summarize_fdic_counts(
        tracker,
        duplicate_codes={"FDIC_DUPLICATE_KEY"},
        null_codes={"FDIC_NULL_KEY"},
        format_codes={"FDIC_INVALID_NUMERIC", "FDIC_INVALID_DATE", "FDIC_INVALID_STATE_CODE"},
        domain_codes={"FDIC_INVALID_FLAG", "FDIC_NEGATIVE_BALANCE"},
    )
    return ValidationOutcome(
        source_name="fdic_financials",
        accepted_df=accepted_df,
        issues_df=build_issues_frame(
            df,
            tracker,
            batch_id,
            "fdic_financials",
            "_issue_record_id",
        ),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=late_count,
        **counts,
    )


VALIDATORS = {
    "fdic_institutions": validate_fdic_institutions,
    "fdic_financials": validate_fdic_financials,
}
