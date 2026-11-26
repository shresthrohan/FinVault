"""Vectorized data-quality validation and deterministic Silver normalization rules."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import re

import numpy as np
import pandas as pd

from ingestion.sources.schemas import (
    ALLOWED_ACCOUNT_STATUSES,
    ALLOWED_ACCOUNT_TYPES,
    ALLOWED_CURRENCIES,
    ALLOWED_CUSTOMER_SEGMENTS,
    ALLOWED_LOAN_STATUSES,
    ALLOWED_PAYMENT_METHODS,
    ALLOWED_TRANSACTION_CATEGORIES,
    ALLOWED_TRANSACTION_STATUSES,
    ID_PATTERNS,
    MAX_LOAN_INTEREST_RATE_PCT,
    MAX_LOAN_PRINCIPAL_AMOUNT,
    MAX_TRANSACTION_AMOUNT,
    MIN_NON_SAVINGS_BALANCE,
    SOURCE_SCHEMAS,
)

PAYMENT_METHOD_ALIASES: dict[str, str] = {
    "WIRE_TRANSFER": "WIRE",
    "BANK_WIRE": "WIRE",
    "DEBIT_CARD": "CARD",
    "CREDIT_CARD": "CARD",
}

TRANSACTION_STATUS_ALIASES: dict[str, str] = {
    "COMPLETE": "COMPLETED",
    "SETTLED": "COMPLETED",
    "DECLINED": "FAILED",
}

ACCOUNT_STATUS_ALIASES: dict[str, str] = {
    "ACTIVE_OK": "ACTIVE",
}

LOAN_STATUS_ALIASES: dict[str, str] = {
    "PAID": "PAID_OFF",
}

INITIAL_LATE_THRESHOLD = pd.Timestamp("2025-01-01T00:00:00Z")

QUALITY_SCORE_FORMULA = "ROUND(100.0 * rows_accepted / NULLIF(rows_received, 0), 2)"


@dataclass(frozen=True)
class ValidationOutcome:
    """Split validation result containing standardized Silver rows, quarantine issues, and counts."""

    source_name: str
    accepted_df: pd.DataFrame
    issues_df: pd.DataFrame
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    duplicate_count: int
    null_failure_count: int
    invalid_format_count: int
    invalid_domain_or_range_count: int
    referential_failure_count: int
    late_arrival_count: int


class _FailureTracker:
    """Tracks the first highest-priority validation failure per row without duplicate noise."""

    def __init__(self, n_rows: int) -> None:
        self.failed = np.zeros(n_rows, dtype=bool)
        self.rule_code = np.empty(n_rows, dtype=object)
        self.rule_name = np.empty(n_rows, dtype=object)
        self.dimension = np.empty(n_rows, dtype=object)
        self.explanation = np.empty(n_rows, dtype=object)
        self.severity = np.empty(n_rows, dtype=object)

    def record(
        self,
        condition: np.ndarray | pd.Series,
        rule_code: str,
        rule_name: str,
        dimension: str,
        explanation: str,
        severity: str = "ERROR",
    ) -> int:
        cond_arr = np.asarray(condition, dtype=bool)
        newly_failed = cond_arr & (~self.failed)
        count = int(newly_failed.sum())
        if count > 0:
            self.failed[newly_failed] = True
            self.rule_code[newly_failed] = rule_code
            self.rule_name[newly_failed] = rule_name
            self.dimension[newly_failed] = dimension
            self.explanation[newly_failed] = explanation
            self.severity[newly_failed] = severity
        return count


def _parse_dates(series: pd.Series) -> pd.Series:
    cleaned = series.fillna("").astype(str).str.strip()
    iso = pd.to_datetime(cleaned, format="%Y-%m-%d", errors="coerce")
    slash = pd.to_datetime(cleaned, format="%Y/%m/%d", errors="coerce")
    return iso.fillna(slash)


def _parse_timestamps(series: pd.Series) -> pd.Series:
    cleaned = series.fillna("").astype(str).str.strip()
    iso_z = pd.to_datetime(cleaned, format="%Y-%m-%dT%H:%M:%SZ", utc=True, errors="coerce")
    iso_ms_z = pd.to_datetime(cleaned, format="%Y-%m-%dT%H:%M:%S.%fZ", utc=True, errors="coerce")
    iso_tz = pd.to_datetime(cleaned, format="%Y-%m-%dT%H:%M:%S%z", utc=True, errors="coerce")
    iso_ms_tz = pd.to_datetime(cleaned, format="%Y-%m-%dT%H:%M:%S.%f%z", utc=True, errors="coerce")
    space_iso = pd.to_datetime(cleaned, format="%Y-%m-%d %H:%M:%S", utc=True, errors="coerce")
    slash_dt = pd.to_datetime(cleaned, format="%Y/%m/%d %H:%M:%S", utc=True, errors="coerce")
    return (
        iso_z.dt.as_unit("ns")
        .fillna(iso_ms_z.dt.as_unit("ns"))
        .fillna(iso_tz.dt.as_unit("ns"))
        .fillna(iso_ms_tz.dt.as_unit("ns"))
        .fillna(space_iso.dt.as_unit("ns"))
        .fillna(slash_dt.dt.as_unit("ns"))
    )


def _parse_decimals(series: pd.Series) -> pd.Series:
    nums = pd.to_numeric(series.fillna("").astype(str).str.strip(), errors="coerce")
    return nums.where(np.isfinite(nums))


def _normalize_enum(series: pd.Series, aliases: dict[str, str] | None = None) -> pd.Series:
    norm = series.fillna("").astype(str).str.strip().str.upper()
    if aliases:
        norm = norm.replace(aliases)
    return norm


def _missing_required_mask(df: pd.DataFrame, required_cols: tuple[str, ...]) -> np.ndarray:
    missing = np.zeros(len(df), dtype=bool)
    for col in required_cols:
        missing |= df[col].fillna("").astype(str).str.strip().to_numpy() == ""
    return missing


def _build_issues_frame(
    df: pd.DataFrame,
    tracker: _FailureTracker,
    batch_id: str,
    source_name: str,
    id_column: str,
) -> pd.DataFrame:
    if not tracker.failed.any():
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
    mask = tracker.failed
    failed_df = df.loc[mask]
    return pd.DataFrame(
        {
            "batch_id": batch_id,
            "source_name": source_name,
            "bronze_row_id": failed_df["bronze_row_id"].to_numpy(dtype=np.int64),
            "source_row_number": failed_df["source_row_number"].to_numpy(dtype=np.int64),
            "source_record_id": failed_df[id_column].fillna("").astype(str).str.strip().to_numpy(dtype=object),
            "raw_record": failed_df["raw_payload_json"].to_numpy(dtype=object),
            "failed_rule_code": tracker.rule_code[mask],
            "failed_rule_name": tracker.rule_name[mask],
            "quality_dimension": tracker.dimension[mask],
            "explanation": tracker.explanation[mask],
            "severity": tracker.severity[mask],
        }
    )


def _summarize_counts(tracker: _FailureTracker) -> dict[str, int]:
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
        "duplicate_count": int(np.sum(codes == "DQ_DUPLICATE_KEY")),
        "null_failure_count": int(np.sum(codes == "DQ_NULL_REQUIRED")),
        "invalid_format_count": int(
            np.sum(np.isin(codes, ["DQ_MALFORMED_ID", "DQ_INVALID_DATE", "DQ_INVALID_TYPE"]))
        ),
        "invalid_domain_or_range_count": int(
            np.sum(np.isin(codes, ["DQ_INVALID_CURRENCY", "DQ_INVALID_ENUM", "DQ_INVALID_AMOUNT"]))
        ),
        "referential_failure_count": int(np.sum(codes == "DQ_ORPHAN_FK")),
    }


def _validate_customers(
    df: pd.DataFrame,
    batch_id: str,
    watermark_cutoff: datetime | None,
) -> ValidationOutcome:
    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = _FailureTracker(n)
    schema = SOURCE_SCHEMAS["customers"]

    tracker.record(
        _missing_required_mask(df, schema.required_columns),
        "DQ_NULL_REQUIRED",
        "Required field missing",
        "COMPLETENESS",
        "One or more required customer fields are null or blank.",
    )

    cust_id = df["customer_id"].astype(str).str.strip()
    tracker.record(
        ~cust_id.str.match(re.compile(ID_PATTERNS["customer_id"])),
        "DQ_MALFORMED_ID",
        "Malformed customer_id",
        "VALIDITY",
        "customer_id does not match expected pattern ^CUST-\\d{6,}$",
    )

    created_dt = _parse_dates(df["customer_creation_date"])
    updated_ts = _parse_timestamps(df["updated_at"])
    tracker.record(
        created_dt.isna() | updated_ts.isna(),
        "DQ_INVALID_DATE",
        "Invalid customer date or timestamp",
        "VALIDITY",
        "customer_creation_date or updated_at is not a valid date/timestamp.",
    )

    segment = _normalize_enum(df["customer_segment"])
    tracker.record(
        ~segment.isin(ALLOWED_CUSTOMER_SEGMENTS),
        "DQ_INVALID_ENUM",
        "Invalid customer_segment",
        "VALIDITY",
        "customer_segment is outside the allowed domain.",
    )

    # Deduplicate valid rows deterministically by (customer_id, updated_at) keeping lowest source_row_number.
    key_df = pd.DataFrame({"customer_id": cust_id, "updated_at": updated_ts})
    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = key_df.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "DQ_DUPLICATE_KEY",
        "Duplicate customer version key",
        "UNIQUENESS",
        "Duplicate (customer_id, updated_at) record within the same ingestion batch.",
    )

    accepted_mask = ~tracker.failed
    late_flags = np.zeros(int(accepted_mask.sum()), dtype=bool)
    if watermark_cutoff is not None and accepted_mask.any():
        cutoff_ts = pd.Timestamp(watermark_cutoff)
        if cutoff_ts.tzinfo is None:
            cutoff_ts = cutoff_ts.tz_localize("UTC")
        late_flags = (updated_ts.loc[accepted_mask] < cutoff_ts).to_numpy()

    accepted_df = pd.DataFrame(
        {
            "customer_id": cust_id.loc[accepted_mask].to_numpy(),
            "customer_name": df.loc[accepted_mask, "customer_name"].astype(str).str.strip().to_numpy(),
            "email": df.loc[accepted_mask, "email"].astype(str).str.strip().replace({"": None}).to_numpy(),
            "location": df.loc[accepted_mask, "location"].astype(str).str.strip().to_numpy(),
            "customer_segment": segment.loc[accepted_mask].to_numpy(),
            "customer_creation_date": created_dt.loc[accepted_mask].dt.date.to_numpy(),
            "updated_at": updated_ts.loc[accepted_mask].to_numpy(),
            "is_late_arrival": late_flags,
            "batch_id": batch_id,
            "bronze_row_id": df.loc[accepted_mask, "bronze_row_id"].to_numpy(dtype=np.int64),
        }
    )

    counts = _summarize_counts(tracker)
    return ValidationOutcome(
        source_name="customers",
        accepted_df=accepted_df,
        issues_df=_build_issues_frame(df, tracker, batch_id, "customers", "customer_id"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=int(late_flags.sum()),
        **counts,
    )


def _validate_accounts(
    df: pd.DataFrame,
    batch_id: str,
    valid_customer_ids: set[str],
) -> ValidationOutcome:
    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = _FailureTracker(n)
    schema = SOURCE_SCHEMAS["accounts"]

    tracker.record(
        _missing_required_mask(df, schema.required_columns),
        "DQ_NULL_REQUIRED",
        "Required field missing",
        "COMPLETENESS",
        "One or more required account fields are null or blank.",
    )

    acct_id = df["account_id"].astype(str).str.strip()
    cust_id = df["customer_id"].astype(str).str.strip()
    tracker.record(
        ~acct_id.str.match(re.compile(ID_PATTERNS["account_id"])),
        "DQ_MALFORMED_ID",
        "Malformed account_id",
        "VALIDITY",
        "account_id does not match expected pattern ^ACCT-\\d{6,}$",
    )

    opening_dt = _parse_dates(df["opening_date"])
    tracker.record(
        opening_dt.isna(),
        "DQ_INVALID_DATE",
        "Invalid opening_date",
        "VALIDITY",
        "opening_date is not a valid YYYY-MM-DD or YYYY/MM/DD date.",
    )

    currency = _normalize_enum(df["currency"])
    tracker.record(
        ~currency.isin(ALLOWED_CURRENCIES),
        "DQ_INVALID_CURRENCY",
        "Invalid account currency",
        "VALIDITY",
        "currency is outside ALLOWED_CURRENCIES.",
    )

    acct_type = _normalize_enum(df["account_type"])
    acct_status = _normalize_enum(df["account_status"], ACCOUNT_STATUS_ALIASES)
    tracker.record(
        (~acct_type.isin(ALLOWED_ACCOUNT_TYPES)) | (~acct_status.isin(ALLOWED_ACCOUNT_STATUSES)),
        "DQ_INVALID_ENUM",
        "Invalid account_type or account_status",
        "VALIDITY",
        "account_type or account_status is outside allowed values.",
    )

    tracker.record(
        ~cust_id.isin(valid_customer_ids),
        "DQ_ORPHAN_FK",
        "Orphan customer_id on account",
        "REFERENTIAL_INTEGRITY",
        "accounts.customer_id does not exist in silver.customers.",
    )

    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = acct_id.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "DQ_DUPLICATE_KEY",
        "Duplicate account_id",
        "UNIQUENESS",
        "Duplicate account_id within the same ingestion batch.",
    )

    accepted_mask = ~tracker.failed
    accepted_df = pd.DataFrame(
        {
            "account_id": acct_id.loc[accepted_mask].to_numpy(),
            "customer_id": cust_id.loc[accepted_mask].to_numpy(),
            "account_type": acct_type.loc[accepted_mask].to_numpy(),
            "account_status": acct_status.loc[accepted_mask].to_numpy(),
            "opening_date": opening_dt.loc[accepted_mask].dt.date.to_numpy(),
            "currency": currency.loc[accepted_mask].to_numpy(),
            "batch_id": batch_id,
            "bronze_row_id": df.loc[accepted_mask, "bronze_row_id"].to_numpy(dtype=np.int64),
        }
    )

    counts = _summarize_counts(tracker)
    return ValidationOutcome(
        source_name="accounts",
        accepted_df=accepted_df,
        issues_df=_build_issues_frame(df, tracker, batch_id, "accounts", "account_id"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=0,
        **counts,
    )


def _validate_transactions(
    df: pd.DataFrame,
    batch_id: str,
    valid_customer_ids: set[str],
    valid_account_ids: set[str],
    watermark_cutoff: datetime | None,
) -> ValidationOutcome:
    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = _FailureTracker(n)
    schema = SOURCE_SCHEMAS["transactions"]

    tracker.record(
        _missing_required_mask(df, schema.required_columns),
        "DQ_NULL_REQUIRED",
        "Required field missing",
        "COMPLETENESS",
        "One or more required transaction fields are null or blank.",
    )

    txn_id = df["transaction_id"].astype(str).str.strip()
    cust_id = df["customer_id"].astype(str).str.strip()
    acct_id = df["account_id"].astype(str).str.strip()
    tracker.record(
        ~txn_id.str.match(re.compile(ID_PATTERNS["transaction_id"])),
        "DQ_MALFORMED_ID",
        "Malformed transaction_id",
        "VALIDITY",
        "transaction_id does not match expected pattern ^TXN-\\d{8,}$",
    )

    txn_ts = _parse_timestamps(df["transaction_timestamp"])
    tracker.record(
        txn_ts.isna(),
        "DQ_INVALID_DATE",
        "Invalid transaction_timestamp",
        "VALIDITY",
        "transaction_timestamp could not be parsed into a valid UTC timestamp.",
    )

    amount = _parse_decimals(df["amount"]).round(2)
    tracker.record(
        amount.isna(),
        "DQ_INVALID_TYPE",
        "Non-numeric transaction amount",
        "VALIDITY",
        "amount cannot be parsed as a finite decimal number.",
    )

    currency = _normalize_enum(df["currency"])
    tracker.record(
        ~currency.isin(ALLOWED_CURRENCIES),
        "DQ_INVALID_CURRENCY",
        "Invalid transaction currency",
        "VALIDITY",
        "currency is outside ALLOWED_CURRENCIES.",
    )

    category = _normalize_enum(df["transaction_category"])
    pm = _normalize_enum(df["payment_method"], PAYMENT_METHOD_ALIASES)
    status = _normalize_enum(df["transaction_status"], TRANSACTION_STATUS_ALIASES)
    tracker.record(
        (~category.isin(ALLOWED_TRANSACTION_CATEGORIES))
        | (~pm.isin(ALLOWED_PAYMENT_METHODS))
        | (~status.isin(ALLOWED_TRANSACTION_STATUSES)),
        "DQ_INVALID_ENUM",
        "Invalid category, payment_method, or status",
        "VALIDITY",
        "transaction_category, payment_method, or transaction_status is outside allowed values.",
    )

    tracker.record(
        (amount <= 0.0) | (amount > MAX_TRANSACTION_AMOUNT),
        "DQ_INVALID_AMOUNT",
        "Transaction amount out of allowed range",
        "VALIDITY",
        f"amount must be > 0 and <= {MAX_TRANSACTION_AMOUNT:,.2f}.",
    )

    tracker.record(
        (~cust_id.isin(valid_customer_ids)) | (~acct_id.isin(valid_account_ids)),
        "DQ_ORPHAN_FK",
        "Orphan customer_id or account_id on transaction",
        "REFERENTIAL_INTEGRITY",
        "transactions.customer_id or transactions.account_id does not exist in Silver.",
    )

    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = txn_id.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "DQ_DUPLICATE_KEY",
        "Duplicate transaction_id",
        "UNIQUENESS",
        "Duplicate transaction_id within the same ingestion batch.",
    )

    accepted_mask = ~tracker.failed
    late_cutoff = INITIAL_LATE_THRESHOLD
    if watermark_cutoff is not None:
        wm_ts = pd.Timestamp(watermark_cutoff)
        if wm_ts.tzinfo is None:
            wm_ts = wm_ts.tz_localize("UTC")
        late_cutoff = max(late_cutoff, wm_ts)

    late_flags = np.zeros(int(accepted_mask.sum()), dtype=bool)
    if accepted_mask.any():
        late_flags = (txn_ts.loc[accepted_mask] < late_cutoff).to_numpy()

    merchant = df.loc[accepted_mask, "merchant_ref"].astype(str).str.strip().replace({"": None})
    accepted_df = pd.DataFrame(
        {
            "transaction_id": txn_id.loc[accepted_mask].to_numpy(),
            "customer_id": cust_id.loc[accepted_mask].to_numpy(),
            "account_id": acct_id.loc[accepted_mask].to_numpy(),
            "transaction_timestamp": txn_ts.loc[accepted_mask].to_numpy(),
            "amount": amount.loc[accepted_mask].to_numpy(),
            "currency": currency.loc[accepted_mask].to_numpy(),
            "transaction_category": category.loc[accepted_mask].to_numpy(),
            "payment_method": pm.loc[accepted_mask].to_numpy(),
            "transaction_status": status.loc[accepted_mask].to_numpy(),
            "merchant_ref": merchant.to_numpy(),
            "is_late_arrival": late_flags,
            "batch_id": batch_id,
            "bronze_row_id": df.loc[accepted_mask, "bronze_row_id"].to_numpy(dtype=np.int64),
        }
    )

    counts = _summarize_counts(tracker)
    return ValidationOutcome(
        source_name="transactions",
        accepted_df=accepted_df,
        issues_df=_build_issues_frame(df, tracker, batch_id, "transactions", "transaction_id"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=int(late_flags.sum()),
        **counts,
    )


def _validate_loans(
    df: pd.DataFrame,
    batch_id: str,
    valid_customer_ids: set[str],
) -> ValidationOutcome:
    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = _FailureTracker(n)
    schema = SOURCE_SCHEMAS["loans"]

    tracker.record(
        _missing_required_mask(df, schema.required_columns),
        "DQ_NULL_REQUIRED",
        "Required field missing",
        "COMPLETENESS",
        "One or more required loan fields are null or blank.",
    )

    loan_id = df["loan_id"].astype(str).str.strip()
    cust_id = df["customer_id"].astype(str).str.strip()
    tracker.record(
        ~loan_id.str.match(re.compile(ID_PATTERNS["loan_id"])),
        "DQ_MALFORMED_ID",
        "Malformed loan_id",
        "VALIDITY",
        "loan_id does not match expected pattern ^LOAN-\\d{6,}$",
    )

    disb_dt = _parse_dates(df["disbursement_date"])
    raw_mat = df["maturity_date"].astype(str).str.strip()
    has_mat = raw_mat != ""
    mat_dt = _parse_dates(raw_mat)
    bad_dates = disb_dt.isna() | (has_mat & (mat_dt.isna() | (mat_dt <= disb_dt)))
    tracker.record(
        bad_dates,
        "DQ_INVALID_DATE",
        "Invalid loan disbursement or maturity date",
        "VALIDITY",
        "disbursement_date/maturity_date is invalid or maturity_date <= disbursement_date.",
    )

    principal = _parse_decimals(df["principal_amount"]).round(2)
    outstanding = _parse_decimals(df["outstanding_amount"]).round(2)
    rate = _parse_decimals(df["interest_rate"]).round(2)
    tracker.record(
        principal.isna() | outstanding.isna() | rate.isna(),
        "DQ_INVALID_TYPE",
        "Non-numeric loan amount or interest rate",
        "VALIDITY",
        "principal_amount, outstanding_amount, or interest_rate is not a finite decimal.",
    )

    loan_status = _normalize_enum(df["loan_status"], LOAN_STATUS_ALIASES)
    tracker.record(
        ~loan_status.isin(ALLOWED_LOAN_STATUSES),
        "DQ_INVALID_ENUM",
        "Invalid loan_status",
        "VALIDITY",
        "loan_status is outside ALLOWED_LOAN_STATUSES.",
    )

    bad_amounts = (
        (principal <= 0.0)
        | (principal > MAX_LOAN_PRINCIPAL_AMOUNT)
        | (outstanding < 0.0)
        | (outstanding > principal)
        | (rate < 0.0)
        | (rate > MAX_LOAN_INTEREST_RATE_PCT)
    )
    tracker.record(
        bad_amounts,
        "DQ_INVALID_AMOUNT",
        "Loan principal, outstanding, or interest rate out of bounds",
        "CONSISTENCY",
        "Loan amounts violate 0 < principal, 0 <= outstanding <= principal, or 0 <= rate <= 50.",
    )

    tracker.record(
        ~cust_id.isin(valid_customer_ids),
        "DQ_ORPHAN_FK",
        "Orphan customer_id on loan",
        "REFERENTIAL_INTEGRITY",
        "loans.customer_id does not exist in silver.customers.",
    )

    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = loan_id.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "DQ_DUPLICATE_KEY",
        "Duplicate loan_id",
        "UNIQUENESS",
        "Duplicate loan_id within the same ingestion batch.",
    )

    accepted_mask = ~tracker.failed
    mat_values = mat_dt.loc[accepted_mask].dt.date.where(mat_dt.loc[accepted_mask].notna(), None)
    accepted_df = pd.DataFrame(
        {
            "loan_id": loan_id.loc[accepted_mask].to_numpy(),
            "customer_id": cust_id.loc[accepted_mask].to_numpy(),
            "principal_amount": principal.loc[accepted_mask].to_numpy(),
            "outstanding_amount": outstanding.loc[accepted_mask].to_numpy(),
            "interest_rate": rate.loc[accepted_mask].to_numpy(),
            "loan_status": loan_status.loc[accepted_mask].to_numpy(),
            "disbursement_date": disb_dt.loc[accepted_mask].dt.date.to_numpy(),
            "maturity_date": [None if pd.isna(v) else v for v in mat_values.tolist()],
            "batch_id": batch_id,
            "bronze_row_id": df.loc[accepted_mask, "bronze_row_id"].to_numpy(dtype=np.int64),
        }
    )

    counts = _summarize_counts(tracker)
    return ValidationOutcome(
        source_name="loans",
        accepted_df=accepted_df,
        issues_df=_build_issues_frame(df, tracker, batch_id, "loans", "loan_id"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=0,
        **counts,
    )


def _validate_account_snapshots(
    df: pd.DataFrame,
    batch_id: str,
    account_type_map: dict[str, str],
) -> ValidationOutcome:
    df = df.sort_values("source_row_number", kind="mergesort").reset_index(drop=True)
    n = len(df)
    tracker = _FailureTracker(n)
    schema = SOURCE_SCHEMAS["account_snapshots"]

    tracker.record(
        _missing_required_mask(df, schema.required_columns),
        "DQ_NULL_REQUIRED",
        "Required field missing",
        "COMPLETENESS",
        "One or more required account snapshot fields are null or blank.",
    )

    acct_id = df["account_id"].astype(str).str.strip()
    tracker.record(
        ~acct_id.str.match(re.compile(ID_PATTERNS["account_id"])),
        "DQ_MALFORMED_ID",
        "Malformed account_id on snapshot",
        "VALIDITY",
        "account_id does not match expected pattern ^ACCT-\\d{6,}$",
    )

    snap_dt = _parse_dates(df["snapshot_date"])
    tracker.record(
        snap_dt.isna(),
        "DQ_INVALID_DATE",
        "Invalid snapshot_date",
        "VALIDITY",
        "snapshot_date is not a valid YYYY-MM-DD or YYYY/MM/DD date.",
    )

    balance = _parse_decimals(df["account_balance"]).round(2)
    tracker.record(
        balance.isna(),
        "DQ_INVALID_TYPE",
        "Non-numeric account_balance",
        "VALIDITY",
        "account_balance is not a finite decimal value.",
    )

    acct_types = acct_id.map(account_type_map)
    tracker.record(
        acct_types.isna(),
        "DQ_ORPHAN_FK",
        "Orphan account_id on snapshot",
        "REFERENTIAL_INTEGRITY",
        "account_snapshots.account_id does not exist in silver.accounts.",
    )

    is_savings = (acct_types == "SAVINGS").fillna(False)
    bad_balance = (balance < MIN_NON_SAVINGS_BALANCE) | (is_savings & (balance < 0.0))
    tracker.record(
        bad_balance,
        "DQ_INVALID_AMOUNT",
        "Account balance below permitted floor",
        "CONSISTENCY",
        "Balance violates minimum overdraft floor or SAVINGS non-negative rule.",
    )

    key_df = pd.DataFrame({"account_id": acct_id, "snapshot_date": snap_dt})
    dup_mask = np.zeros(n, dtype=bool)
    valid_so_far = ~tracker.failed
    if valid_so_far.any():
        dup_mask[valid_so_far] = key_df.loc[valid_so_far].duplicated(keep="first").to_numpy()
    tracker.record(
        dup_mask,
        "DQ_DUPLICATE_KEY",
        "Duplicate (account_id, snapshot_date)",
        "UNIQUENESS",
        "Duplicate account snapshot key within the same ingestion batch.",
    )

    accepted_mask = ~tracker.failed
    accepted_df = pd.DataFrame(
        {
            "account_id": acct_id.loc[accepted_mask].to_numpy(),
            "snapshot_date": snap_dt.loc[accepted_mask].dt.date.to_numpy(),
            "account_balance": balance.loc[accepted_mask].to_numpy(),
            "batch_id": batch_id,
            "bronze_row_id": df.loc[accepted_mask, "bronze_row_id"].to_numpy(dtype=np.int64),
        }
    )

    counts = _summarize_counts(tracker)
    return ValidationOutcome(
        source_name="account_snapshots",
        accepted_df=accepted_df,
        issues_df=_build_issues_frame(df, tracker, batch_id, "account_snapshots", "account_id"),
        rows_received=n,
        rows_accepted=len(accepted_df),
        rows_rejected=int(tracker.failed.sum()),
        late_arrival_count=0,
        **counts,
    )


def validate_bronze_dataframe(
    source_name: str,
    df: pd.DataFrame,
    batch_id: str,
    valid_customer_ids: set[str] | None = None,
    account_type_map: dict[str, str] | None = None,
    watermark_cutoff: datetime | None = None,
) -> ValidationOutcome:
    """Validate and deterministically normalize a raw Bronze DataFrame for a given dataset."""
    if source_name == "customers":
        return _validate_customers(df, batch_id=batch_id, watermark_cutoff=watermark_cutoff)
    if source_name == "accounts":
        return _validate_accounts(
            df,
            batch_id=batch_id,
            valid_customer_ids=valid_customer_ids or set(),
        )
    if source_name == "transactions":
        acct_map = account_type_map or {}
        return _validate_transactions(
            df,
            batch_id=batch_id,
            valid_customer_ids=valid_customer_ids or set(),
            valid_account_ids=set(acct_map),
            watermark_cutoff=watermark_cutoff,
        )
    if source_name == "loans":
        return _validate_loans(
            df,
            batch_id=batch_id,
            valid_customer_ids=valid_customer_ids or set(),
        )
    if source_name == "account_snapshots":
        return _validate_account_snapshots(
            df,
            batch_id=batch_id,
            account_type_map=account_type_map or {},
        )
    raise ValueError(f"Unsupported source dataset '{source_name}'.")


# Public reusable helpers for domain-specific public API validators (Stages 2-4).
FailureTracker = _FailureTracker
parse_dates = _parse_dates
parse_timestamps = _parse_timestamps
parse_decimals = _parse_decimals
normalize_enum = _normalize_enum
missing_required_mask = _missing_required_mask
build_issues_frame = _build_issues_frame
summarize_failure_counts = _summarize_counts
