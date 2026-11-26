"""Deterministic vectorized synthetic financial dataset generator."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import json
from pathlib import Path
from typing import Any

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
    DATASET_ORDER,
    SOURCE_SCHEMAS,
)

SCENARIO_NAMES: tuple[str, ...] = (
    "missing_required_values",
    "duplicate_records",
    "invalid_date_formats",
    "casing_and_whitespace",
    "inconsistent_labels",
    "invalid_foreign_keys",
    "invalid_amounts",
    "invalid_currencies",
    "malformed_identifiers",
    "unexpected_data_types",
    "late_or_out_of_order_records",
)

PROFILE_DEFAULTS: dict[str, dict[str, int]] = {
    "small": {
        "customers": 250,
        "accounts": 400,
        "transactions": 2_500,
        "loans": 120,
        "snapshot_dates": 10,
    },
    "dev": {
        "customers": 5_000,
        "accounts": 8_000,
        "transactions": 50_000,
        "loans": 1_500,
        "snapshot_dates": 12,
    },
    "benchmark": {
        "customers": 25_000,
        "accounts": 40_000,
        "transactions": 600_000,
        "loans": 8_000,
        "snapshot_dates": 6,
    },
}

_FIRST_NAMES = np.array(
    [
        "Aarav", "Elena", "Marcus", "Priya", "Daniel", "Sofia", "Liam", "Hannah",
        "Noah", "Maya", "Lucas", "Clara", "Ethan", "Nadia", "Oliver", "Zara",
        "Julian", "Ananya", "Victor", "Chloe", "Samuel", "Leila", "Henry", "Riya",
    ]
)
_LAST_NAMES = np.array(
    [
        "Patel", "Chen", "Rodriguez", "Bennett", "Kim", "Okafor", "Lindqvist", "Meyer",
        "Nakamura", "Silva", "Kowalski", "Alvarez", "Hughes", "Sharma", "Moreau", "Foster",
        "Brooks", "Singh", "Keller", "Turner", "Rossi", "Park", "Weber", "Diaz",
    ]
)
_BUSINESS_PREFIXES = np.array(
    [
        "Northstar", "Apex", "Meridian", "Crestline", "Beacon", "Harborview",
        "Vanguard", "Summit", "Silverline", "Oakridge", "Keystone", "Atlas",
    ]
)
_BUSINESS_SUFFIXES = np.array(
    ["Holdings LLC", "Logistics Inc", "Systems Ltd", "Partners LP", "Retail Group", "Ventures Corp"]
)
_LOCATIONS = np.array(
    [
        "New York, US",
        "Chicago, US",
        "San Francisco, US",
        "London, UK",
        "Toronto, CA",
        "Singapore, SG",
        "Sydney, AU",
        "Berlin, DE",
    ]
)
_LOCATION_DEFAULT_CURRENCY = {
    "New York, US": "USD",
    "Chicago, US": "USD",
    "San Francisco, US": "USD",
    "London, UK": "GBP",
    "Toronto, CA": "CAD",
    "Singapore, SG": "SGD",
    "Sydney, AU": "AUD",
    "Berlin, DE": "EUR",
}

_DATE_LOOKUP_START = pd.Timestamp("2022-01-01")
_DATE_LOOKUP = (
    pd.date_range("2022-01-01", "2032-12-31", freq="D")
    .strftime("%Y-%m-%d")
    .to_numpy()
)

_INITIAL_TXN_START_EPOCH = int(pd.Timestamp("2025-01-01T00:00:00Z").timestamp())
_INITIAL_TXN_END_EPOCH = int(pd.Timestamp("2025-12-31T23:59:59Z").timestamp())
_INCREMENTAL_START_EPOCH = int(pd.Timestamp("2026-01-01T00:00:00Z").timestamp())
_INCREMENTAL_END_EPOCH = int(pd.Timestamp("2026-01-31T23:59:59Z").timestamp())


@dataclass(frozen=True)
class CorruptionConfig:
    """Per-scenario base corruption rates applied when clean=False."""

    missing_required_rate: float = 0.0025
    duplicate_rate: float = 0.0030
    invalid_date_rate: float = 0.0025
    casing_whitespace_rate: float = 0.0035
    inconsistent_label_rate: float = 0.0025
    invalid_fk_rate: float = 0.0025
    invalid_amount_rate: float = 0.0025
    invalid_currency_rate: float = 0.0020
    malformed_id_rate: float = 0.0020
    unexpected_dtype_rate: float = 0.0020
    late_out_of_order_rate: float = 0.0025
    scale: float = 1.0


@dataclass(frozen=True)
class GenerationConfig:
    """Configuration controlling synthetic dataset sizes, determinism, and anomalies."""

    profile: str = "dev"
    seed: int = 42
    clean: bool = False
    include_incremental: bool = False
    customers: int | None = None
    accounts: int | None = None
    transactions: int | None = None
    loans: int | None = None
    snapshot_dates: int | None = None
    corruption: CorruptionConfig = field(default_factory=CorruptionConfig)

    def resolved_counts(self) -> dict[str, int]:
        """Resolve dataset row/date counts from profile defaults and explicit overrides."""
        if self.profile not in PROFILE_DEFAULTS:
            valid = ", ".join(sorted(PROFILE_DEFAULTS))
            raise ValueError(f"Unknown profile '{self.profile}'. Expected one of: {valid}")
        base = PROFILE_DEFAULTS[self.profile]
        return {
            "customers": self.customers if self.customers is not None else base["customers"],
            "accounts": self.accounts if self.accounts is not None else base["accounts"],
            "transactions": self.transactions if self.transactions is not None else base["transactions"],
            "loans": self.loans if self.loans is not None else base["loans"],
            "snapshot_dates": (
                self.snapshot_dates if self.snapshot_dates is not None else base["snapshot_dates"]
            ),
        }


def _day_offset(date_str: str) -> int:
    return int((pd.Timestamp(date_str) - _DATE_LOOKUP_START).days)


def _format_ids(prefix: str, start: int, count: int, width: int) -> np.ndarray:
    return np.array([f"{prefix}-{i:0{width}d}" for i in range(start, start + count)], dtype=object)


def _format_timestamps_from_epochs(epochs: np.ndarray) -> np.ndarray:
    idx = pd.to_datetime(epochs, unit="s", utc=True)
    return idx.strftime("%Y-%m-%dT%H:%M:%SZ").to_numpy(dtype=object)


def _format_decimals(values: np.ndarray) -> np.ndarray:
    return np.array([f"{v:.2f}" for v in values.tolist()], dtype=object)


def _allocate_disjoint_rows(
    rng: np.random.Generator,
    n_rows: int,
    rule_rates: dict[str, float],
    scale: float,
    eligible_mask: np.ndarray | None = None,
) -> dict[str, np.ndarray]:
    """Sample disjoint row index arrays for each enabled corruption rule."""
    if n_rows == 0 or scale <= 0.0:
        return {rule: np.empty(0, dtype=np.int64) for rule in rule_rates}

    if eligible_mask is None:
        pool = np.arange(n_rows, dtype=np.int64)
    else:
        pool = np.flatnonzero(eligible_mask).astype(np.int64)

    if len(pool) == 0:
        return {rule: np.empty(0, dtype=np.int64) for rule in rule_rates}

    # Cap total corrupted base rows at 12% of dataset size so >85% always stay clean.
    max_corrupt_total = max(len(rule_rates), int(len(pool) * 0.12))
    desired: dict[str, int] = {}
    for rule, rate in rule_rates.items():
        if rate <= 0.0:
            desired[rule] = 0
        else:
            desired[rule] = max(1, int(round(n_rows * rate * scale)))

    total_desired = sum(desired.values())
    if total_desired > max_corrupt_total and total_desired > 0:
        shrink = max_corrupt_total / total_desired
        for rule in desired:
            if desired[rule] > 0:
                desired[rule] = max(1, int(desired[rule] * shrink))

    total_needed = min(len(pool), sum(desired.values()))
    chosen = rng.choice(pool, size=total_needed, replace=False)

    allocations: dict[str, np.ndarray] = {}
    cursor = 0
    for rule, count in desired.items():
        take = min(count, len(chosen) - cursor)
        allocations[rule] = chosen[cursor : cursor + take]
        cursor += take
    return allocations


def _corrupt_and_append_duplicates(
    rng: np.random.Generator,
    df: pd.DataFrame,
    clean_mask: np.ndarray,
    duplicate_rate: float,
    scale: float,
    conflict_column: str,
    conflict_transform: Any,
) -> tuple[pd.DataFrame, int]:
    """Append deterministic exact and conflicting duplicate rows sampled from clean rows."""
    if duplicate_rate <= 0.0 or scale <= 0.0 or len(df) == 0:
        return df, 0

    clean_indices = np.flatnonzero(clean_mask)
    if len(clean_indices) == 0:
        return df, 0

    dup_count = min(len(clean_indices), max(1, int(round(len(df) * duplicate_rate * scale))))
    picked = rng.choice(clean_indices, size=dup_count, replace=False)
    dup_df = df.iloc[picked].copy().reset_index(drop=True)

    # Second half keeps the same business key but mutates a non-key attribute.
    half = dup_count // 2
    if half < dup_count:
        transformed = conflict_transform(dup_df.iloc[half:][conflict_column])
        dup_df.iloc[half:, dup_df.columns.get_loc(conflict_column)] = np.asarray(
            transformed, dtype=object
        )

    combined = pd.concat([df, dup_df], ignore_index=True)
    return combined, dup_count


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _generate_clean_customers(
    rng: np.random.Generator,
    count: int,
    start_id: int = 1,
    creation_start: str = "2023-01-01",
    creation_end: str = "2024-12-31",
) -> pd.DataFrame:
    ids = _format_ids("CUST", start_id, count, width=6)
    segments = rng.choice(
        ALLOWED_CUSTOMER_SEGMENTS,
        size=count,
        p=[0.55, 0.20, 0.18, 0.07],
    ).astype(object)

    firsts = rng.choice(_FIRST_NAMES, size=count)
    lasts = rng.choice(_LAST_NAMES, size=count)
    biz_pre = rng.choice(_BUSINESS_PREFIXES, size=count)
    biz_suf = rng.choice(_BUSINESS_SUFFIXES, size=count)

    is_business = np.isin(segments, ["SMB", "INSTITUTIONAL"])
    names = np.where(
        is_business,
        np.char.add(np.char.add(biz_pre, " "), biz_suf),
        np.char.add(np.char.add(firsts, " "), lasts),
    ).astype(object)

    emails = np.array(
        [f"customer.{idx:06d}@finvault.test" for idx in range(start_id, start_id + count)],
        dtype=object,
    )
    locations = rng.choice(_LOCATIONS, size=count).astype(object)

    d_start = _day_offset(creation_start)
    d_end = _day_offset(creation_end)
    creation_days = rng.integers(d_start, d_end + 1, size=count)
    creation_dates = _DATE_LOOKUP[creation_days].astype(object)

    base_epoch = int(pd.Timestamp("2022-01-01T00:00:00Z").timestamp())
    update_epochs = base_epoch + creation_days * 86400 + rng.integers(3600, 72000, size=count)
    updated_at = _format_timestamps_from_epochs(update_epochs)

    return pd.DataFrame(
        {
            "customer_id": ids,
            "customer_name": names,
            "email": emails,
            "location": locations,
            "customer_segment": segments,
            "customer_creation_date": creation_dates,
            "updated_at": updated_at,
        }
    )


def _generate_clean_accounts(
    rng: np.random.Generator,
    count: int,
    customers_df: pd.DataFrame,
    start_id: int = 1,
    open_start: str = "2023-01-01",
    open_end: str = "2024-12-31",
) -> pd.DataFrame:
    ids = _format_ids("ACCT", start_id, count, width=6)
    n_cust = len(customers_df)
    if count >= n_cust:
        guaranteed = np.arange(n_cust, dtype=np.int64)
        extra = rng.integers(0, n_cust, size=count - n_cust)
        cust_idx = np.concatenate([guaranteed, extra])
        rng.shuffle(cust_idx)
    else:
        cust_idx = rng.choice(n_cust, size=count, replace=False)

    customer_ids = customers_df["customer_id"].to_numpy(dtype=object)[cust_idx]
    cust_locations = customers_df["location"].to_numpy(dtype=object)[cust_idx]
    cust_created = customers_df["customer_creation_date"].to_numpy(dtype=object)[cust_idx]

    account_types = rng.choice(
        ALLOWED_ACCOUNT_TYPES,
        size=count,
        p=[0.48, 0.30, 0.12, 0.10],
    ).astype(object)
    account_statuses = rng.choice(
        ALLOWED_ACCOUNT_STATUSES,
        size=count,
        p=[0.88, 0.06, 0.06],
    ).astype(object)

    min_day = _day_offset(open_start)
    max_day = _day_offset(open_end)
    cust_created_days = np.array([_day_offset(d) for d in cust_created], dtype=np.int64)
    low_days = np.maximum(min_day, cust_created_days)
    span = np.maximum(1, max_day - low_days + 1)
    opening_days = low_days + (rng.random(size=count) * span).astype(np.int64)
    opening_dates = _DATE_LOOKUP[np.minimum(opening_days, max_day)].astype(object)

    local_currencies = np.array(
        [_LOCATION_DEFAULT_CURRENCY.get(loc, "USD") for loc in cust_locations],
        dtype=object,
    )
    random_currencies = rng.choice(ALLOWED_CURRENCIES, size=count).astype(object)
    use_local = rng.random(size=count) < 0.75
    currencies = np.where(use_local, local_currencies, random_currencies).astype(object)

    return pd.DataFrame(
        {
            "account_id": ids,
            "customer_id": customer_ids,
            "account_type": account_types,
            "account_status": account_statuses,
            "opening_date": opening_dates,
            "currency": currencies,
        }
    )


def _generate_clean_transactions(
    rng: np.random.Generator,
    count: int,
    accounts_df: pd.DataFrame,
    start_id: int = 1,
    start_epoch: int = _INITIAL_TXN_START_EPOCH,
    end_epoch: int = _INITIAL_TXN_END_EPOCH,
) -> pd.DataFrame:
    ids = _format_ids("TXN", start_id, count, width=8)
    acct_idx = rng.integers(0, len(accounts_df), size=count)

    acct_ids = accounts_df["account_id"].to_numpy(dtype=object)[acct_idx]
    cust_ids = accounts_df["customer_id"].to_numpy(dtype=object)[acct_idx]
    acct_currencies = accounts_df["currency"].to_numpy(dtype=object)[acct_idx]

    rand_currencies = rng.choice(ALLOWED_CURRENCIES, size=count).astype(object)
    currencies = np.where(rng.random(size=count) < 0.85, acct_currencies, rand_currencies).astype(object)

    epochs = np.sort(rng.integers(start_epoch, end_epoch + 1, size=count))
    timestamps = _format_timestamps_from_epochs(epochs)

    raw_amounts = np.round(np.exp(rng.normal(loc=4.8, scale=1.35, size=count)), 2)
    amounts = _format_decimals(np.clip(raw_amounts, 1.00, 250_000.00))

    categories = rng.choice(
        ALLOWED_TRANSACTION_CATEGORIES,
        size=count,
        p=[0.12, 0.20, 0.30, 0.12, 0.10, 0.05, 0.07, 0.04],
    ).astype(object)
    payment_methods = rng.choice(
        ALLOWED_PAYMENT_METHODS,
        size=count,
        p=[0.28, 0.14, 0.36, 0.14, 0.08],
    ).astype(object)
    statuses = rng.choice(
        ALLOWED_TRANSACTION_STATUSES,
        size=count,
        p=[0.86, 0.07, 0.04, 0.03],
    ).astype(object)

    merchant_nums = rng.integers(1000, 9999, size=count)
    has_merchant = np.isin(categories, ["MERCHANT_PAYMENT", "SUBSCRIPTION", "UTILITIES"]) | (
        rng.random(size=count) < 0.30
    )
    merchant_refs = np.array(
        [f"MCH-{m:04d}" if flag else "" for m, flag in zip(merchant_nums.tolist(), has_merchant.tolist())],
        dtype=object,
    )

    return pd.DataFrame(
        {
            "transaction_id": ids,
            "customer_id": cust_ids,
            "account_id": acct_ids,
            "transaction_timestamp": timestamps,
            "amount": amounts,
            "currency": currencies,
            "transaction_category": categories,
            "payment_method": payment_methods,
            "transaction_status": statuses,
            "merchant_ref": merchant_refs,
        }
    )


def _generate_clean_loans(
    rng: np.random.Generator,
    count: int,
    customers_df: pd.DataFrame,
    start_id: int = 1,
    disb_start: str = "2023-06-01",
    disb_end: str = "2025-11-30",
) -> pd.DataFrame:
    ids = _format_ids("LOAN", start_id, count, width=6)
    cust_idx = rng.integers(0, len(customers_df), size=count)
    customer_ids = customers_df["customer_id"].to_numpy(dtype=object)[cust_idx]
    cust_created = customers_df["customer_creation_date"].to_numpy(dtype=object)[cust_idx]

    principals = np.round(rng.uniform(2_500.0, 250_000.0, size=count), 2)
    statuses = rng.choice(
        ALLOWED_LOAN_STATUSES,
        size=count,
        p=[0.65, 0.22, 0.05, 0.08],
    ).astype(object)
    ratios = rng.uniform(0.10, 0.98, size=count)
    outstanding = np.where(statuses == "PAID_OFF", 0.00, np.round(principals * ratios, 2))
    interest_rates = np.round(rng.uniform(3.25, 18.50, size=count), 2)

    min_day = _day_offset(disb_start)
    max_day = _day_offset(disb_end)
    cust_days = np.array([_day_offset(d) for d in cust_created], dtype=np.int64)
    low_days = np.maximum(min_day, cust_days)
    span = np.maximum(1, max_day - low_days + 1)
    disb_days = np.minimum(max_day, low_days + (rng.random(size=count) * span).astype(np.int64))
    term_days = rng.choice([365, 730, 1095, 1460, 1825], size=count)
    maturity_days = disb_days + term_days

    return pd.DataFrame(
        {
            "loan_id": ids,
            "customer_id": customer_ids,
            "principal_amount": _format_decimals(principals),
            "outstanding_amount": _format_decimals(outstanding),
            "interest_rate": _format_decimals(interest_rates),
            "loan_status": statuses,
            "disbursement_date": _DATE_LOOKUP[disb_days].astype(object),
            "maturity_date": _DATE_LOOKUP[maturity_days].astype(object),
        }
    )


def _snapshot_dates_for_count(n_dates: int) -> list[str]:
    if n_dates <= 0:
        return []
    if n_dates <= 12:
        month_ends = pd.date_range("2025-01-31", "2025-12-31", freq="ME").strftime("%Y-%m-%d").tolist()
        return month_ends[-n_dates:]
    return pd.date_range(end="2025-12-31", periods=n_dates, freq="D").strftime("%Y-%m-%d").tolist()


def _generate_clean_snapshots(
    rng: np.random.Generator,
    accounts_df: pd.DataFrame,
    snapshot_dates: list[str],
) -> pd.DataFrame:
    n_acct = len(accounts_df)
    n_dates = len(snapshot_dates)
    total = n_acct * n_dates
    if total == 0:
        return pd.DataFrame(columns=["account_id", "snapshot_date", "account_balance"])

    acct_ids = np.tile(accounts_df["account_id"].to_numpy(dtype=object), n_dates)
    acct_types = np.tile(accounts_df["account_type"].to_numpy(dtype=object), n_dates)
    dates = np.repeat(np.array(snapshot_dates, dtype=object), n_acct)

    base_balances = np.round(rng.uniform(250.0, 180_000.0, size=total), 2)
    is_savings = acct_types == "SAVINGS"
    overdraft_mask = (~is_savings) & (rng.random(size=total) < 0.02)
    overdrafts = -np.round(rng.uniform(10.0, 2_500.0, size=total), 2)
    balances = np.where(overdraft_mask, overdrafts, base_balances)

    return pd.DataFrame(
        {
            "account_id": acct_ids,
            "snapshot_date": dates,
            "account_balance": _format_decimals(balances),
        }
    )


def _inject_customers_corruptions(
    rng: np.random.Generator,
    df: pd.DataFrame,
    cfg: CorruptionConfig,
) -> tuple[pd.DataFrame, dict[str, int]]:
    counts = {name: 0 for name in SCENARIO_NAMES}
    n = len(df)
    rules = {
        "missing_required_values": cfg.missing_required_rate,
        "invalid_date_formats": cfg.invalid_date_rate,
        "casing_and_whitespace": cfg.casing_whitespace_rate,
        "malformed_identifiers": cfg.malformed_id_rate,
    }
    alloc = _allocate_disjoint_rows(rng, n, rules, cfg.scale)
    corrupted_mask = np.zeros(n, dtype=bool)
    for idx in alloc.values():
        corrupted_mask[idx] = True

    idx = alloc["missing_required_values"]
    if len(idx):
        df.iloc[idx, df.columns.get_loc("customer_name")] = ""
        counts["missing_required_values"] = len(idx)

    idx = alloc["invalid_date_formats"]
    if len(idx):
        bad_dates = np.array(
            ["2025/05/19" if i % 2 == 0 else "2025-13-45" for i in range(len(idx))],
            dtype=object,
        )
        df.iloc[idx, df.columns.get_loc("customer_creation_date")] = bad_dates
        counts["invalid_date_formats"] = len(idx)

    idx = alloc["casing_and_whitespace"]
    if len(idx):
        col_seg = df.columns.get_loc("customer_segment")
        col_loc = df.columns.get_loc("location")
        for pos in idx:
            df.iloc[pos, col_seg] = f"  {str(df.iloc[pos, col_seg]).lower()}  "
            df.iloc[pos, col_loc] = f"  {str(df.iloc[pos, col_loc])} "
        counts["casing_and_whitespace"] = len(idx)

    idx = alloc["malformed_identifiers"]
    if len(idx):
        df.iloc[idx, df.columns.get_loc("customer_id")] = np.array(
            [f"CUST_BAD!{k}" for k in range(len(idx))], dtype=object
        )
        counts["malformed_identifiers"] = len(idx)

    df, dup_count = _corrupt_and_append_duplicates(
        rng=rng,
        df=df,
        clean_mask=~corrupted_mask,
        duplicate_rate=cfg.duplicate_rate,
        scale=cfg.scale,
        conflict_column="location",
        conflict_transform=lambda s: ["Berlin, DE" if v != "Berlin, DE" else "Tokyo, JP" for v in s],
    )
    counts["duplicate_records"] = dup_count
    return df, counts


def _inject_accounts_corruptions(
    rng: np.random.Generator,
    df: pd.DataFrame,
    cfg: CorruptionConfig,
) -> tuple[pd.DataFrame, dict[str, int]]:
    counts = {name: 0 for name in SCENARIO_NAMES}
    n = len(df)
    rules = {
        "missing_required_values": cfg.missing_required_rate,
        "invalid_date_formats": cfg.invalid_date_rate,
        "casing_and_whitespace": cfg.casing_whitespace_rate,
        "inconsistent_labels": cfg.inconsistent_label_rate,
        "invalid_foreign_keys": cfg.invalid_fk_rate,
        "invalid_currencies": cfg.invalid_currency_rate,
        "malformed_identifiers": cfg.malformed_id_rate,
    }
    alloc = _allocate_disjoint_rows(rng, n, rules, cfg.scale)
    corrupted_mask = np.zeros(n, dtype=bool)
    for idx in alloc.values():
        corrupted_mask[idx] = True

    if len(alloc["missing_required_values"]):
        idx = alloc["missing_required_values"]
        df.iloc[idx, df.columns.get_loc("opening_date")] = ""
        counts["missing_required_values"] = len(idx)

    if len(alloc["invalid_date_formats"]):
        idx = alloc["invalid_date_formats"]
        bad = np.array(
            ["2024/11/05" if i % 2 == 0 else "INVALID_DATE" for i in range(len(idx))],
            dtype=object,
        )
        df.iloc[idx, df.columns.get_loc("opening_date")] = bad
        counts["invalid_date_formats"] = len(idx)

    if len(alloc["casing_and_whitespace"]):
        idx = alloc["casing_and_whitespace"]
        col_type = df.columns.get_loc("account_type")
        col_cur = df.columns.get_loc("currency")
        for pos in idx:
            df.iloc[pos, col_type] = f" {str(df.iloc[pos, col_type]).lower()} "
            df.iloc[pos, col_cur] = f" {str(df.iloc[pos, col_cur]).lower()}  "
        counts["casing_and_whitespace"] = len(idx)

    if len(alloc["inconsistent_labels"]):
        idx = alloc["inconsistent_labels"]
        bad_labels = np.array(
            ["active_ok" if i % 2 == 0 else "DORMANT_UNKNOWN" for i in range(len(idx))],
            dtype=object,
        )
        df.iloc[idx, df.columns.get_loc("account_status")] = bad_labels
        counts["inconsistent_labels"] = len(idx)

    if len(alloc["invalid_foreign_keys"]):
        idx = alloc["invalid_foreign_keys"]
        df.iloc[idx, df.columns.get_loc("customer_id")] = "CUST-99999999"
        counts["invalid_foreign_keys"] = len(idx)

    if len(alloc["invalid_currencies"]):
        idx = alloc["invalid_currencies"]
        bad_cur = np.array(["BTC", "XYZ", "US$"] * (len(idx) // 3 + 1), dtype=object)[: len(idx)]
        df.iloc[idx, df.columns.get_loc("currency")] = bad_cur
        counts["invalid_currencies"] = len(idx)

    if len(alloc["malformed_identifiers"]):
        idx = alloc["malformed_identifiers"]
        df.iloc[idx, df.columns.get_loc("account_id")] = np.array(
            [f"ACCT#{k}" for k in range(len(idx))], dtype=object
        )
        counts["malformed_identifiers"] = len(idx)

    df, dup_count = _corrupt_and_append_duplicates(
        rng=rng,
        df=df,
        clean_mask=~corrupted_mask,
        duplicate_rate=cfg.duplicate_rate,
        scale=cfg.scale,
        conflict_column="account_status",
        conflict_transform=lambda s: ["FROZEN" if v != "FROZEN" else "ACTIVE" for v in s],
    )
    counts["duplicate_records"] = dup_count
    return df, counts


def _inject_transactions_corruptions(
    rng: np.random.Generator,
    df: pd.DataFrame,
    cfg: CorruptionConfig,
    late_timestamps: list[str],
) -> tuple[pd.DataFrame, dict[str, int]]:
    counts = {name: 0 for name in SCENARIO_NAMES}
    n = len(df)
    # Allocate late_or_out_of_order_records exclusively in the tail 30% so timestamps strictly regress.
    tail_mask = np.zeros(n, dtype=bool)
    tail_start = int(n * 0.70)
    tail_mask[tail_start:] = True

    late_alloc = _allocate_disjoint_rows(
        rng,
        n,
        {"late_or_out_of_order_records": cfg.late_out_of_order_rate},
        cfg.scale,
        eligible_mask=tail_mask,
    )
    late_idx = late_alloc["late_or_out_of_order_records"]
    occupied_mask = np.zeros(n, dtype=bool)
    occupied_mask[late_idx] = True

    other_rules = {
        "missing_required_values": cfg.missing_required_rate,
        "invalid_date_formats": cfg.invalid_date_rate,
        "casing_and_whitespace": cfg.casing_whitespace_rate,
        "inconsistent_labels": cfg.inconsistent_label_rate,
        "invalid_foreign_keys": cfg.invalid_fk_rate,
        "invalid_amounts": cfg.invalid_amount_rate,
        "invalid_currencies": cfg.invalid_currency_rate,
        "malformed_identifiers": cfg.malformed_id_rate,
        "unexpected_data_types": cfg.unexpected_dtype_rate,
    }
    alloc = _allocate_disjoint_rows(rng, n, other_rules, cfg.scale, eligible_mask=~occupied_mask)
    for idx in alloc.values():
        occupied_mask[idx] = True

    if len(late_idx):
        chosen_late = rng.choice(late_timestamps, size=len(late_idx)).astype(object)
        df.iloc[late_idx, df.columns.get_loc("transaction_timestamp")] = chosen_late
        counts["late_or_out_of_order_records"] = len(late_idx)

    if len(alloc["missing_required_values"]):
        idx = alloc["missing_required_values"]
        col_amt = df.columns.get_loc("amount")
        col_cust = df.columns.get_loc("customer_id")
        col_ts = df.columns.get_loc("transaction_timestamp")
        for k, pos in enumerate(idx):
            mod = k % 3
            if mod == 0:
                df.iloc[pos, col_amt] = ""
            elif mod == 1:
                df.iloc[pos, col_cust] = ""
            else:
                df.iloc[pos, col_ts] = ""
        counts["missing_required_values"] = len(idx)

    if len(alloc["invalid_date_formats"]):
        idx = alloc["invalid_date_formats"]
        bad = np.array(
            ["2025/05/19 08:30:00" if i % 2 == 0 else "2025-13-45T99:00:00Z" for i in range(len(idx))],
            dtype=object,
        )
        df.iloc[idx, df.columns.get_loc("transaction_timestamp")] = bad
        counts["invalid_date_formats"] = len(idx)

    if len(alloc["casing_and_whitespace"]):
        idx = alloc["casing_and_whitespace"]
        col_cur = df.columns.get_loc("currency")
        col_stat = df.columns.get_loc("transaction_status")
        col_pm = df.columns.get_loc("payment_method")
        for pos in idx:
            df.iloc[pos, col_cur] = f"  {str(df.iloc[pos, col_cur]).lower()}  "
            df.iloc[pos, col_stat] = f" {str(df.iloc[pos, col_stat]).lower()} "
            df.iloc[pos, col_pm] = f"  {str(df.iloc[pos, col_pm]).lower()}"
        counts["casing_and_whitespace"] = len(idx)

    if len(alloc["inconsistent_labels"]):
        idx = alloc["inconsistent_labels"]
        col_pm = df.columns.get_loc("payment_method")
        col_stat = df.columns.get_loc("transaction_status")
        col_cat = df.columns.get_loc("transaction_category")
        for k, pos in enumerate(idx):
            mod = k % 3
            if mod == 0:
                df.iloc[pos, col_pm] = "wire_transfer"
            elif mod == 1:
                df.iloc[pos, col_stat] = "UNKNOWN_STATUS"
            else:
                df.iloc[pos, col_cat] = "CRYPTO_SPECULATION"
        counts["inconsistent_labels"] = len(idx)

    if len(alloc["invalid_foreign_keys"]):
        idx = alloc["invalid_foreign_keys"]
        half = len(idx) // 2
        if half:
            df.iloc[idx[:half], df.columns.get_loc("customer_id")] = "CUST-99999999"
        df.iloc[idx[half:], df.columns.get_loc("account_id")] = "ACCT-99999999"
        counts["invalid_foreign_keys"] = len(idx)

    if len(alloc["invalid_amounts"]):
        idx = alloc["invalid_amounts"]
        bad_amts = np.array(
            ["-125.50" if i % 2 == 0 else "0.00" for i in range(len(idx))], dtype=object
        )
        df.iloc[idx, df.columns.get_loc("amount")] = bad_amts
        counts["invalid_amounts"] = len(idx)

    if len(alloc["invalid_currencies"]):
        idx = alloc["invalid_currencies"]
        bad_cur = np.array(["XYZ", "BTC", "US$"] * (len(idx) // 3 + 1), dtype=object)[: len(idx)]
        df.iloc[idx, df.columns.get_loc("currency")] = bad_cur
        counts["invalid_currencies"] = len(idx)

    if len(alloc["malformed_identifiers"]):
        idx = alloc["malformed_identifiers"]
        df.iloc[idx, df.columns.get_loc("transaction_id")] = np.array(
            [f"TXN-BAD!{k}" for k in range(len(idx))], dtype=object
        )
        counts["malformed_identifiers"] = len(idx)

    if len(alloc["unexpected_data_types"]):
        idx = alloc["unexpected_data_types"]
        bad_vals = np.array(
            ["N/A" if i % 2 == 0 else "NOT_A_NUMBER" for i in range(len(idx))], dtype=object
        )
        df.iloc[idx, df.columns.get_loc("amount")] = bad_vals
        counts["unexpected_data_types"] = len(idx)

    df, dup_count = _corrupt_and_append_duplicates(
        rng=rng,
        df=df,
        clean_mask=~occupied_mask,
        duplicate_rate=cfg.duplicate_rate,
        scale=cfg.scale,
        conflict_column="amount",
        conflict_transform=lambda s: [f"{float(v) + 10.00:.2f}" for v in s],
    )
    counts["duplicate_records"] = dup_count
    return df, counts


def _inject_loans_corruptions(
    rng: np.random.Generator,
    df: pd.DataFrame,
    cfg: CorruptionConfig,
) -> tuple[pd.DataFrame, dict[str, int]]:
    counts = {name: 0 for name in SCENARIO_NAMES}
    n = len(df)
    rules = {
        "missing_required_values": cfg.missing_required_rate,
        "invalid_date_formats": cfg.invalid_date_rate,
        "casing_and_whitespace": cfg.casing_whitespace_rate,
        "inconsistent_labels": cfg.inconsistent_label_rate,
        "invalid_foreign_keys": cfg.invalid_fk_rate,
        "invalid_amounts": cfg.invalid_amount_rate,
        "malformed_identifiers": cfg.malformed_id_rate,
        "unexpected_data_types": cfg.unexpected_dtype_rate,
    }
    alloc = _allocate_disjoint_rows(rng, n, rules, cfg.scale)
    corrupted_mask = np.zeros(n, dtype=bool)
    for idx in alloc.values():
        corrupted_mask[idx] = True

    if len(alloc["missing_required_values"]):
        idx = alloc["missing_required_values"]
        df.iloc[idx, df.columns.get_loc("principal_amount")] = ""
        counts["missing_required_values"] = len(idx)

    if len(alloc["invalid_date_formats"]):
        idx = alloc["invalid_date_formats"]
        bad = np.array(
            ["2024/08/15" if i % 2 == 0 else "19-99-2024" for i in range(len(idx))], dtype=object
        )
        df.iloc[idx, df.columns.get_loc("disbursement_date")] = bad
        counts["invalid_date_formats"] = len(idx)

    if len(alloc["casing_and_whitespace"]):
        idx = alloc["casing_and_whitespace"]
        col_stat = df.columns.get_loc("loan_status")
        for pos in idx:
            df.iloc[pos, col_stat] = f"  {str(df.iloc[pos, col_stat]).lower()} "
        counts["casing_and_whitespace"] = len(idx)

    if len(alloc["inconsistent_labels"]):
        idx = alloc["inconsistent_labels"]
        df.iloc[idx, df.columns.get_loc("loan_status")] = "DELINQUENT_UNKNOWN"
        counts["inconsistent_labels"] = len(idx)

    if len(alloc["invalid_foreign_keys"]):
        idx = alloc["invalid_foreign_keys"]
        df.iloc[idx, df.columns.get_loc("customer_id")] = "CUST-99999999"
        counts["invalid_foreign_keys"] = len(idx)

    if len(alloc["invalid_amounts"]):
        idx = alloc["invalid_amounts"]
        col_prin = df.columns.get_loc("principal_amount")
        col_out = df.columns.get_loc("outstanding_amount")
        col_rate = df.columns.get_loc("interest_rate")
        for k, pos in enumerate(idx):
            if k % 2 == 0:
                df.iloc[pos, col_out] = f"{float(df.iloc[pos, col_prin]) * 1.35:.2f}"
            else:
                df.iloc[pos, col_rate] = "-3.25"
        counts["invalid_amounts"] = len(idx)

    if len(alloc["malformed_identifiers"]):
        idx = alloc["malformed_identifiers"]
        df.iloc[idx, df.columns.get_loc("loan_id")] = np.array(
            [f"LOAN-BAD!{k}" for k in range(len(idx))], dtype=object
        )
        counts["malformed_identifiers"] = len(idx)

    if len(alloc["unexpected_data_types"]):
        idx = alloc["unexpected_data_types"]
        df.iloc[idx, df.columns.get_loc("interest_rate")] = "TBD"
        counts["unexpected_data_types"] = len(idx)

    df, dup_count = _corrupt_and_append_duplicates(
        rng=rng,
        df=df,
        clean_mask=~corrupted_mask,
        duplicate_rate=cfg.duplicate_rate,
        scale=cfg.scale,
        conflict_column="outstanding_amount",
        conflict_transform=lambda s: [f"{float(v) + 50.00:.2f}" for v in s],
    )
    counts["duplicate_records"] = dup_count
    return df, counts


def _inject_snapshots_corruptions(
    rng: np.random.Generator,
    df: pd.DataFrame,
    cfg: CorruptionConfig,
) -> tuple[pd.DataFrame, dict[str, int]]:
    counts = {name: 0 for name in SCENARIO_NAMES}
    n = len(df)
    rules = {
        "missing_required_values": cfg.missing_required_rate,
        "invalid_date_formats": cfg.invalid_date_rate,
        "invalid_foreign_keys": cfg.invalid_fk_rate,
        "invalid_amounts": cfg.invalid_amount_rate,
        "unexpected_data_types": cfg.unexpected_dtype_rate,
    }
    alloc = _allocate_disjoint_rows(rng, n, rules, cfg.scale)
    corrupted_mask = np.zeros(n, dtype=bool)
    for idx in alloc.values():
        corrupted_mask[idx] = True

    if len(alloc["missing_required_values"]):
        idx = alloc["missing_required_values"]
        df.iloc[idx, df.columns.get_loc("account_balance")] = ""
        counts["missing_required_values"] = len(idx)

    if len(alloc["invalid_date_formats"]):
        idx = alloc["invalid_date_formats"]
        bad = np.array(
            ["2025/12/31" if i % 2 == 0 else "2025-99-99" for i in range(len(idx))], dtype=object
        )
        df.iloc[idx, df.columns.get_loc("snapshot_date")] = bad
        counts["invalid_date_formats"] = len(idx)

    if len(alloc["invalid_foreign_keys"]):
        idx = alloc["invalid_foreign_keys"]
        df.iloc[idx, df.columns.get_loc("account_id")] = "ACCT-99999999"
        counts["invalid_foreign_keys"] = len(idx)

    if len(alloc["invalid_amounts"]):
        idx = alloc["invalid_amounts"]
        df.iloc[idx, df.columns.get_loc("account_balance")] = "-150000.00"
        counts["invalid_amounts"] = len(idx)

    if len(alloc["unexpected_data_types"]):
        idx = alloc["unexpected_data_types"]
        df.iloc[idx, df.columns.get_loc("account_balance")] = "ERR_BAL"
        counts["unexpected_data_types"] = len(idx)

    df, dup_count = _corrupt_and_append_duplicates(
        rng=rng,
        df=df,
        clean_mask=~corrupted_mask,
        duplicate_rate=cfg.duplicate_rate,
        scale=cfg.scale,
        conflict_column="account_balance",
        conflict_transform=lambda s: [f"{float(v) + 25.00:.2f}" for v in s],
    )
    counts["duplicate_records"] = dup_count
    return df, counts


def _write_batch(
    output_dir: Path,
    tables: dict[str, pd.DataFrame],
    base_counts: dict[str, int],
    issue_counts: dict[str, dict[str, int]],
) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    batch_summary: dict[str, Any] = {}
    for dataset_name in DATASET_ORDER:
        schema = SOURCE_SCHEMAS[dataset_name]
        df = tables[dataset_name][list(schema.column_names)]
        csv_path = output_dir / schema.filename
        df.to_csv(csv_path, index=False)
        batch_summary[dataset_name] = {
            "filename": schema.filename,
            "path": str(csv_path),
            "base_rows": base_counts[dataset_name],
            "total_rows": len(df),
            "sha256": _sha256_file(csv_path),
            "injected_issues": issue_counts[dataset_name],
            "total_injected_issues": sum(issue_counts[dataset_name].values()),
        }
    return batch_summary


def _build_incremental_batch(
    rng: np.random.Generator,
    clean_customers: pd.DataFrame,
    clean_accounts: pd.DataFrame,
    counts_cfg: dict[str, int],
    clean_mode: bool,
    corruption_cfg: CorruptionConfig,
) -> tuple[dict[str, pd.DataFrame], dict[str, int], dict[str, dict[str, int]], dict[str, int]]:
    """Build deterministic delta batch including SCD Type 2 customer changes and late transactions."""
    n_cust_base = len(clean_customers)
    n_acct_base = len(clean_accounts)
    n_txn_base = counts_cfg["transactions"]
    n_loan_base = counts_cfg["loans"]

    # Select subset of existing customers with segment/location updates for SCD Type 2 testing.
    n_scd_updates = min(n_cust_base, max(5, int(n_cust_base * 0.05)))
    scd_indices = rng.choice(n_cust_base, size=n_scd_updates, replace=False)
    scd_updates_df = clean_customers.iloc[scd_indices].copy().reset_index(drop=True)

    seg_cycle = {
        "RETAIL": "AFFLUENT",
        "AFFLUENT": "INSTITUTIONAL",
        "SMB": "INSTITUTIONAL",
        "INSTITUTIONAL": "SMB",
    }
    loc_cycle = {loc: _LOCATIONS[(i + 1) % len(_LOCATIONS)] for i, loc in enumerate(_LOCATIONS)}

    for i in range(n_scd_updates):
        if i % 2 == 0:
            cur_seg = str(scd_updates_df.iloc[i]["customer_segment"])
            scd_updates_df.iloc[i, scd_updates_df.columns.get_loc("customer_segment")] = seg_cycle[cur_seg]
        else:
            cur_loc = str(scd_updates_df.iloc[i]["location"])
            scd_updates_df.iloc[i, scd_updates_df.columns.get_loc("location")] = loc_cycle[cur_loc]

    upd_epochs = rng.integers(
        _INCREMENTAL_START_EPOCH + 4 * 86400,
        _INCREMENTAL_END_EPOCH - 5 * 86400,
        size=n_scd_updates,
    )
    scd_updates_df["updated_at"] = _format_timestamps_from_epochs(upd_epochs)

    n_new_cust = max(5, int(n_cust_base * 0.02))
    new_cust_df = _generate_clean_customers(
        rng,
        n_new_cust,
        start_id=n_cust_base + 1,
        creation_start="2026-01-01",
        creation_end="2026-01-25",
    )
    inc_customers_clean = pd.concat([scd_updates_df, new_cust_df], ignore_index=True)

    n_new_acct = max(5, int(n_acct_base * 0.03))
    combined_customers = pd.concat([clean_customers, new_cust_df], ignore_index=True)
    inc_accounts_clean = _generate_clean_accounts(
        rng,
        n_new_acct,
        combined_customers,
        start_id=n_acct_base + 1,
        open_start="2026-01-01",
        open_end="2026-01-28",
    )

    n_new_txn = max(50, int(n_txn_base * 0.10))
    combined_accounts = pd.concat([clean_accounts, inc_accounts_clean], ignore_index=True)
    inc_txns_clean = _generate_clean_transactions(
        rng,
        n_new_txn,
        combined_accounts,
        start_id=n_txn_base + 1,
        start_epoch=_INCREMENTAL_START_EPOCH,
        end_epoch=_INCREMENTAL_END_EPOCH,
    )

    n_new_loans = max(5, int(n_loan_base * 0.05))
    inc_loans_clean = _generate_clean_loans(
        rng,
        n_new_loans,
        combined_customers,
        start_id=n_loan_base + 1,
        disb_start="2026-01-01",
        disb_end="2026-01-28",
    )

    inc_snapshots_clean = _generate_clean_snapshots(rng, combined_accounts, ["2026-01-31"])

    inc_tables = {
        "customers": inc_customers_clean,
        "accounts": inc_accounts_clean,
        "transactions": inc_txns_clean,
        "loans": inc_loans_clean,
        "account_snapshots": inc_snapshots_clean,
    }
    base_counts = {name: len(df) for name, df in inc_tables.items()}

    if clean_mode:
        issue_counts = {name: {s: 0 for s in SCENARIO_NAMES} for name in DATASET_ORDER}
    else:
        inc_tables["customers"], c_issues = _inject_customers_corruptions(rng, inc_tables["customers"], corruption_cfg)
        inc_tables["accounts"], a_issues = _inject_accounts_corruptions(rng, inc_tables["accounts"], corruption_cfg)
        inc_tables["transactions"], t_issues = _inject_transactions_corruptions(
            rng,
            inc_tables["transactions"],
            corruption_cfg,
            late_timestamps=["2025-12-05T14:20:00Z", "2025-12-12T09:15:00Z", "2025-12-19T18:45:00Z"],
        )
        inc_tables["loans"], l_issues = _inject_loans_corruptions(rng, inc_tables["loans"], corruption_cfg)
        inc_tables["account_snapshots"], s_issues = _inject_snapshots_corruptions(
            rng, inc_tables["account_snapshots"], corruption_cfg
        )
        issue_counts = {
            "customers": c_issues,
            "accounts": a_issues,
            "transactions": t_issues,
            "loans": l_issues,
            "account_snapshots": s_issues,
        }

    metadata_extra = {
        "scd_type2_customer_updates": n_scd_updates,
        "new_customers": n_new_cust,
    }
    return inc_tables, base_counts, issue_counts, metadata_extra


def generate_datasets(config: GenerationConfig, output_dir: Path | str) -> dict[str, Any]:
    """Generate deterministic synthetic datasets and write generation_manifest.json."""
    out_path = Path(output_dir)
    counts = config.resolved_counts()
    rng = np.random.default_rng(config.seed)

    clean_customers = _generate_clean_customers(rng, counts["customers"])
    clean_accounts = _generate_clean_accounts(rng, counts["accounts"], clean_customers)
    clean_transactions = _generate_clean_transactions(rng, counts["transactions"], clean_accounts)
    clean_loans = _generate_clean_loans(rng, counts["loans"], clean_customers)
    snapshot_dates = _snapshot_dates_for_count(counts["snapshot_dates"])
    clean_snapshots = _generate_clean_snapshots(rng, clean_accounts, snapshot_dates)

    # Keep clean copies before corruption if incremental batch needs clean parent keys.
    customers_ref = clean_customers.copy()
    accounts_ref = clean_accounts.copy()

    initial_tables = {
        "customers": clean_customers,
        "accounts": clean_accounts,
        "transactions": clean_transactions,
        "loans": clean_loans,
        "account_snapshots": clean_snapshots,
    }
    base_counts = {name: len(df) for name, df in initial_tables.items()}

    if config.clean:
        issue_counts = {name: {s: 0 for s in SCENARIO_NAMES} for name in DATASET_ORDER}
    else:
        initial_tables["customers"], c_issues = _inject_customers_corruptions(
            rng, initial_tables["customers"], config.corruption
        )
        initial_tables["accounts"], a_issues = _inject_accounts_corruptions(
            rng, initial_tables["accounts"], config.corruption
        )
        initial_tables["transactions"], t_issues = _inject_transactions_corruptions(
            rng,
            initial_tables["transactions"],
            config.corruption,
            late_timestamps=["2024-11-10T10:15:00Z", "2024-11-24T16:40:00Z", "2024-12-08T11:05:00Z"],
        )
        initial_tables["loans"], l_issues = _inject_loans_corruptions(
            rng, initial_tables["loans"], config.corruption
        )
        initial_tables["account_snapshots"], s_issues = _inject_snapshots_corruptions(
            rng, initial_tables["account_snapshots"], config.corruption
        )
        issue_counts = {
            "customers": c_issues,
            "accounts": a_issues,
            "transactions": t_issues,
            "loans": l_issues,
            "account_snapshots": s_issues,
        }

    initial_summary = _write_batch(out_path, initial_tables, base_counts, issue_counts)

    aggregated_issues: dict[str, int] = {
        scenario: sum(issue_counts[ds][scenario] for ds in DATASET_ORDER)
        for scenario in SCENARIO_NAMES
    }

    manifest: dict[str, Any] = {
        "generator_version": "1.0.0",
        "config": {
            "profile": config.profile,
            "seed": config.seed,
            "clean": config.clean,
            "include_incremental": config.include_incremental,
            "resolved_counts": counts,
            "corruption": asdict(config.corruption),
        },
        "simulation_window": {
            "initial_transactions": "2025-01-01T00:00:00Z..2025-12-31T23:59:59Z",
            "snapshot_dates": snapshot_dates,
        },
        "datasets": initial_summary,
        "issue_totals_by_scenario": aggregated_issues,
        "total_injected_issues": sum(aggregated_issues.values()),
    }

    if config.include_incremental:
        inc_tables, inc_base, inc_issues, inc_extra = _build_incremental_batch(
            rng=rng,
            clean_customers=customers_ref,
            clean_accounts=accounts_ref,
            counts_cfg=counts,
            clean_mode=config.clean,
            corruption_cfg=config.corruption,
        )
        inc_summary = _write_batch(out_path / "incremental", inc_tables, inc_base, inc_issues)
        inc_totals = {
            scenario: sum(inc_issues[ds][scenario] for ds in DATASET_ORDER)
            for scenario in SCENARIO_NAMES
        }
        manifest["incremental"] = {
            "window": "2026-01-01T00:00:00Z..2026-01-31T23:59:59Z",
            "datasets": inc_summary,
            "issue_totals_by_scenario": inc_totals,
            "total_injected_issues": sum(inc_totals.values()),
            **inc_extra,
        }

    manifest_path = out_path / "generation_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest
