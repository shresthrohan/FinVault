"""Unit tests for deterministic synthetic dataset generation and corruption injection."""

from pathlib import Path
import re

import pandas as pd

from ingestion.sources.generator import (
    SCENARIO_NAMES,
    CorruptionConfig,
    GenerationConfig,
    generate_datasets,
)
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
    ID_PATTERNS,
    SOURCE_SCHEMAS,
)


def _read_raw_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def test_generation_determinism_and_seed_sensitivity(tmp_path: Path) -> None:
    cfg_a = GenerationConfig(profile="small", seed=42, clean=False, include_incremental=True)
    cfg_b = GenerationConfig(profile="small", seed=42, clean=False, include_incremental=True)
    cfg_other = GenerationConfig(profile="small", seed=99, clean=False, include_incremental=True)

    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"
    dir_other = tmp_path / "run_other"

    manifest_a = generate_datasets(cfg_a, dir_a)
    manifest_b = generate_datasets(cfg_b, dir_b)
    manifest_other = generate_datasets(cfg_other, dir_other)

    assert manifest_a["issue_totals_by_scenario"] == manifest_b["issue_totals_by_scenario"]
    assert manifest_a["incremental"]["issue_totals_by_scenario"] == manifest_b["incremental"]["issue_totals_by_scenario"]

    for ds in DATASET_ORDER:
        assert manifest_a["datasets"][ds]["sha256"] == manifest_b["datasets"][ds]["sha256"]
        assert (
            manifest_a["incremental"]["datasets"][ds]["sha256"]
            == manifest_b["incremental"]["datasets"][ds]["sha256"]
        )
        assert manifest_a["datasets"][ds]["sha256"] != manifest_other["datasets"][ds]["sha256"]


def test_clean_reference_dataset_integrity(tmp_path: Path) -> None:
    cfg = GenerationConfig(
        profile="small",
        seed=42,
        clean=True,
        corruption=CorruptionConfig(scale=0.0),
    )
    manifest = generate_datasets(cfg, tmp_path)
    assert manifest["total_injected_issues"] == 0

    customers = _read_raw_csv(tmp_path / "customers.csv")
    accounts = _read_raw_csv(tmp_path / "accounts.csv")
    transactions = _read_raw_csv(tmp_path / "transactions.csv")
    loans = _read_raw_csv(tmp_path / "loans.csv")
    snapshots = _read_raw_csv(tmp_path / "account_snapshots.csv")

    assert len(customers) == 250
    assert len(accounts) == 400
    assert len(transactions) == 2_500
    assert len(loans) == 120
    assert len(snapshots) == 4_000

    frames = {
        "customers": customers,
        "accounts": accounts,
        "transactions": transactions,
        "loans": loans,
        "account_snapshots": snapshots,
    }
    for name, df in frames.items():
        schema = SOURCE_SCHEMAS[name]
        assert tuple(df.columns) == schema.column_names
        for req_col in schema.required_columns:
            assert (df[req_col].str.strip() != "").all(), f"Blank {req_col} in clean {name}"
        assert not df.duplicated(subset=list(schema.business_key)).any()

    assert customers["customer_id"].str.match(ID_PATTERNS["customer_id"]).all()
    assert accounts["account_id"].str.match(ID_PATTERNS["account_id"]).all()
    assert transactions["transaction_id"].str.match(ID_PATTERNS["transaction_id"]).all()
    assert loans["loan_id"].str.match(ID_PATTERNS["loan_id"]).all()

    valid_cust_ids = set(customers["customer_id"])
    valid_acct_ids = set(accounts["account_id"])
    acct_owner = dict(zip(accounts["account_id"], accounts["customer_id"]))

    assert set(accounts["customer_id"]).issubset(valid_cust_ids)
    assert set(transactions["customer_id"]).issubset(valid_cust_ids)
    assert set(transactions["account_id"]).issubset(valid_acct_ids)
    assert set(loans["customer_id"]).issubset(valid_cust_ids)
    assert set(snapshots["account_id"]).issubset(valid_acct_ids)

    # Transaction customer must match the account owner in clean reference data.
    txn_owners = transactions["account_id"].map(acct_owner)
    assert (transactions["customer_id"] == txn_owners).all()

    assert set(customers["customer_segment"]).issubset(ALLOWED_CUSTOMER_SEGMENTS)
    assert set(accounts["account_type"]).issubset(ALLOWED_ACCOUNT_TYPES)
    assert set(accounts["account_status"]).issubset(ALLOWED_ACCOUNT_STATUSES)
    assert set(accounts["currency"]).issubset(ALLOWED_CURRENCIES)
    assert set(transactions["currency"]).issubset(ALLOWED_CURRENCIES)
    assert set(transactions["transaction_category"]).issubset(ALLOWED_TRANSACTION_CATEGORIES)
    assert set(transactions["payment_method"]).issubset(ALLOWED_PAYMENT_METHODS)
    assert set(transactions["transaction_status"]).issubset(ALLOWED_TRANSACTION_STATUSES)
    assert set(loans["loan_status"]).issubset(ALLOWED_LOAN_STATUSES)

    txn_amounts = transactions["amount"].astype(float)
    assert (txn_amounts > 0.0).all()

    principals = loans["principal_amount"].astype(float)
    outstanding = loans["outstanding_amount"].astype(float)
    rates = loans["interest_rate"].astype(float)
    assert (principals > 0.0).all()
    assert (outstanding >= 0.0).all()
    assert (outstanding <= principals).all()
    assert (rates >= 0.0).all()

    savings_accts = set(accounts.loc[accounts["account_type"] == "SAVINGS", "account_id"])
    savings_bal = snapshots.loc[snapshots["account_id"].isin(savings_accts), "account_balance"].astype(float)
    assert (savings_bal >= 0.0).all()

    # Clean transaction timestamps are valid ISO-8601 UTC and non-decreasing.
    parsed_ts = pd.to_datetime(transactions["transaction_timestamp"], format="%Y-%m-%dT%H:%M:%SZ", utc=True)
    assert parsed_ts.is_monotonic_increasing


def test_corrupted_dataset_injects_all_scenarios_while_preserving_majority_clean(tmp_path: Path) -> None:
    cfg = GenerationConfig(profile="small", seed=42, clean=False)
    manifest = generate_datasets(cfg, tmp_path)

    totals = manifest["issue_totals_by_scenario"]
    for scenario in SCENARIO_NAMES:
        assert totals[scenario] > 0, f"Scenario '{scenario}' had 0 injected cases"

    total_base = sum(info["base_rows"] for info in manifest["datasets"].values())
    assert manifest["total_injected_issues"] / total_base < 0.15

    for ds in DATASET_ORDER:
        info = manifest["datasets"][ds]
        assert info["total_rows"] == info["base_rows"] + info["injected_issues"]["duplicate_records"]

    customers = _read_raw_csv(tmp_path / "customers.csv")
    accounts = _read_raw_csv(tmp_path / "accounts.csv")
    transactions = _read_raw_csv(tmp_path / "transactions.csv")
    loans = _read_raw_csv(tmp_path / "loans.csv")
    snapshots = _read_raw_csv(tmp_path / "account_snapshots.csv")

    # 1. Missing required values
    assert (customers["customer_name"] == "").any()
    assert (transactions["amount"] == "").sum() + (transactions["customer_id"] == "").sum() + (
        transactions["transaction_timestamp"] == ""
    ).sum() > 0

    # 2. Duplicate business keys
    assert transactions["transaction_id"].duplicated().sum() == manifest["datasets"]["transactions"]["injected_issues"]["duplicate_records"]

    # 3. Invalid or alternate date formats
    strict_ts = pd.to_datetime(transactions["transaction_timestamp"], format="%Y-%m-%dT%H:%M:%SZ", errors="coerce")
    assert strict_ts.isna().any()

    # 4. Casing & whitespace issues
    assert (customers["customer_segment"] != customers["customer_segment"].str.strip().str.upper()).any()
    assert (transactions["currency"] != transactions["currency"].str.strip().str.upper()).any()

    # 5. Inconsistent/unknown labels
    norm_pm = transactions["payment_method"].str.strip().str.upper()
    assert (~norm_pm.isin(ALLOWED_PAYMENT_METHODS)).any()

    # 6. Invalid foreign keys
    assert (transactions["customer_id"] == "CUST-99999999").any() or (
        transactions["account_id"] == "ACCT-99999999"
    ).any()
    assert (snapshots["account_id"] == "ACCT-99999999").any()

    # 7. Invalid amounts
    numeric_txn_amt = pd.to_numeric(transactions["amount"], errors="coerce")
    assert (numeric_txn_amt <= 0.0).any()
    numeric_prin = pd.to_numeric(loans["principal_amount"], errors="coerce")
    numeric_out = pd.to_numeric(loans["outstanding_amount"], errors="coerce")
    assert (numeric_out > numeric_prin).any()

    # 8. Invalid currencies
    norm_cur = transactions["currency"].str.strip().str.upper()
    assert (~norm_cur.isin(ALLOWED_CURRENCIES)).any()
    assert (accounts["currency"].str.strip().str.upper().isin(["BTC", "XYZ", "US$"])).any()

    # 9. Malformed IDs
    assert (~customers["customer_id"].str.match(re.compile(ID_PATTERNS["customer_id"]))).any()
    assert (~transactions["transaction_id"].str.match(re.compile(ID_PATTERNS["transaction_id"]))).any()

    # 10. Unexpected data types (non-numeric strings in numeric fields)
    non_empty_amt = transactions["amount"] != ""
    assert pd.to_numeric(transactions.loc[non_empty_amt, "amount"], errors="coerce").isna().any()
    assert pd.to_numeric(loans["interest_rate"], errors="coerce").isna().any()

    # 11. Late / out-of-order timestamps in transactions
    valid_2024_late = transactions["transaction_timestamp"].str.startswith("2024-")
    assert valid_2024_late.any()
    first_late_pos = int(valid_2024_late[valid_2024_late].index[0])
    assert first_late_pos > len(transactions) // 2


def test_incremental_batch_contains_scd2_customer_changes_and_late_arrivals(tmp_path: Path) -> None:
    cfg = GenerationConfig(profile="small", seed=42, clean=False, include_incremental=True)
    manifest = generate_datasets(cfg, tmp_path)
    assert "incremental" in manifest

    init_cust = _read_raw_csv(tmp_path / "customers.csv")
    inc_cust = _read_raw_csv(tmp_path / "incremental" / "customers.csv")
    inc_txns = _read_raw_csv(tmp_path / "incremental" / "transactions.csv")

    merged = inc_cust.merge(init_cust, on="customer_id", suffixes=("_inc", "_init"))
    assert len(merged) >= 1

    changed_attr = (merged["customer_segment_inc"] != merged["customer_segment_init"]) | (
        merged["location_inc"] != merged["location_init"]
    )
    assert changed_attr.sum() >= 1
    assert (merged["updated_at_inc"] > merged["updated_at_init"]).all()

    assert inc_txns["transaction_timestamp"].str.startswith("2026-01-").any()
    assert inc_txns["transaction_timestamp"].str.startswith("2025-12-").any()
