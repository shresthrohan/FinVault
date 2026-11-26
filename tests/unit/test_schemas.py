"""Unit tests for FinVault source dataset schemas and contracts."""

from ingestion.fx_rates import load_fx_rates
from ingestion.sources.schemas import (
    ALLOWED_CURRENCIES,
    DATASET_ORDER,
    SOURCE_SCHEMAS,
)


def test_expected_source_datasets_present() -> None:
    assert DATASET_ORDER == (
        "customers",
        "accounts",
        "transactions",
        "loans",
        "account_snapshots",
    )
    assert set(SOURCE_SCHEMAS) == set(DATASET_ORDER)


def test_schema_columns_and_keys_are_valid() -> None:
    for name, schema in SOURCE_SCHEMAS.items():
        cols = schema.column_names
        assert len(cols) == len(set(cols)), f"Duplicate columns in schema {name}"
        assert len(schema.business_key) >= 1
        for key_col in schema.business_key:
            assert key_col in cols, f"Business key {key_col} missing from {name}"
        for fk_col, target in schema.foreign_keys.items():
            assert fk_col in cols, f"FK column {fk_col} missing from {name}"
            parent_table, parent_col = target.split(".")
            assert parent_table in SOURCE_SCHEMAS
            assert parent_col in SOURCE_SCHEMAS[parent_table].column_names


def test_fx_rates_cover_all_allowed_currencies() -> None:
    fx_rates = load_fx_rates()
    assert set(ALLOWED_CURRENCIES) == set(fx_rates)
    assert fx_rates["USD"].usd_rate == 1
    assert all(entry.usd_rate > 0 for entry in fx_rates.values())
    assert all(entry.rate_version == "STATIC_2025_V1" for entry in fx_rates.values())
    assert all("not real-time" in entry.rate_source_note.lower() for entry in fx_rates.values())
