"""Integration tests verifying local PostgreSQL connectivity and medallion schemas."""

from ingestion.db import MEDALLION_SCHEMAS, check_connection, list_warehouse_schemas


def test_postgres_accepts_connection() -> None:
    assert check_connection() is True


def test_medallion_schemas_exist() -> None:
    present = list_warehouse_schemas()
    assert present == sorted(MEDALLION_SCHEMAS)
