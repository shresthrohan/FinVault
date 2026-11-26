"""Pydantic schemas for GET /api/warehouse/schema."""

from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel


class WarehouseColumnInfo(BaseModel):
    name: str
    logical_type: str
    required: bool
    description: str


class WarehouseDatasetMetadata(BaseModel):
    dataset_name: str
    display_name: str = ""
    provider: str = ""
    data_origin: str = "SYNTHETIC_DEMO"
    source_type: str = "SYNTHETIC_CSV"
    refresh_cadence: str = ""
    license_summary: str = ""
    last_successful_batch_id: str | None = None
    last_successful_ingested_at: datetime | None = None
    bronze_table: str
    silver_table: str
    gold_model: str
    grain: str
    business_key: list[str]
    explorer_supported: bool
    row_counts: dict[str, int]
    columns: list[WarehouseColumnInfo]


class FxRateMetadataRow(BaseModel):
    currency: str
    usd_rate: Decimal
    rate_version: str
    effective_date: date
    rate_source_note: str


class WarehouseSchemaResponse(BaseModel):
    medallion_schemas: list[str]
    datasets: list[WarehouseDatasetMetadata]
    fx_rates: list[FxRateMetadataRow]
