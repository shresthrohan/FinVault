"""Pydantic schemas for GET /api/dashboard/overview."""

from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, Field

from backend.app.schemas.common import CurrencyReportingContext


class OverviewKpis(BaseModel):
    completed_transaction_volume: Decimal
    transaction_count: int
    completed_count: int
    failed_count: int
    pending_count: int
    reversed_count: int
    eligible_settlement_count: int
    active_customers: int
    success_rate: float
    failure_rate: float
    rate_denominator_definition: str
    active_customer_definition: str


class DailyTrendPoint(BaseModel):
    date: date
    transaction_count: int
    completed_count: int
    failed_count: int
    completed_volume: Decimal
    fx_excluded_count: int = 0


class CategoryBreakdownPoint(BaseModel):
    transaction_category: str
    transaction_count: int
    completed_volume: Decimal


class CurrencyNativeBreakdown(BaseModel):
    currency: str
    completed_count: int
    completed_volume_native: Decimal
    applied_fx_rate: Decimal | None = None
    estimated_volume_usd: Decimal | None = None


class OverviewPipelineSummary(BaseModel):
    run_id: str
    dag_id: str
    data_origin: str = "SYNTHETIC_DEMO"
    status: str
    started_at: datetime
    duration_seconds: float | None = None
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int = 0
    rows_updated: int = 0


class OverviewBatchStatus(BaseModel):
    batch_id: str
    source_name: str
    data_origin: str = "SYNTHETIC_DEMO"
    status: str
    rows_fetched: int = 0
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int = 0
    rows_updated: int = 0
    completed_at: datetime | None = None


class SourceRegistryStatus(BaseModel):
    source_name: str
    display_name: str
    provider: str
    data_origin: str
    source_type: str
    refresh_cadence: str
    license_summary: str
    bronze_table: str
    silver_table: str
    gold_model: str
    explorer_supported: bool
    last_successful_batch_id: str | None = None
    last_successful_ingested_at: datetime | None = None
    silver_row_count: int = 0
    gold_row_count: int = 0


class OverviewQualitySummary(BaseModel):
    total_rows_checked: int
    total_rows_accepted: int
    total_rows_rejected: int
    open_issue_count: int
    quality_score_pct: float
    quality_score_formula: str


class DashboardOverviewResponse(BaseModel):
    date_from: date | None = None
    date_to: date | None = None
    currency_context: CurrencyReportingContext
    kpis: OverviewKpis
    daily_trend: list[DailyTrendPoint]
    category_distribution: list[CategoryBreakdownPoint]
    currency_breakdown: list[CurrencyNativeBreakdown]
    recent_pipeline_runs: list[OverviewPipelineSummary]
    latest_batches: list[OverviewBatchStatus]
    sources_status: list[SourceRegistryStatus] = Field(default_factory=list)
    quality_summary: OverviewQualitySummary
