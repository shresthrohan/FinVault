"""Pydantic schemas for /api/pipelines endpoints."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


class PipelineRunListItem(BaseModel):
    run_id: str
    dag_id: str
    data_origin: str = "SYNTHETIC_DEMO"
    triggered_by: str
    is_incremental: bool
    status: str
    started_at: datetime
    completed_at: datetime | None = None
    duration_seconds: float | None = None
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int = 0
    rows_updated: int = 0
    error_summary: str | None = None


class PipelineTaskDetail(BaseModel):
    task_run_id: int
    task_id: str
    attempt: int
    status: str
    started_at: datetime
    completed_at: datetime | None = None
    duration_seconds: float | None = None
    log_output: str


class PipelineBatchDetail(BaseModel):
    batch_id: str
    source_name: str
    data_origin: str = "SYNTHETIC_DEMO"
    source_filename: str
    source_endpoint: str | None = None
    status: str
    rows_fetched: int = 0
    rows_received: int
    rows_loaded: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0
    duplicate_count: int
    late_arrival_count: int


class PipelineRunDetailResponse(BaseModel):
    run: PipelineRunListItem
    tasks: list[PipelineTaskDetail]
    batches: list[PipelineBatchDetail]


class PipelineLogsResponse(BaseModel):
    run_id: str
    status: str
    tasks: list[PipelineTaskDetail]


class PipelineRunTriggerRequest(BaseModel):
    dataset_profile: Literal["small", "dev", "benchmark"] = Field(default="dev")
    incremental: bool = False
    full_refresh_gold: bool = False
    force: bool = False
    options: dict[str, Any] = Field(default_factory=dict)


class PipelineRunTriggerResponse(BaseModel):
    run_id: str
    dag_id: str
    data_origin: str = "SYNTHETIC_DEMO"
    status: str
    elapsed_seconds: float
    rows_fetched: int = 0
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0
    error_summary: str | None = None
