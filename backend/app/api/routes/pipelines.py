"""Pipeline run inspection and controlled trigger endpoints."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
import psycopg

from backend.app.core.config import BackendSettings, get_backend_settings
from backend.app.db.pool import get_db_conn
from backend.app.repositories.pipelines_repo import get_pipeline_run_detail, list_pipeline_runs
from backend.app.schemas.pipelines import (
    PipelineLogsResponse,
    PipelineRunDetailResponse,
    PipelineRunListItem,
    PipelineRunTriggerRequest,
    PipelineRunTriggerResponse,
)
from backend.app.services.pipeline_service import trigger_controlled_pipeline

router = APIRouter(prefix="/api/pipelines", tags=["pipelines"])

RunStatusFilter = Literal["PENDING", "RUNNING", "SUCCEEDED", "PARTIALLY_SUCCEEDED", "FAILED"]
OriginFilter = Literal["REAL_PUBLIC", "SYNTHETIC_DEMO"]


@router.get("", response_model=list[PipelineRunListItem])
def get_pipelines(
    limit: int = Query(default=25, ge=1, le=100),
    status: RunStatusFilter | None = Query(default=None),
    data_origin: OriginFilter | None = Query(default=None),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> list[PipelineRunListItem]:
    rows = list_pipeline_runs(conn, limit=limit, status=status, data_origin=data_origin)
    return [PipelineRunListItem(**r) for r in rows]


@router.get("/{run_id}", response_model=PipelineRunDetailResponse)
def get_pipeline_detail(
    run_id: str,
    conn: psycopg.Connection = Depends(get_db_conn),
) -> PipelineRunDetailResponse:
    detail = get_pipeline_run_detail(conn, run_id)
    if not detail:
        raise HTTPException(status_code=404, detail=f"Pipeline run '{run_id}' not found.")
    return PipelineRunDetailResponse(**detail)


@router.get("/{run_id}/logs", response_model=PipelineLogsResponse)
def get_pipeline_logs(
    run_id: str,
    conn: psycopg.Connection = Depends(get_db_conn),
) -> PipelineLogsResponse:
    detail = get_pipeline_run_detail(conn, run_id)
    if not detail:
        raise HTTPException(status_code=404, detail=f"Pipeline run '{run_id}' not found.")
    return PipelineLogsResponse(
        run_id=detail["run"]["run_id"],
        status=detail["run"]["status"],
        tasks=detail["tasks"],
    )


@router.post("/{pipeline_id}/run", response_model=PipelineRunTriggerResponse)
def run_pipeline_endpoint(
    pipeline_id: str,
    payload: PipelineRunTriggerRequest,
    settings: BackendSettings = Depends(get_backend_settings),
) -> PipelineRunTriggerResponse:
    summary = trigger_controlled_pipeline(pipeline_id, payload, settings)
    return PipelineRunTriggerResponse(
        run_id=summary.run_id,
        dag_id=summary.dag_id,
        data_origin=summary.data_origin,
        status=summary.status,
        elapsed_seconds=round(summary.elapsed_seconds, 3),
        rows_fetched=summary.rows_fetched,
        rows_received=summary.rows_received,
        rows_accepted=summary.rows_accepted,
        rows_rejected=summary.rows_rejected,
        rows_inserted=summary.rows_inserted,
        rows_updated=summary.rows_updated,
        rows_unchanged=summary.rows_unchanged,
        error_summary=summary.error_summary,
    )
