"""Data quality summary, quarantine inspection, and review endpoints."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
import psycopg

from backend.app.db.pool import get_db_conn
from backend.app.repositories.quality_repo import (
    get_quality_issue_detail,
    get_quality_summary,
    list_quality_issues,
    update_quality_issue_status,
)
from backend.app.schemas.data_quality import (
    DataQualitySummaryResponse,
    QualityIssueDetailResponse,
    QualityIssueListResponse,
    QualityIssueUpdateRequest,
)

router = APIRouter(prefix="/api/data-quality", tags=["data-quality"])

SourceFilter = Literal[
    "customers",
    "accounts",
    "transactions",
    "loans",
    "account_snapshots",
    "sec_submissions",
    "sec_companyfacts",
    "fdic_institutions",
    "fdic_financials",
    "cfpb_complaints",
]
OriginFilter = Literal["REAL_PUBLIC", "SYNTHETIC_DEMO"]
SeverityFilter = Literal["ERROR", "WARNING", "INFO"]
ReviewStatusFilter = Literal["OPEN", "REVIEWED", "RESOLVED", "IGNORED"]
IssueSortField = Literal["detected_at", "issue_id", "source_name", "severity", "failed_rule_code", "review_status"]


@router.get("/summary", response_model=DataQualitySummaryResponse)
def data_quality_summary(
    conn: psycopg.Connection = Depends(get_db_conn),
) -> DataQualitySummaryResponse:
    return DataQualitySummaryResponse(**get_quality_summary(conn))


@router.get("/issues", response_model=QualityIssueListResponse)
def data_quality_issues(
    source_name: SourceFilter | None = Query(default=None),
    data_origin: OriginFilter | None = Query(default=None),
    severity: SeverityFilter | None = Query(default=None),
    review_status: ReviewStatusFilter | None = Query(default=None),
    failed_rule_code: str | None = Query(default=None, max_length=64),
    batch_id: str | None = Query(default=None, max_length=64),
    search: str | None = Query(default=None, max_length=120),
    sort_by: IssueSortField = Query(default="detected_at"),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> QualityIssueListResponse:
    data = list_quality_issues(
        conn=conn,
        source_name=source_name,
        data_origin=data_origin,
        severity=severity,
        review_status=review_status,
        failed_rule_code=failed_rule_code,
        batch_id=batch_id,
        search=search,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=page,
        page_size=page_size,
    )
    return QualityIssueListResponse(**data)


@router.get("/issues/{issue_id}", response_model=QualityIssueDetailResponse)
def data_quality_issue_detail(
    issue_id: int,
    conn: psycopg.Connection = Depends(get_db_conn),
) -> QualityIssueDetailResponse:
    issue = get_quality_issue_detail(conn, issue_id)
    if not issue:
        raise HTTPException(status_code=404, detail=f"Quality issue {issue_id} not found.")
    return QualityIssueDetailResponse(**issue)


@router.patch("/issues/{issue_id}", response_model=QualityIssueDetailResponse)
def patch_data_quality_issue(
    issue_id: int,
    payload: QualityIssueUpdateRequest,
    conn: psycopg.Connection = Depends(get_db_conn),
) -> QualityIssueDetailResponse:
    updated = update_quality_issue_status(
        conn=conn,
        issue_id=issue_id,
        review_status=payload.review_status,
        review_note=payload.review_note,
    )
    if not updated:
        raise HTTPException(status_code=404, detail=f"Quality issue {issue_id} not found.")
    return QualityIssueDetailResponse(**updated)
