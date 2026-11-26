"""Pydantic schemas for /api/data-quality endpoints."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from backend.app.schemas.common import PaginationMeta


class QualityCategoryCount(BaseModel):
    key: str
    count: int


class DataQualitySummaryResponse(BaseModel):
    total_rows_checked: int
    total_rows_accepted: int
    total_rows_rejected: int
    total_duplicates: int
    total_null_failures: int
    total_format_failures: int
    total_domain_or_range_failures: int
    total_referential_failures: int
    total_late_arrivals: int
    quality_score_pct: float
    quality_score_formula: str
    by_severity: list[QualityCategoryCount]
    by_dimension: list[QualityCategoryCount]
    by_source: list[QualityCategoryCount]
    by_review_status: list[QualityCategoryCount]
    by_origin: list[QualityCategoryCount] = Field(default_factory=list)


class QualityIssueListItem(BaseModel):
    issue_id: int
    batch_id: str
    source_name: str
    data_origin: str = "SYNTHETIC_DEMO"
    source_row_number: int
    source_record_id: str | None = None
    failed_rule_code: str
    failed_rule_name: str
    quality_dimension: str
    explanation: str
    severity: str
    detected_at: datetime
    review_status: str


class QualityIssueDetailResponse(QualityIssueListItem):
    raw_record: dict[str, Any]
    reviewed_at: datetime | None = None
    review_note: str | None = None


class QualityIssueListResponse(BaseModel):
    items: list[QualityIssueListItem]
    pagination: PaginationMeta


class QualityIssueUpdateRequest(BaseModel):
    review_status: Literal["OPEN", "REVIEWED", "RESOLVED", "IGNORED"]
    review_note: str | None = Field(default=None, max_length=500)
