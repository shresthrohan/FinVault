"""Shared Pydantic schemas (currency context, pagination, errors)."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field


class CurrencyReportingContext(BaseModel):
    """Explicit multi-currency reporting mode and static FX disclosure metadata."""

    reporting_mode: Literal["NATIVE_CURRENCY", "ESTIMATED_USD_STATIC_FX"]
    selected_currency: str | None = None
    volume_unit: str
    volume_label: str
    fx_rate_version: str | None = None
    fx_effective_date: date | None = None
    fx_disclaimer: str | None = None
    fx_excluded_count: int = 0


class PaginationMeta(BaseModel):
    """Server-side pagination metadata."""

    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=100)
    total_items: int = Field(ge=0)
    total_pages: int = Field(ge=0)


class ErrorResponse(BaseModel):
    """Consistent structured API error body."""

    detail: str
    error_code: str = "ERROR"
