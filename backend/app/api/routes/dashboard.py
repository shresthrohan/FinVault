"""Dashboard overview endpoint."""

from datetime import date
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
import psycopg

from backend.app.db.pool import get_db_conn
from backend.app.repositories.analytics_repo import get_dashboard_overview
from backend.app.schemas.dashboard import DashboardOverviewResponse

router = APIRouter(prefix="/api/dashboard", tags=["dashboard"])

CurrencyFilter = Literal["USD", "EUR", "GBP", "CAD", "SGD", "AUD"]


@router.get("/overview", response_model=DashboardOverviewResponse)
def dashboard_overview(
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    currency: CurrencyFilter | None = Query(default=None),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> DashboardOverviewResponse:
    if date_from and date_to and date_from > date_to:
        raise HTTPException(status_code=422, detail="date_from must be <= date_to.")
    data = get_dashboard_overview(conn, date_from=date_from, date_to=date_to, currency=currency)
    return DashboardOverviewResponse(**data)
