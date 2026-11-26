"""Analytical KPI endpoints."""

from datetime import date
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
import psycopg

from backend.app.db.pool import get_db_conn
from backend.app.repositories.analytics_repo import (
    get_customer_analytics,
    get_loan_analytics,
    get_payment_analytics,
    get_public_financial_overview,
    get_transaction_analytics,
)
from backend.app.schemas.analytics import (
    CustomerAnalyticsResponse,
    LoanAnalyticsResponse,
    PaymentAnalyticsResponse,
    PublicFinancialOverviewResponse,
    TransactionAnalyticsResponse,
)

router = APIRouter(prefix="/api/analytics", tags=["analytics"])

CurrencyFilter = Literal["USD", "EUR", "GBP", "CAD", "SGD", "AUD"]
CategoryFilter = Literal[
    "PAYROLL",
    "TRANSFER",
    "MERCHANT_PAYMENT",
    "UTILITIES",
    "SUBSCRIPTION",
    "LOAN_DISBURSEMENT",
    "LOAN_REPAYMENT",
    "FEE",
]
PaymentMethodFilter = Literal["ACH", "WIRE", "CARD", "INSTANT_TRANSFER", "DIRECT_DEBIT"]
TxnStatusFilter = Literal["COMPLETED", "FAILED", "PENDING", "REVERSED"]
LoanStatusFilter = Literal["ACTIVE", "PAID_OFF", "DEFAULTED", "UNDER_REVIEW"]


def _validate_dates(date_from: date | None, date_to: date | None) -> None:
    if date_from and date_to and date_from > date_to:
        raise HTTPException(status_code=422, detail="date_from must be <= date_to.")


@router.get("/transactions", response_model=TransactionAnalyticsResponse)
def analytics_transactions(
    granularity: Literal["day", "week", "month"] = Query(default="day"),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    currency: CurrencyFilter | None = Query(default=None),
    category: CategoryFilter | None = Query(default=None),
    payment_method: PaymentMethodFilter | None = Query(default=None),
    status: TxnStatusFilter | None = Query(default=None),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> TransactionAnalyticsResponse:
    _validate_dates(date_from, date_to)
    data = get_transaction_analytics(
        conn,
        granularity=granularity,
        date_from=date_from,
        date_to=date_to,
        currency=currency,
        category=category,
        payment_method=payment_method,
        status=status,
    )
    return TransactionAnalyticsResponse(**data)


@router.get("/customers", response_model=CustomerAnalyticsResponse)
def analytics_customers(
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    currency: CurrencyFilter | None = Query(default=None),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> CustomerAnalyticsResponse:
    _validate_dates(date_from, date_to)
    data = get_customer_analytics(conn, date_from=date_from, date_to=date_to, currency=currency)
    return CustomerAnalyticsResponse(**data)


@router.get("/payments", response_model=PaymentAnalyticsResponse)
def analytics_payments(
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    currency: CurrencyFilter | None = Query(default=None),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> PaymentAnalyticsResponse:
    _validate_dates(date_from, date_to)
    data = get_payment_analytics(conn, date_from=date_from, date_to=date_to, currency=currency)
    return PaymentAnalyticsResponse(**data)


@router.get("/loans", response_model=LoanAnalyticsResponse)
def analytics_loans(
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    loan_status: LoanStatusFilter | None = Query(default=None),
    conn: psycopg.Connection = Depends(get_db_conn),
) -> LoanAnalyticsResponse:
    _validate_dates(date_from, date_to)
    data = get_loan_analytics(conn, date_from=date_from, date_to=date_to, loan_status=loan_status)
    return LoanAnalyticsResponse(**data)


@router.get("/public-overview", response_model=PublicFinancialOverviewResponse)
def analytics_public_overview(
    conn: psycopg.Connection = Depends(get_db_conn),
) -> PublicFinancialOverviewResponse:
    return PublicFinancialOverviewResponse(**get_public_financial_overview(conn))

