"""Data Explorer endpoints (strictly scoped to transactions, customers, accounts, loans)."""

from __future__ import annotations

import csv
from datetime import date
import io
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
import psycopg

from backend.app.db.pool import get_db_conn
from backend.app.repositories.explorer_repo import (
    get_customer_scd2_history,
    query_explorer_accounts,
    query_explorer_cfpb_complaints,
    query_explorer_customers,
    query_explorer_fdic_financials,
    query_explorer_loans,
    query_explorer_sec_filings,
    query_explorer_transactions,
)
from backend.app.schemas.explorer import (
    ExplorerAccountsResponse,
    ExplorerCfpbComplaintsResponse,
    ExplorerCustomerDetailResponse,
    ExplorerCustomersResponse,
    ExplorerFdicFinancialsResponse,
    ExplorerLoansResponse,
    ExplorerSecFilingsResponse,
    ExplorerTransactionsResponse,
)

router = APIRouter(prefix="/api/explorer", tags=["explorer"])

CurrencyFilter = Literal["USD", "EUR", "GBP", "CAD", "SGD", "AUD"]
TxnStatusFilter = Literal["COMPLETED", "FAILED", "PENDING", "REVERSED"]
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
SegmentFilter = Literal["RETAIL", "AFFLUENT", "SMB", "INSTITUTIONAL"]
AccountTypeFilter = Literal["CHECKING", "SAVINGS", "TREASURY", "MERCHANT"]
AccountStatusFilter = Literal["ACTIVE", "FROZEN", "CLOSED"]
LoanStatusFilter = Literal["ACTIVE", "PAID_OFF", "DEFAULTED", "UNDER_REVIEW"]

MAX_CSV_EXPORT_ROWS = 5_000


def _csv_response(rows: list[dict[str, Any]], filename: str) -> StreamingResponse:
    buf = io.StringIO()
    if rows:
        writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/transactions", response_model=ExplorerTransactionsResponse)
def explorer_transactions(
    search: str | None = Query(default=None, max_length=120),
    currency: CurrencyFilter | None = Query(default=None),
    transaction_status: TxnStatusFilter | None = Query(default=None),
    transaction_category: CategoryFilter | None = Query(default=None),
    payment_method: PaymentMethodFilter | None = Query(default=None),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    sort_by: Literal["transaction_timestamp", "amount", "estimated_amount_usd", "transaction_id"] = Query(
        default="transaction_timestamp"
    ),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    if date_from and date_to and date_from > date_to:
        raise HTTPException(status_code=422, detail="date_from must be <= date_to.")

    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_transactions(
        conn=conn,
        search=search,
        currency=currency,
        transaction_status=transaction_status,
        transaction_category=transaction_category,
        payment_method=payment_method,
        date_from=date_from,
        date_to=date_to,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], "finvault_transactions.csv")
    return ExplorerTransactionsResponse(**data)


@router.get("/customers", response_model=ExplorerCustomersResponse)
def explorer_customers(
    search: str | None = Query(default=None, max_length=120),
    customer_segment: SegmentFilter | None = Query(default=None),
    location: str | None = Query(default=None, max_length=80),
    include_history: bool = Query(default=False),
    sort_by: Literal["customer_id", "customer_name", "customer_creation_date", "effective_from"] = Query(
        default="customer_id"
    ),
    sort_dir: Literal["asc", "desc"] = Query(default="asc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_customers(
        conn=conn,
        search=search,
        customer_segment=customer_segment,
        location=location,
        include_history=include_history,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], "finvault_customers.csv")
    return ExplorerCustomersResponse(**data)


@router.get("/customers/{customer_id}", response_model=ExplorerCustomerDetailResponse)
def explorer_customer_detail(
    customer_id: str,
    conn: psycopg.Connection = Depends(get_db_conn),
) -> ExplorerCustomerDetailResponse:
    detail = get_customer_scd2_history(conn, customer_id)
    if not detail:
        raise HTTPException(status_code=404, detail=f"Customer '{customer_id}' not found.")
    return ExplorerCustomerDetailResponse(**detail)


@router.get("/accounts", response_model=ExplorerAccountsResponse)
def explorer_accounts(
    search: str | None = Query(default=None, max_length=120),
    account_type: AccountTypeFilter | None = Query(default=None),
    account_status: AccountStatusFilter | None = Query(default=None),
    currency: CurrencyFilter | None = Query(default=None),
    sort_by: Literal["account_id", "opening_date", "account_type", "account_status"] = Query(
        default="account_id"
    ),
    sort_dir: Literal["asc", "desc"] = Query(default="asc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_accounts(
        conn=conn,
        search=search,
        account_type=account_type,
        account_status=account_status,
        currency=currency,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], "finvault_accounts.csv")
    return ExplorerAccountsResponse(**data)


@router.get("/loans", response_model=ExplorerLoansResponse)
def explorer_loans(
    search: str | None = Query(default=None, max_length=120),
    loan_status: LoanStatusFilter | None = Query(default=None),
    sort_by: Literal["loan_id", "principal_amount", "outstanding_amount", "disbursement_date", "interest_rate"] = Query(
        default="disbursement_date"
    ),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_loans(
        conn=conn,
        search=search,
        loan_status=loan_status,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], "finvault_loans.csv")
    return ExplorerLoansResponse(**data)


@router.get("/sec-filings", response_model=ExplorerSecFilingsResponse)
def explorer_sec_filings(
    view_mode: Literal["canonical", "observations"] = Query(default="canonical"),
    search: str | None = Query(default=None, max_length=120),
    cik: str | None = Query(default=None, max_length=16),
    concept: str | None = Query(default=None, max_length=128),
    form: Literal["10-K", "10-Q", "10-K/A", "10-Q/A", "8-K"] | None = Query(default=None),
    sort_by: Literal["end_date", "filed_date", "val_usd", "concept", "cik"] = Query(default="end_date"),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_sec_filings(
        conn=conn,
        view_mode=view_mode,
        search=search,
        cik=cik,
        concept=concept,
        form=form,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], f"finvault_sec_{view_mode}.csv")
    return ExplorerSecFilingsResponse(**data)


@router.get("/fdic-financials", response_model=ExplorerFdicFinancialsResponse)
def explorer_fdic_financials(
    search: str | None = Query(default=None, max_length=120),
    cert: int | None = Query(default=None, ge=1),
    state_code: str | None = Query(default=None, max_length=4),
    bank_class: str | None = Query(default=None, max_length=16),
    repdte_from: date | None = Query(default=None),
    repdte_to: date | None = Query(default=None),
    sort_by: Literal["repdte", "asset_thousands", "dep_thousands", "netinc_ytd_thousands", "cert"] = Query(
        default="repdte"
    ),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    if repdte_from and repdte_to and repdte_from > repdte_to:
        raise HTTPException(status_code=422, detail="repdte_from must be <= repdte_to.")
    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_fdic_financials(
        conn=conn,
        search=search,
        cert=cert,
        state_code=state_code,
        bank_class=bank_class,
        repdte_from=repdte_from,
        repdte_to=repdte_to,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], "finvault_fdic_financials.csv")
    return ExplorerFdicFinancialsResponse(**data)


@router.get("/cfpb-complaints", response_model=ExplorerCfpbComplaintsResponse)
def explorer_cfpb_complaints(
    search: str | None = Query(default=None, max_length=120),
    company: str | None = Query(default=None, max_length=120),
    product: str | None = Query(default=None, max_length=120),
    state: str | None = Query(default=None, max_length=16),
    timely: Literal["Yes", "No"] | None = Query(default=None),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    sort_by: Literal["date_received", "received_date", "company_name", "product", "complaint_id"] = Query(
        default="date_received"
    ),
    sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    export: Literal["json", "csv"] = Query(default="json"),
    conn: psycopg.Connection = Depends(get_db_conn),
):
    if date_from and date_to and date_from > date_to:
        raise HTTPException(status_code=422, detail="date_from must be <= date_to.")
    effective_page = 1 if export == "csv" else page
    effective_size = MAX_CSV_EXPORT_ROWS if export == "csv" else page_size
    data = query_explorer_cfpb_complaints(
        conn=conn,
        search=search,
        company=company,
        product=product,
        state=state,
        timely=timely,
        date_from=date_from,
        date_to=date_to,
        sort_by=sort_by,
        sort_dir=sort_dir,
        page=effective_page,
        page_size=effective_size,
    )
    if export == "csv":
        return _csv_response(data["items"], "finvault_cfpb_complaints.csv")
    return ExplorerCfpbComplaintsResponse(**data)

