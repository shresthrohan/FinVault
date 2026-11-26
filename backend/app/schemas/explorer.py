"""Pydantic schemas for /api/explorer/* endpoints (4 synthetic demo datasets + 3 real public datasets)."""

from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel

from backend.app.schemas.common import PaginationMeta


class ExplorerTransactionItem(BaseModel):
    transaction_id: str
    customer_id: str
    account_id: str
    transaction_timestamp: datetime
    amount: Decimal
    currency: str
    applied_fx_rate: Decimal | None = None
    fx_rate_version: str | None = None
    estimated_amount_usd: Decimal | None = None
    transaction_category: str
    payment_method: str
    transaction_status: str
    merchant_ref: str | None = None
    is_late_arrival: bool
    batch_id: str
    data_origin: str = "SYNTHETIC_DEMO"


class ExplorerTransactionsResponse(BaseModel):
    items: list[ExplorerTransactionItem]
    pagination: PaginationMeta


class ExplorerCustomerItem(BaseModel):
    customer_key: str
    customer_id: str
    customer_name: str
    email: str | None = None
    location: str
    customer_segment: str
    customer_creation_date: date
    effective_from: datetime
    effective_to: datetime | None = None
    is_current: bool
    version_number: int
    data_origin: str = "SYNTHETIC_DEMO"


class ExplorerCustomersResponse(BaseModel):
    items: list[ExplorerCustomerItem]
    pagination: PaginationMeta


class ExplorerCustomerDetailResponse(BaseModel):
    current: ExplorerCustomerItem
    history: list[ExplorerCustomerItem]


class ExplorerAccountItem(BaseModel):
    account_id: str
    customer_id: str
    account_type: str
    account_status: str
    opening_date: date
    currency: str
    batch_id: str
    data_origin: str = "SYNTHETIC_DEMO"


class ExplorerAccountsResponse(BaseModel):
    items: list[ExplorerAccountItem]
    pagination: PaginationMeta


class ExplorerLoanItem(BaseModel):
    loan_id: str
    customer_id: str
    principal_amount: Decimal
    outstanding_amount: Decimal
    interest_rate: Decimal
    loan_status: str
    disbursement_date: date
    maturity_date: date | None = None
    batch_id: str
    data_origin: str = "SYNTHETIC_DEMO"


class ExplorerLoansResponse(BaseModel):
    items: list[ExplorerLoanItem]
    pagination: PaginationMeta


# ---------------------------------------------------------------------------
# Stage 6: Public Financial Data Explorer Schemas (SEC EDGAR, FDIC, CFPB)
# ---------------------------------------------------------------------------


class ExplorerSecFilingItem(BaseModel):
    observation_key: str
    cik: str
    entity_name: str
    primary_ticker: str | None = None
    taxonomy: str
    concept: str
    concept_label: str | None = None
    unit: str
    is_instant: bool
    start_date: date | None = None
    period_start_date_key: date
    end_date: date
    period_days: int | None = None
    val_usd: Decimal
    accn: str
    filed_date: date
    form: str
    fy: int | None = None
    fp: str | None = None
    frame: str | None = None
    is_canonical: bool = False
    observation_version_count: int = 1
    has_restatement_or_comparative: bool = False
    batch_id: str
    data_origin: str = "REAL_PUBLIC"


class ExplorerSecFilingsResponse(BaseModel):
    view_mode: str = "canonical"
    items: list[ExplorerSecFilingItem]
    pagination: PaginationMeta


class ExplorerFdicFinancialItem(BaseModel):
    financial_key: str
    cert: int
    rssdid: int | None = None
    institution_name: str
    city: str | None = None
    state_code: str | None = None
    is_active: bool
    bank_class: str | None = None
    repdte: date
    rep_year: int
    rep_quarter: int
    asset_thousands: int
    asset_usd: Decimal
    dep_thousands: int | None = None
    dep_usd: Decimal | None = None
    liab_thousands: int | None = None
    liab_usd: Decimal | None = None
    eq_thousands: int | None = None
    eq_usd: Decimal | None = None
    eqtot_thousands: int | None = None
    eqtot_usd: Decimal | None = None
    lnlsnet_thousands: int | None = None
    lnlsnet_usd: Decimal | None = None
    netinc_ytd_thousands: int | None = None
    netinc_ytd_usd: Decimal | None = None
    netinc_qtr_thousands: int | None = None
    netinc_qtr_usd: Decimal | None = None
    intinc_ytd_thousands: int | None = None
    intinc_qtr_thousands: int | None = None
    eintexp_ytd_thousands: int | None = None
    eintexp_qtr_thousands: int | None = None
    roa_pct: Decimal | None = None
    roe_pct: Decimal | None = None
    nim_pct: Decimal | None = None
    cet1_ratio_pct: Decimal | None = None
    tier1_leverage_ratio_pct: Decimal | None = None
    full_time_employees: int | None = None
    domestic_offices: int | None = None
    batch_id: str
    data_origin: str = "REAL_PUBLIC"


class ExplorerFdicFinancialsResponse(BaseModel):
    items: list[ExplorerFdicFinancialItem]
    pagination: PaginationMeta


class ExplorerCfpbComplaintItem(BaseModel):
    complaint_id: str
    date_received: datetime
    received_date: date
    date_sent_to_company: datetime | None = None
    days_to_send_to_company: int | None = None
    company_name: str
    product: str
    sub_product: str | None = None
    issue: str
    sub_issue: str | None = None
    state: str | None = None
    zip_code: str | None = None
    tags: str | None = None
    submitted_via: str | None = None
    company_response: str | None = None
    company_public_response: str | None = None
    timely: str | None = None
    is_timely: bool | None = None
    consumer_consent_provided: str | None = None
    consumer_disputed: str | None = None
    has_narrative: bool = False
    is_closed: bool = False
    is_monetary_relief: bool = False
    is_in_progress: bool = False
    is_late_arrival: bool = False
    batch_id: str
    data_origin: str = "REAL_PUBLIC"


class ExplorerCfpbComplaintsResponse(BaseModel):
    items: list[ExplorerCfpbComplaintItem]
    pagination: PaginationMeta
