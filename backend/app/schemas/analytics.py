"""Pydantic schemas for /api/analytics/* endpoints."""

from datetime import date
from decimal import Decimal

from pydantic import BaseModel, Field

from backend.app.schemas.common import CurrencyReportingContext


class TransactionAnalyticsRow(BaseModel):
    period: date
    transaction_count: int
    completed_count: int
    failed_count: int
    pending_count: int
    reversed_count: int
    eligible_settlement_count: int
    success_rate: float
    failure_rate: float
    completed_volume: Decimal
    avg_completed_value: Decimal
    fx_excluded_count: int = 0


class TransactionAnalyticsResponse(BaseModel):
    granularity: str
    currency_context: CurrencyReportingContext
    summary_volume: Decimal
    summary_transaction_count: int
    summary_avg_value: Decimal
    summary_success_rate: float
    summary_failure_rate: float
    rate_denominator_definition: str
    series: list[TransactionAnalyticsRow]


class CustomerSegmentMetric(BaseModel):
    customer_segment: str
    total_customers: int
    active_customers: int
    avg_completed_value: Decimal
    completed_volume: Decimal
    txns_per_active_customer: float


class CustomerAnalyticsResponse(BaseModel):
    currency_context: CurrencyReportingContext
    total_customers: int
    active_customers: int
    new_customers: int
    avg_txns_per_active_customer: float
    active_customer_definition: str
    segments: list[CustomerSegmentMetric]


class PaymentPerformanceItem(BaseModel):
    payment_method: str
    total_transactions: int
    completed_count: int
    failed_count: int
    eligible_settlement_count: int
    failure_rate: float
    completed_volume: Decimal
    fx_excluded_count: int = 0


class PaymentAnalyticsResponse(BaseModel):
    currency_context: CurrencyReportingContext
    rate_denominator_definition: str
    methods: list[PaymentPerformanceItem]


class LoanStatusBreakdown(BaseModel):
    loan_status: str
    loan_count: int
    total_principal: Decimal
    total_outstanding: Decimal
    avg_principal: Decimal
    avg_interest_rate: Decimal


class LoanSegmentBreakdown(BaseModel):
    customer_segment: str
    loan_count: int
    total_principal: Decimal
    total_outstanding: Decimal


class LoanAnalyticsResponse(BaseModel):
    total_loans: int
    total_disbursed_principal: Decimal
    total_outstanding_amount: Decimal
    avg_principal_amount: Decimal
    by_status: list[LoanStatusBreakdown]
    by_segment: list[LoanSegmentBreakdown]


# ---------------------------------------------------------------------------
# Stage 6: Public Financial Data Analytics Schemas (SEC EDGAR, FDIC, CFPB)
# ---------------------------------------------------------------------------


class SecCompanySummaryRow(BaseModel):
    cik: str
    entity_name: str
    primary_ticker: str | None = None
    primary_exchange: str | None = None
    sector_classification: str
    is_bank_or_financial: bool
    period_type: str
    period_end_date: date
    revenue_usd: Decimal | None = None
    revenue_concept: str | None = None
    operating_income_usd: Decimal | None = None
    noninterest_expense_usd: Decimal | None = None
    net_income_usd: Decimal | None = None
    total_assets_usd: Decimal | None = None
    total_liabilities_usd: Decimal | None = None
    liabilities_and_equity_usd: Decimal | None = None
    stockholders_equity_usd: Decimal | None = None
    operating_cash_flow_usd: Decimal | None = None
    latest_accn: str | None = None
    latest_filed_date: date | None = None
    latest_form: str | None = None
    has_restatement_or_comparative: bool = False
    data_origin: str = "REAL_PUBLIC"


class FdicQuarterlySummaryRow(BaseModel):
    repdte: date
    rep_year: int
    rep_quarter: int
    reporting_institutions_count: int
    total_assets_thousands: int
    total_assets_usd: Decimal
    total_deposits_thousands: int | None = None
    total_deposits_usd: Decimal | None = None
    total_bank_equity_eq_thousands: int | None = None
    total_bank_equity_eq_usd: Decimal | None = None
    total_equity_eqtot_thousands: int | None = None
    total_equity_eqtot_usd: Decimal | None = None
    total_netinc_ytd_thousands: int | None = None
    total_netinc_ytd_usd: Decimal | None = None
    total_netinc_qtr_thousands: int | None = None
    total_netinc_qtr_usd: Decimal | None = None
    institutions_with_derived_qtr_income: int = 0
    avg_roa_pct: Decimal | None = None
    avg_roe_pct: Decimal | None = None
    avg_nim_pct: Decimal | None = None
    avg_cet1_ratio_pct: Decimal | None = None
    data_origin: str = "REAL_PUBLIC"


class FdicTopBankRow(BaseModel):
    cert: int
    institution_name: str
    city: str | None = None
    state_code: str | None = None
    repdte: date
    asset_thousands: int
    asset_usd: Decimal
    dep_thousands: int | None = None
    dep_usd: Decimal | None = None
    eq_thousands: int | None = None
    eq_usd: Decimal | None = None
    eqtot_thousands: int | None = None
    eqtot_usd: Decimal | None = None
    netinc_ytd_thousands: int | None = None
    netinc_ytd_usd: Decimal | None = None
    netinc_qtr_thousands: int | None = None
    netinc_qtr_usd: Decimal | None = None
    roa_pct: Decimal | None = None
    cet1_ratio_pct: Decimal | None = None
    data_origin: str = "REAL_PUBLIC"


class CfpbMonthlyTrendPoint(BaseModel):
    complaint_month: date
    total_complaints: int
    timely_response_count: int
    monetary_relief_count: int
    in_progress_count: int
    timely_response_rate_pct: float


class CfpbTopCategoryPoint(BaseModel):
    label: str
    total_complaints: int
    timely_response_rate_pct: float


class PublicFinancialOverviewResponse(BaseModel):
    data_origin: str = "REAL_PUBLIC"
    sec_companies_count: int = 0
    sec_observations_count: int = 0
    sec_canonical_facts_count: int = 0
    fdic_institutions_count: int = 0
    fdic_financials_count: int = 0
    cfpb_complaints_count: int = 0
    cfpb_timely_rate_pct: float = 0.0
    sec_latest_annual_filings: list[SecCompanySummaryRow] = Field(default_factory=list)
    fdic_quarterly_series: list[FdicQuarterlySummaryRow] = Field(default_factory=list)
    fdic_top_institutions: list[FdicTopBankRow] = Field(default_factory=list)
    cfpb_monthly_trends: list[CfpbMonthlyTrendPoint] = Field(default_factory=list)
    cfpb_top_products: list[CfpbTopCategoryPoint] = Field(default_factory=list)
    cfpb_top_companies: list[CfpbTopCategoryPoint] = Field(default_factory=list)
