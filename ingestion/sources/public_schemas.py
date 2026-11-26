"""Typed dataset contracts and Medallion metadata for public financial API sources.

Keeps `ingestion/sources/schemas.py` (`DATASET_ORDER`, `SOURCE_SCHEMAS`) untouched
so all synthetic CSV contracts and tests remain strictly isolated.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from ingestion.sources.schemas import ColumnSpec

DataOrigin = Literal["REAL_PUBLIC", "SYNTHETIC_DEMO"]
SourceType = Literal["CSV", "PUBLIC_API"]


@dataclass(frozen=True)
class PublicDatasetSchema:
    """Dataset-level contract for a keyless public financial API source."""

    name: str
    display_name: str
    provider: str
    data_origin: DataOrigin
    source_type: SourceType
    refresh_cadence: str
    license_summary: str
    bronze_table: str
    silver_table: str
    gold_model: str
    grain: str
    explorer_supported: bool
    watermark_column: str
    default_lookback_days: int
    business_key: tuple[str, ...]
    silver_conflict_columns: tuple[str, ...]
    silver_columns: tuple[str, ...]
    bronze_columns: tuple[ColumnSpec, ...]
    description: str = ""

    @property
    def columns(self) -> tuple[ColumnSpec, ...]:
        """Compatibility alias matching DatasetSchema.columns."""
        return self.bronze_columns

    @property
    def column_names(self) -> tuple[str, ...]:
        """Ordered tuple of Bronze raw column names."""
        return tuple(col.name for col in self.bronze_columns)

    @property
    def required_columns(self) -> tuple[str, ...]:
        """Tuple of Bronze columns marked required."""
        return tuple(col.name for col in self.bronze_columns if col.required)


SEC_SUBMISSIONS_SCHEMA = PublicDatasetSchema(
    name="sec_submissions",
    display_name="SEC EDGAR Company Submissions",
    provider="U.S. Securities and Exchange Commission (EDGAR)",
    data_origin="REAL_PUBLIC",
    source_type="PUBLIC_API",
    refresh_cadence="Near real-time on EDGAR filing acceptance",
    license_summary="U.S. Government Public Domain (17 U.S.C. 105; SEC Fair Access)",
    bronze_table="bronze.sec_submissions",
    silver_table="silver.sec_companies",
    gold_model="gold.dim_sec_company",
    grain="One row per SEC registrant (10-digit zero-padded CIK)",
    explorer_supported=False,
    watermark_column="latest_filing_date",
    default_lookback_days=7,
    business_key=("cik",),
    silver_conflict_columns=("cik",),
    silver_columns=(
        "cik",
        "entity_name",
        "primary_ticker",
        "tickers",
        "primary_exchange",
        "exchanges",
        "entity_type",
        "sic",
        "sic_description",
        "is_bank_or_financial",
        "fiscal_year_end",
        "state_of_incorporation",
        "filer_category",
        "latest_filing_date",
        "latest_accession_number",
        "record_hash",
        "batch_id",
        "bronze_row_id",
    ),
    description="SEC EDGAR issuer metadata and filing recency from data.sec.gov/submissions.",
    bronze_columns=(
        ColumnSpec("cik", "string", required=True, pattern=r"^\d{10}$", description="10-digit zero-padded SEC CIK."),
        ColumnSpec("entity_name", "string", required=True, description="Registered SEC entity name."),
        ColumnSpec("entity_type", "string", required=False, description="SEC entityType classification."),
        ColumnSpec("sic", "string", required=False, description="Standard Industrial Classification code."),
        ColumnSpec("sic_description", "string", required=False, description="SIC industry description."),
        ColumnSpec("tickers_json", "string", required=False, description="JSON-encoded list of exchange tickers."),
        ColumnSpec("exchanges_json", "string", required=False, description="JSON-encoded list of listing exchanges."),
        ColumnSpec("fiscal_year_end", "string", required=False, description="Fiscal year-end MMDD string."),
        ColumnSpec("state_of_incorporation", "string", required=False, description="State or jurisdiction code."),
        ColumnSpec("filer_category", "string", required=False, description="SEC filer category (e.g. Large accelerated filer)."),
        ColumnSpec("latest_filing_date", "date", required=False, description="Most recent periodic XBRL filing date."),
        ColumnSpec("latest_accession_number", "string", required=False, description="Most recent periodic XBRL accession number."),
    ),
)

SEC_COMPANYFACTS_SCHEMA = PublicDatasetSchema(
    name="sec_companyfacts",
    display_name="SEC EDGAR XBRL Company Facts",
    provider="U.S. Securities and Exchange Commission (EDGAR)",
    data_origin="REAL_PUBLIC",
    source_type="PUBLIC_API",
    refresh_cadence="Quarterly / Annual 10-Q & 10-K filings (near real-time EDGAR feed)",
    license_summary="U.S. Government Public Domain (17 U.S.C. 105; SEC Fair Access)",
    bronze_table="bronze.sec_companyfacts",
    silver_table="silver.sec_company_facts",
    gold_model="gold.fact_sec_filing_observations",
    grain="One row per XBRL concept period observation per filing accession (cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)",
    explorer_supported=True,
    watermark_column="filed_date",
    default_lookback_days=7,
    business_key=("cik", "taxonomy", "concept", "unit", "start_date", "end_date", "accn"),
    silver_conflict_columns=(
        "cik",
        "taxonomy",
        "concept",
        "unit",
        "period_start_date_key",
        "end_date",
        "accn",
    ),
    silver_columns=(
        "fact_id",
        "cik",
        "taxonomy",
        "concept",
        "concept_label",
        "unit",
        "is_instant",
        "start_date",
        "period_start_date_key",
        "end_date",
        "period_days",
        "val_usd",
        "accn",
        "fy",
        "fp",
        "form",
        "filed_date",
        "frame",
        "record_hash",
        "batch_id",
        "bronze_row_id",
    ),
    description="Curated us-gaap USD financial statement XBRL facts from data.sec.gov/api/xbrl/companyfacts.",
    bronze_columns=(
        ColumnSpec("cik", "string", required=True, pattern=r"^\d{10}$", description="10-digit zero-padded SEC CIK."),
        ColumnSpec("entity_name", "string", required=True, description="Entity name from companyfacts root."),
        ColumnSpec("taxonomy", "string", required=True, description="XBRL taxonomy (e.g. us-gaap)."),
        ColumnSpec("concept", "string", required=True, description="XBRL concept tag name."),
        ColumnSpec("concept_label", "string", required=False, description="Human-readable XBRL concept label."),
        ColumnSpec("unit", "string", required=True, description="Reported unit (USD)."),
        ColumnSpec("start_date", "date", required=False, description="Period start date (absent on instant balance-sheet facts)."),
        ColumnSpec("end_date", "date", required=True, description="Period end or instant balance-sheet date (YYYY-MM-DD)."),
        ColumnSpec("val", "decimal", required=True, description="Reported USD numeric value."),
        ColumnSpec("accn", "string", required=True, pattern=r"^\d{10}-\d{2}-\d{6}$", description="SEC 20-char accession number."),
        ColumnSpec("fy", "integer", required=False, description="Filing focus fiscal year."),
        ColumnSpec("fp", "string", required=False, description="Fiscal period indicator (FY, Q1..Q4)."),
        ColumnSpec("form", "string", required=True, description="SEC form type (10-K, 10-Q, 10-K/A, 10-Q/A)."),
        ColumnSpec("filed", "date", required=True, description="EDGAR filing date (YYYY-MM-DD)."),
        ColumnSpec("frame", "string", required=False, description="Optional SEC calendar frame tag (e.g. CY2025Q3)."),
    ),
)

FDIC_INSTITUTIONS_SCHEMA = PublicDatasetSchema(
    name="fdic_institutions",
    display_name="FDIC Insured Institutions Directory",
    provider="Federal Deposit Insurance Corporation (BankFind Suite)",
    data_origin="REAL_PUBLIC",
    source_type="PUBLIC_API",
    refresh_cadence="Weekly / near-daily charter & status updates",
    license_summary="U.S. Government Public Domain (17 U.S.C. 105; FDIC Open Data)",
    bronze_table="bronze.fdic_institutions",
    silver_table="silver.fdic_institutions",
    gold_model="gold.dim_fdic_institution",
    grain="One row per FDIC-insured institution certificate (CERT)",
    explorer_supported=False,
    watermark_column="source_updated_date",
    default_lookback_days=14,
    business_key=("cert",),
    silver_conflict_columns=("cert",),
    silver_columns=(
        "cert",
        "fed_rssd",
        "institution_name",
        "city",
        "state_code",
        "state_name",
        "zip_code",
        "is_active",
        "bank_class",
        "charter_agent",
        "primary_regulator",
        "fdic_region",
        "established_date",
        "insured_date",
        "inactive_date",
        "lei",
        "holding_company_rssd",
        "holding_company_name",
        "domestic_offices",
        "website_url",
        "source_updated_date",
        "latest_repdte",
        "record_hash",
        "batch_id",
        "bronze_row_id",
    ),
    description="FDIC BankFind Suite insured institution directory attributes.",
    bronze_columns=(
        ColumnSpec("cert", "integer", required=True, description="FDIC certificate number (CERT)."),
        ColumnSpec("fed_rssd", "integer", required=False, description="Federal Reserve RSSD ID."),
        ColumnSpec("name", "string", required=True, description="Legal institution name."),
        ColumnSpec("city", "string", required=False, description="Headquarters city."),
        ColumnSpec("stalp", "string", required=False, description="Two-letter state postal code."),
        ColumnSpec("stname", "string", required=False, description="State full name."),
        ColumnSpec("zip", "string", required=False, description="Headquarters postal ZIP code."),
        ColumnSpec("active", "integer", required=True, description="Active flag (1 or 0)."),
        ColumnSpec("bkclass", "string", required=False, description="FDIC institution charter class code."),
        ColumnSpec("chrtagnt", "string", required=False, description="Chartering agency."),
        ColumnSpec("regagnt", "string", required=False, description="Primary federal regulator."),
        ColumnSpec("fdicregn", "string", required=False, description="FDIC supervisory region."),
        ColumnSpec("estymd", "date", required=False, description="Established date."),
        ColumnSpec("insdate", "date", required=False, description="Deposit insurance effective date."),
        ColumnSpec("endefymd", "date", required=False, description="Inactive / termination effective date."),
        ColumnSpec("dateupdt", "date", required=False, description="Last directory record update date."),
        ColumnSpec("repdte", "date", required=False, description="Latest Call Report date."),
        ColumnSpec("risdate", "date", required=False, description="Latest RIS date."),
        ColumnSpec("lei", "string", required=False, description="Legal Entity Identifier."),
        ColumnSpec("rssdhcr", "integer", required=False, description="Top-tier bank holding company RSSD ID."),
        ColumnSpec("namehcr", "string", required=False, description="Top-tier bank holding company name."),
        ColumnSpec("offdom", "integer", required=False, description="Number of domestic offices."),
        ColumnSpec("webaddr", "string", required=False, description="Primary institution website URL."),
    ),
)

FDIC_FINANCIALS_SCHEMA = PublicDatasetSchema(
    name="fdic_financials",
    display_name="FDIC Quarterly Bank Call Report Financials",
    provider="Federal Deposit Insurance Corporation (BankFind Suite)",
    data_origin="REAL_PUBLIC",
    source_type="PUBLIC_API",
    refresh_cadence="Quarterly FFIEC Call Reports (+ restatement rebuilds)",
    license_summary="U.S. Government Public Domain (17 U.S.C. 105; FDIC Open Data)",
    bronze_table="bronze.fdic_financials",
    silver_table="silver.fdic_financials",
    gold_model="gold.fact_fdic_bank_financials",
    grain="One row per FDIC certificate per quarterly Call Report date (cert, repdte)",
    explorer_supported=True,
    watermark_column="repdte",
    default_lookback_days=365,
    business_key=("cert", "repdte"),
    silver_conflict_columns=("cert", "repdte"),
    silver_columns=(
        "cert",
        "rssdid",
        "repdte",
        "risdate",
        "institution_name",
        "city",
        "state_code",
        "is_active",
        "bank_class",
        "call_form",
        "asset_thousands",
        "liab_thousands",
        "eq_thousands",
        "eqtot_thousands",
        "dep_thousands",
        "depdom_thousands",
        "depfor_thousands",
        "depins_thousands",
        "coredep_thousands",
        "lnlsnet_thousands",
        "securities_thousands",
        "cash_balances_thousands",
        "netinc_ytd_thousands",
        "intinc_ytd_thousands",
        "eintexp_ytd_thousands",
        "nim_ytd_thousands",
        "nonii_ytd_thousands",
        "nonix_ytd_thousands",
        "credit_loss_prov_ytd_thousands",
        "roa_pct",
        "roaptx_pct",
        "roe_pct",
        "nim_pct",
        "cet1_ratio_pct",
        "total_rbc_ratio_pct",
        "tier1_leverage_ratio_pct",
        "full_time_employees",
        "domestic_offices",
        "record_hash",
        "batch_id",
        "bronze_row_id",
    ),
    description="Quarterly FFIEC Call Report balance-sheet, YTD income, and capital ratios (monetary amounts in USD thousands).",
    bronze_columns=(
        ColumnSpec("fdic_row_id", "string", required=False, description="FDIC composite record ID (CERT_YYYYMMDD)."),
        ColumnSpec("cert", "integer", required=True, description="FDIC certificate number."),
        ColumnSpec("rssdid", "integer", required=False, description="Federal Reserve RSSD ID."),
        ColumnSpec("name", "string", required=True, description="Institution name."),
        ColumnSpec("city", "string", required=False, description="Headquarters city."),
        ColumnSpec("stalp", "string", required=False, description="Two-letter state postal code."),
        ColumnSpec("active", "integer", required=False, description="Active flag (1 or 0)."),
        ColumnSpec("bkclass", "string", required=False, description="FDIC charter class."),
        ColumnSpec("callform", "string", required=False, description="FFIEC Call Report form type."),
        ColumnSpec("repdte", "date", required=True, description="Call Report quarter-end date (YYYYMMDD)."),
        ColumnSpec("risdate", "date", required=False, description="RIS report date (YYYYMMDD)."),
        ColumnSpec("effdate", "date", required=False, description="Effective date."),
        ColumnSpec("asset", "integer", required=True, description="Total assets ($000s)."),
        ColumnSpec("liab", "integer", required=False, description="Total liabilities ($000s)."),
        ColumnSpec("eq", "integer", required=False, description="Bank equity capital ($000s)."),
        ColumnSpec("eqtot", "integer", required=False, description="Total equity capital incl. noncontrolling interests ($000s)."),
        ColumnSpec("dep", "integer", required=False, description="Total deposits ($000s)."),
        ColumnSpec("depdom", "integer", required=False, description="Domestic office deposits ($000s)."),
        ColumnSpec("depfor", "integer", required=False, description="Foreign office deposits ($000s)."),
        ColumnSpec("depins", "integer", required=False, description="Estimated insured deposits ($000s)."),
        ColumnSpec("coredep", "integer", required=False, description="Core deposits ($000s)."),
        ColumnSpec("lnlsnet", "integer", required=False, description="Net loans and leases ($000s)."),
        ColumnSpec("sc", "integer", required=False, description="Total investment securities ($000s)."),
        ColumnSpec("chbal", "integer", required=False, description="Cash and balances due from depository institutions ($000s)."),
        ColumnSpec("intinc", "integer", required=False, description="YTD total interest income ($000s)."),
        ColumnSpec("eintexp", "integer", required=False, description="YTD total interest expense ($000s)."),
        ColumnSpec("nim", "integer", required=False, description="YTD net interest income ($000s)."),
        ColumnSpec("nonii", "integer", required=False, description="YTD total noninterest income ($000s)."),
        ColumnSpec("nonix", "integer", required=False, description="YTD total noninterest expense ($000s)."),
        ColumnSpec("elnatr", "integer", required=False, description="YTD provision for credit losses ($000s)."),
        ColumnSpec("netinc", "integer", required=False, description="YTD net income ($000s)."),
        ColumnSpec("roa", "decimal", required=False, description="Annualized Return on Assets (%)."),
        ColumnSpec("roaptx", "decimal", required=False, description="Annualized Pretax Return on Assets (%)."),
        ColumnSpec("roe", "decimal", required=False, description="Annualized Return on Equity (%)."),
        ColumnSpec("nimy", "decimal", required=False, description="Annualized Net Interest Margin (%)."),
        ColumnSpec("idt1cer", "decimal", required=False, description="Tier 1 Leverage Ratio (%)."),
        ColumnSpec("rbcrwaj", "decimal", required=False, description="Total Risk-Based Capital Ratio (%)."),
        ColumnSpec("rbc1aaj", "decimal", required=False, description="Common Equity Tier 1 Capital Ratio (%)."),
        ColumnSpec("numemp", "integer", required=False, description="Full-time equivalent employees."),
        ColumnSpec("offdom", "integer", required=False, description="Domestic offices count."),
    ),
)

CFPB_COMPLAINTS_SCHEMA = PublicDatasetSchema(
    name="cfpb_complaints",
    display_name="CFPB Consumer Financial Complaints",
    provider="Consumer Financial Protection Bureau (CCDB)",
    data_origin="REAL_PUBLIC",
    source_type="PUBLIC_API",
    refresh_cadence="Daily public complaint publication & status updates",
    license_summary="CC0 1.0 Public Domain Dedication (U.S. Government Work)",
    bronze_table="bronze.cfpb_complaints",
    silver_table="silver.cfpb_complaints",
    gold_model="gold.fact_cfpb_complaints",
    grain="One row per published CFPB consumer complaint (complaint_id)",
    explorer_supported=True,
    watermark_column="date_received",
    default_lookback_days=21,
    business_key=("complaint_id",),
    silver_conflict_columns=("complaint_id",),
    silver_columns=(
        "complaint_id",
        "date_received",
        "received_date",
        "date_sent_to_company",
        "product",
        "sub_product",
        "issue",
        "sub_issue",
        "company",
        "state",
        "zip_code",
        "tags",
        "consumer_consent_provided",
        "submitted_via",
        "company_response",
        "company_public_response",
        "timely",
        "is_timely",
        "consumer_disputed",
        "complaint_what_happened",
        "is_late_arrival",
        "record_hash",
        "batch_id",
        "bronze_row_id",
    ),
    description="CFPB Consumer Complaint Database records via search_after cursor pagination.",
    bronze_columns=(
        ColumnSpec("complaint_id", "string", required=True, description="Opaque non-empty CFPB complaint identifier."),
        ColumnSpec("date_received", "timestamp", required=True, description="UTC timestamp when CFPB received the complaint."),
        ColumnSpec("date_sent_to_company", "timestamp", required=False, description="UTC timestamp when CFPB forwarded complaint to company."),
        ColumnSpec("product", "string", required=True, description="Primary financial product category."),
        ColumnSpec("sub_product", "string", required=False, description="Optional financial sub-product."),
        ColumnSpec("issue", "string", required=True, description="Primary consumer issue reported."),
        ColumnSpec("sub_issue", "string", required=False, description="Optional consumer sub-issue."),
        ColumnSpec("company", "string", required=True, description="Respondent financial company name."),
        ColumnSpec("state", "string", required=False, description="Consumer state/territory code (nullable)."),
        ColumnSpec("zip_code", "string", required=False, description="5-digit or privacy-masked ZIP code."),
        ColumnSpec("tags", "string", required=False, description="Optional demographic/regulatory tags."),
        ColumnSpec("consumer_consent_provided", "string", required=False, description="Optional narrative consent status."),
        ColumnSpec("submitted_via", "string", required=False, description="Submission channel (Web, Phone, Referral, etc.)."),
        ColumnSpec("company_response", "string", required=False, description="Company resolution status."),
        ColumnSpec("company_public_response", "string", required=False, description="Optional public company response category."),
        ColumnSpec("timely", "string", required=False, description="Whether company responded timely (Yes/No)."),
        ColumnSpec("consumer_disputed", "string", required=False, description="Legacy pre-2017 dispute indicator (nullable)."),
        ColumnSpec("complaint_what_happened", "string", required=False, description="Optional redacted consumer narrative."),
    ),
)

PUBLIC_DATASET_ORDER: tuple[str, ...] = (
    "sec_submissions",
    "sec_companyfacts",
    "fdic_institutions",
    "fdic_financials",
    "cfpb_complaints",
)

PUBLIC_SOURCE_SCHEMAS: dict[str, PublicDatasetSchema] = {
    "sec_submissions": SEC_SUBMISSIONS_SCHEMA,
    "sec_companyfacts": SEC_COMPANYFACTS_SCHEMA,
    "fdic_institutions": FDIC_INSTITUTIONS_SCHEMA,
    "fdic_financials": FDIC_FINANCIALS_SCHEMA,
    "cfpb_complaints": CFPB_COMPLAINTS_SCHEMA,
}

PUBLIC_WATERMARK_COLUMNS: dict[str, str] = {
    name: schema.watermark_column for name, schema in PUBLIC_SOURCE_SCHEMAS.items()
}
