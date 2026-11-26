"""Keyless SEC EDGAR API client enforcing Fair Access headers, rate limits, and XBRL normalization."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
import logging
import re
from typing import Any

import httpx

from ingestion.http_client import PublicApiError, ResilientHttpClient
from ingestion.public_ingestor import RAW_PAYLOAD_KEY

logger = logging.getLogger(__name__)

SEC_COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_SUBMISSIONS_URL_TEMPLATE = "https://data.sec.gov/submissions/CIK{cik10}.json"
SEC_COMPANYFACTS_URL_TEMPLATE = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"

# SEC Fair Access ceiling is 10 req/sec; FinVault enforces <= 4 req/sec (>= 0.25s spacing).
SEC_FAIR_ACCESS_MIN_INTERVAL_SECONDS = 0.25

DEFAULT_MIN_END_DATE = "2020-01-01"

ALLOWED_SEC_FORMS: frozenset[str] = frozenset({"10-K", "10-Q", "10-K/A", "10-Q/A"})

_CIK_DIGITS_RE = re.compile(r"^\d{1,10}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ACCN_RE = re.compile(r"^\d{10}-\d{2}-\d{6}$")


@dataclass(frozen=True)
class UsGaapConceptSpec:
    """Metadata for an allowlisted us-gaap XBRL concept."""

    concept: str
    metric_group: str
    period_type: str  # 'DURATION' | 'INSTANT'
    non_negative: bool = False


# Empirically verified us-gaap concepts covering non-bank corporates and banks/financials.
# Absent concepts for a filer are never synthesized or invented.
US_GAAP_CONCEPT_SPECS: tuple[UsGaapConceptSpec, ...] = (
    # Revenue hierarchy (corporate ASC-606 + energy/conglomerates + banks)
    UsGaapConceptSpec("Revenues", "REVENUE", "DURATION"),
    UsGaapConceptSpec("RevenuesNetOfInterestExpense", "REVENUE", "DURATION"),
    UsGaapConceptSpec("RevenueFromContractWithCustomerExcludingAssessedTax", "REVENUE", "DURATION"),
    UsGaapConceptSpec("RevenueFromContractWithCustomerIncludingAssessedTax", "REVENUE", "DURATION"),
    UsGaapConceptSpec("SalesRevenueNet", "REVENUE", "DURATION"),
    UsGaapConceptSpec("InterestIncomeExpenseNet", "BANK_NET_INTEREST_INCOME", "DURATION"),
    UsGaapConceptSpec("InterestAndDividendIncomeOperating", "BANK_INTEREST_INCOME", "DURATION"),
    UsGaapConceptSpec("NoninterestIncome", "BANK_NONINTEREST_INCOME", "DURATION"),
    # Operating income, expenses, and universal pre-tax income
    UsGaapConceptSpec("OperatingIncomeLoss", "OPERATING_INCOME", "DURATION"),
    UsGaapConceptSpec("CostsAndExpenses", "EXPENSES", "DURATION"),
    UsGaapConceptSpec("OperatingExpenses", "EXPENSES", "DURATION"),
    UsGaapConceptSpec("CostOfGoodsAndServicesSold", "COST_OF_REVENUE", "DURATION"),
    UsGaapConceptSpec("CostOfRevenue", "COST_OF_REVENUE", "DURATION"),
    UsGaapConceptSpec("NoninterestExpense", "BANK_NONINTEREST_EXPENSE", "DURATION"),
    UsGaapConceptSpec("BenefitsLossesAndExpenses", "EXPENSES", "DURATION"),
    UsGaapConceptSpec("ProvisionForLoanLossesExpensed", "CREDIT_LOSS_PROVISION", "DURATION"),
    UsGaapConceptSpec("ProvisionForCreditLosses", "CREDIT_LOSS_PROVISION", "DURATION"),
    UsGaapConceptSpec(
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
        "PRETAX_INCOME",
        "DURATION",
    ),
    UsGaapConceptSpec(
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
        "PRETAX_INCOME",
        "DURATION",
    ),
    # Net income
    UsGaapConceptSpec("NetIncomeLoss", "NET_INCOME", "DURATION"),
    UsGaapConceptSpec("ProfitLoss", "NET_INCOME", "DURATION"),
    UsGaapConceptSpec("NetIncomeLossAvailableToCommonStockholdersBasic", "NET_INCOME_COMMON", "DURATION"),
    # Balance sheet: Assets
    UsGaapConceptSpec("Assets", "ASSETS", "INSTANT", non_negative=True),
    UsGaapConceptSpec("AssetsCurrent", "ASSETS_CURRENT", "INSTANT", non_negative=True),
    # Balance sheet: Liabilities & Liabilities+Equity
    UsGaapConceptSpec("Liabilities", "LIABILITIES", "INSTANT"),
    UsGaapConceptSpec("LiabilitiesCurrent", "LIABILITIES_CURRENT", "INSTANT"),
    UsGaapConceptSpec(
        "LiabilitiesAndStockholdersEquity",
        "LIABILITIES_AND_EQUITY",
        "INSTANT",
        non_negative=True,
    ),
    UsGaapConceptSpec("Deposits", "BANK_DEPOSITS", "INSTANT"),
    # Balance sheet: Stockholders' Equity
    UsGaapConceptSpec("StockholdersEquity", "EQUITY", "INSTANT"),
    UsGaapConceptSpec(
        "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
        "EQUITY",
        "INSTANT",
    ),
    # Cash flows: Operating Activities
    UsGaapConceptSpec("NetCashProvidedByUsedInOperatingActivities", "OPERATING_CASH_FLOW", "DURATION"),
    UsGaapConceptSpec(
        "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations",
        "OPERATING_CASH_FLOW",
        "DURATION",
    ),
)

US_GAAP_CONCEPT_MAP: dict[str, UsGaapConceptSpec] = {
    spec.concept: spec for spec in US_GAAP_CONCEPT_SPECS
}
ALLOWLISTED_US_GAAP_CONCEPTS: tuple[str, ...] = tuple(spec.concept for spec in US_GAAP_CONCEPT_SPECS)
INSTANT_US_GAAP_CONCEPTS: frozenset[str] = frozenset(
    spec.concept for spec in US_GAAP_CONCEPT_SPECS if spec.period_type == "INSTANT"
)
DURATION_US_GAAP_CONCEPTS: frozenset[str] = frozenset(
    spec.concept for spec in US_GAAP_CONCEPT_SPECS if spec.period_type == "DURATION"
)
NON_NEGATIVE_US_GAAP_CONCEPTS: frozenset[str] = frozenset(
    spec.concept for spec in US_GAAP_CONCEPT_SPECS if spec.non_negative
)


@dataclass(frozen=True)
class SecSyncBatchPayloads:
    """Combined Bronze-ready records and watermark metadata fetched across requested SEC CIKs."""

    submission_records: list[dict[str, Any]]
    companyfact_records: list[dict[str, Any]]
    submissions_rows_fetched: int
    companyfacts_rows_fetched: int
    fetched_companyfacts_ciks: tuple[str, ...]
    skipped_companyfacts_ciks: tuple[str, ...]
    submissions_watermark_to: datetime | None
    submissions_watermark_cursor: str | None
    companyfacts_watermark_to: datetime | None
    companyfacts_watermark_cursor: str | None


def validate_sec_user_agent(user_agent: str) -> str:
    """Validate that User-Agent complies with SEC EDGAR Fair Access identification policy."""
    cleaned = (user_agent or "").strip()
    lower = cleaned.lower()
    if (
        not cleaned
        or "@" not in cleaned
        or "python-httpx" in lower
        or "python-requests" in lower
        or "urllib" in lower
    ):
        raise ValueError(
            "SEC Fair Access requires a descriptive User-Agent including contact email, "
            "e.g. 'FinVaultWarehouse/1.0 (contact@example.org)'."
        )
    return cleaned


def normalize_cik_10(raw_cik: Any) -> str:
    """Zero-pad numeric CIKs to 10 digits while preserving non-numeric strings for quarantine."""
    if raw_cik is None:
        return ""
    text = str(raw_cik).strip()
    if not text:
        return ""
    if _CIK_DIGITS_RE.match(text):
        return text.zfill(10)
    return text


def parse_watermark_cursor(cursor: str | None) -> tuple[str | None, str | None]:
    """Parse composite SEC cursor 'YYYY-MM-DD:ACCN' into (filing_date_iso, accn)."""
    if not cursor or ":" not in cursor:
        return None, None
    date_part, accn_part = cursor.split(":", 1)
    date_part = date_part.strip()
    accn_part = accn_part.strip()
    if not _ISO_DATE_RE.match(date_part):
        return None, None
    return date_part, (accn_part or None)


def compute_filing_watermark(
    pairs: Sequence[tuple[str | None, str | None]],
) -> tuple[datetime | None, str | None]:
    """Compute maximum valid (filing_date_utc, 'YYYY-MM-DD:accn') watermark across records."""
    best_date_str: str | None = None
    best_accn_str: str = ""

    for raw_dt, raw_accn in pairs:
        dt_str = (raw_dt or "").strip()
        accn_str = (raw_accn or "").strip()
        if not _ISO_DATE_RE.match(dt_str):
            continue
        try:
            parsed = date.fromisoformat(dt_str)
        except ValueError:
            continue
        if parsed.year < 1990 or parsed.year > 2100:
            continue
        if best_date_str is None or (dt_str, accn_str) > (best_date_str, best_accn_str):
            best_date_str = dt_str
            best_accn_str = accn_str

    if best_date_str is None:
        return None, None

    d_obj = date.fromisoformat(best_date_str)
    wm_dt = datetime(d_obj.year, d_obj.month, d_obj.day, tzinfo=timezone.utc)
    cursor = f"{best_date_str}:{best_accn_str}" if best_accn_str else best_date_str
    return wm_dt, cursor


def extract_submission_record(
    payload: Mapping[str, Any],
    *,
    allowed_forms: frozenset[str] = ALLOWED_SEC_FORMS,
) -> tuple[dict[str, Any], list[tuple[str, str, str]]]:
    """Extract a Bronze-ready `sec_submissions` dict and list of recent periodic (filingDate, accn, form)."""
    cik_norm = normalize_cik_10(payload.get("cik"))
    tickers_raw = payload.get("tickers")
    exchanges_raw = payload.get("exchanges")
    tickers = list(tickers_raw) if isinstance(tickers_raw, list) else []
    exchanges = list(exchanges_raw) if isinstance(exchanges_raw, list) else []

    recent = (payload.get("filings") or {}).get("recent") or {}
    forms = recent.get("form") or []
    filing_dates = recent.get("filingDate") or []
    accns = recent.get("accessionNumber") or []

    periodic_filings: list[tuple[str, str, str]] = []
    n_recent = min(len(forms), len(filing_dates), len(accns))
    for i in range(n_recent):
        form_val = str(forms[i] or "").strip().upper()
        fdate_val = str(filing_dates[i] or "").strip()
        accn_val = str(accns[i] or "").strip()
        if form_val in allowed_forms and fdate_val and accn_val:
            periodic_filings.append((fdate_val, accn_val, form_val))

    latest_filing_date: str | None = None
    latest_accn: str | None = None
    if periodic_filings:
        best_fdate, best_accn, _ = max(periodic_filings, key=lambda item: (item[0], item[1]))
        latest_filing_date = best_fdate
        latest_accn = best_accn
    elif n_recent > 0:
        first_dt = str(filing_dates[0] or "").strip()
        first_ac = str(accns[0] or "").strip()
        latest_filing_date = first_dt or None
        latest_accn = first_ac or None

    compact_raw_payload = {
        "cik": payload.get("cik"),
        "entityType": payload.get("entityType"),
        "sic": payload.get("sic"),
        "sicDescription": payload.get("sicDescription"),
        "name": payload.get("name"),
        "tickers": tickers,
        "exchanges": exchanges,
        "ein": payload.get("ein"),
        "lei": payload.get("lei"),
        "category": payload.get("category"),
        "fiscalYearEnd": payload.get("fiscalYearEnd"),
        "stateOfIncorporation": payload.get("stateOfIncorporation"),
        "flags": payload.get("flags"),
        "latestPeriodicFiling": {
            "filingDate": latest_filing_date,
            "accessionNumber": latest_accn,
        },
    }

    record: dict[str, Any] = {
        "cik": cik_norm or None,
        "entity_name": (str(payload.get("name")).strip() if payload.get("name") is not None else None) or None,
        "entity_type": (str(payload.get("entityType")).strip() if payload.get("entityType") else None),
        "sic": (str(payload.get("sic")).strip() if payload.get("sic") else None),
        "sic_description": (
            str(payload.get("sicDescription")).strip() if payload.get("sicDescription") else None
        ),
        "tickers_json": json.dumps(tickers, separators=(",", ":"), ensure_ascii=False),
        "exchanges_json": json.dumps(exchanges, separators=(",", ":"), ensure_ascii=False),
        "fiscal_year_end": (
            str(payload.get("fiscalYearEnd")).strip() if payload.get("fiscalYearEnd") else None
        ),
        "state_of_incorporation": (
            str(payload.get("stateOfIncorporation")).strip()
            if payload.get("stateOfIncorporation")
            else None
        ),
        "filer_category": (str(payload.get("category")).strip() if payload.get("category") else None),
        "latest_filing_date": latest_filing_date,
        "latest_accession_number": latest_accn,
        RAW_PAYLOAD_KEY: compact_raw_payload,
    }
    return record, periodic_filings


def should_fetch_companyfacts(
    cik10: str,
    periodic_filings: Sequence[tuple[str, str, str]],
    *,
    incremental: bool,
    watermark_value: datetime | None,
    watermark_cursor: str | None = None,
    lookback_days: int = 7,
    populated_ciks: frozenset[str] | set[str] | None = None,
) -> bool:
    """Determine whether `companyfacts` must be downloaded for `cik10` on an incremental run."""
    if not incremental or watermark_value is None:
        return True

    # If caller provides populated_ciks and this CIK has never been loaded into Silver facts, backfill it.
    if populated_ciks is not None and cik10 not in populated_ciks:
        return True

    if not periodic_filings:
        return False

    wm_date = watermark_value.astimezone(timezone.utc).date() if watermark_value.tzinfo else watermark_value.date()
    effective_lookback = max(0, int(lookback_days))
    cutoff_iso = (wm_date - timedelta(days=effective_lookback)).isoformat()

    if effective_lookback == 0:
        cursor_dt, cursor_accn = parse_watermark_cursor(watermark_cursor)
        ref_dt = cursor_dt or wm_date.isoformat()
        ref_accn = cursor_accn or ""
        return any((f_dt, f_accn) > (ref_dt, ref_accn) for f_dt, f_accn, _ in periodic_filings)

    return any(f_dt >= cutoff_iso for f_dt, _, _ in periodic_filings)


def extract_companyfacts_records(
    payload: Mapping[str, Any],
    *,
    allowlisted_concepts: Sequence[str] = ALLOWLISTED_US_GAAP_CONCEPTS,
    allowed_forms: frozenset[str] = ALLOWED_SEC_FORMS,
    min_end_date: str | None = DEFAULT_MIN_END_DATE,
    min_filed_date: str | None = None,
    watermark_cursor_strict: tuple[str, str] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Flatten allowlisted `us-gaap` USD XBRL observations into Bronze-ready dicts.

    Preserves all filing-level observations (including comparative multi-year rows and
    10-K/A or 10-Q/A restatements) without inventing absent concepts.

    Returns `(records, raw_items_inspected)`.
    """
    cik_norm = normalize_cik_10(payload.get("cik"))
    entity_name = (
        str(payload.get("entityName")).strip() if payload.get("entityName") is not None else None
    ) or None
    facts_root = payload.get("facts") or {}
    us_gaap = facts_root.get("us-gaap") or {}

    records: list[dict[str, Any]] = []
    raw_inspected = 0

    for concept in allowlisted_concepts:
        concept_node = us_gaap.get(concept)
        if not isinstance(concept_node, Mapping):
            # Concept not reported by this filer (e.g., OperatingIncomeLoss on banks, Liabilities on AMZN).
            continue

        concept_label = (
            str(concept_node.get("label")).strip()
            if concept_node.get("label") is not None
            else None
        )
        units_map = concept_node.get("units") or {}
        if not isinstance(units_map, Mapping):
            continue

        usd_items = units_map.get("USD")
        if not isinstance(usd_items, list):
            continue

        for item in usd_items:
            if not isinstance(item, Mapping):
                continue
            raw_inspected += 1

            form_raw = str(item.get("form") or "").strip().upper()
            if allowed_forms and form_raw and form_raw not in allowed_forms:
                continue

            end_str = str(item.get("end") or "").strip()
            if min_end_date and _ISO_DATE_RE.match(end_str) and end_str < min_end_date:
                continue

            filed_str = str(item.get("filed") or "").strip()
            accn_str = str(item.get("accn") or "").strip()
            if min_filed_date and _ISO_DATE_RE.match(filed_str) and filed_str < min_filed_date:
                continue
            if watermark_cursor_strict is not None and _ISO_DATE_RE.match(filed_str):
                ref_dt, ref_accn = watermark_cursor_strict
                if (filed_str, accn_str) <= (ref_dt, ref_accn):
                    continue

            raw_observation = {
                "cik": cik_norm,
                "entityName": entity_name,
                "taxonomy": "us-gaap",
                "concept": concept,
                "label": concept_label,
                "unit": "USD",
                **dict(item),
            }
            records.append(
                {
                    "cik": cik_norm or None,
                    "entity_name": entity_name,
                    "taxonomy": "us-gaap",
                    "concept": concept,
                    "concept_label": concept_label,
                    "unit": "USD",
                    "start_date": (str(item.get("start")).strip() if item.get("start") else None),
                    "end_date": end_str or None,
                    "val": item.get("val"),
                    "accn": accn_str or None,
                    "fy": item.get("fy"),
                    "fp": (str(item.get("fp")).strip() if item.get("fp") else None),
                    "form": form_raw or None,
                    "filed": filed_str or None,
                    "frame": (str(item.get("frame")).strip() if item.get("frame") else None),
                    RAW_PAYLOAD_KEY: raw_observation,
                }
            )

    return records, raw_inspected


class SecEdgarClient:
    """Official keyless SEC EDGAR JSON API client with Fair Access compliance."""

    def __init__(
        self,
        *,
        user_agent: str,
        timeout_seconds: float = 30.0,
        min_interval_seconds: float = SEC_FAIR_ACCESS_MIN_INTERVAL_SECONDS,
        max_retries: int = 3,
        backoff_base_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        transport: httpx.BaseTransport | None = None,
        http_client: ResilientHttpClient | None = None,
    ) -> None:
        validated_ua = validate_sec_user_agent(user_agent)
        if transport is None and http_client is None and min_interval_seconds < SEC_FAIR_ACCESS_MIN_INTERVAL_SECONDS:
            raise ValueError(
                f"SEC Fair Access requires min_interval_seconds >= {SEC_FAIR_ACCESS_MIN_INTERVAL_SECONDS} "
                f"(got {min_interval_seconds})."
            )

        self.user_agent = validated_ua
        self._owns_client = http_client is None
        self._http = http_client or ResilientHttpClient(
            headers={
                "User-Agent": validated_ua,
                "Accept": "application/json",
                "Accept-Encoding": "gzip, deflate",
            },
            timeout_seconds=timeout_seconds,
            min_interval_seconds=min_interval_seconds,
            max_retries=max_retries,
            backoff_base_seconds=backoff_base_seconds,
            max_backoff_seconds=max_backoff_seconds,
            transport=transport,
        )

    def __enter__(self) -> SecEdgarClient:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._http.close()

    @staticmethod
    def submissions_url(cik: str | int) -> str:
        cik10 = normalize_cik_10(cik)
        if not re.match(r"^\d{10}$", cik10):
            raise ValueError(f"Invalid SEC CIK '{cik}'; expected up to 10 digits.")
        return SEC_SUBMISSIONS_URL_TEMPLATE.format(cik10=cik10)

    @staticmethod
    def companyfacts_url(cik: str | int) -> str:
        cik10 = normalize_cik_10(cik)
        if not re.match(r"^\d{10}$", cik10):
            raise ValueError(f"Invalid SEC CIK '{cik}'; expected up to 10 digits.")
        return SEC_COMPANYFACTS_URL_TEMPLATE.format(cik10=cik10)

    def fetch_company_tickers(self) -> dict[str, dict[str, Any]]:
        """Fetch official SEC ticker-to-CIK directory from www.sec.gov."""
        data = self._http.get_json(SEC_COMPANY_TICKERS_URL)
        if not isinstance(data, dict):
            raise PublicApiError(
                "Unexpected non-object JSON payload from SEC company_tickers.json",
                url=SEC_COMPANY_TICKERS_URL,
            )
        return data

    def fetch_submissions(self, cik: str | int) -> dict[str, Any]:
        """Fetch company submission metadata and recent filing feed for a single CIK."""
        url = self.submissions_url(cik)
        data = self._http.get_json(url)
        if not isinstance(data, dict):
            raise PublicApiError(f"Unexpected non-object JSON payload from {url}", url=url)
        return data

    def fetch_companyfacts(self, cik: str | int) -> dict[str, Any]:
        """Fetch XBRL companyfacts JSON payload for a single CIK."""
        url = self.companyfacts_url(cik)
        data = self._http.get_json(url)
        if not isinstance(data, dict):
            raise PublicApiError(f"Unexpected non-object JSON payload from {url}", url=url)
        return data

    def fetch_sync_payloads(
        self,
        ciks: Sequence[str | int],
        *,
        incremental: bool = True,
        companyfacts_watermark: datetime | None = None,
        companyfacts_cursor: str | None = None,
        lookback_days: int = 7,
        populated_ciks: frozenset[str] | set[str] | None = None,
        min_end_date: str | None = DEFAULT_MIN_END_DATE,
        allowlisted_concepts: Sequence[str] = ALLOWLISTED_US_GAAP_CONCEPTS,
        allowed_forms: frozenset[str] = ALLOWED_SEC_FORMS,
    ) -> SecSyncBatchPayloads:
        """Fetch `submissions` for all CIKs and `companyfacts` only for CIKs needing sync."""
        normalized_ciks: list[str] = []
        seen_ciks: set[str] = set()
        for raw_c in ciks:
            c10 = normalize_cik_10(raw_c)
            if c10 and c10 not in seen_ciks:
                seen_ciks.add(c10)
                normalized_ciks.append(c10)

        submission_records: list[dict[str, Any]] = []
        companyfact_records: list[dict[str, Any]] = []
        fetched_cf_ciks: list[str] = []
        skipped_cf_ciks: list[str] = []
        total_cf_inspected = 0

        wm_date = (
            companyfacts_watermark.astimezone(timezone.utc).date()
            if companyfacts_watermark is not None and companyfacts_watermark.tzinfo is not None
            else (companyfacts_watermark.date() if companyfacts_watermark is not None else None)
        )
        effective_lookback = max(0, int(lookback_days))
        cutoff_filed_iso = (
            (wm_date - timedelta(days=effective_lookback)).isoformat()
            if incremental and wm_date is not None and effective_lookback > 0
            else None
        )
        strict_cursor: tuple[str, str] | None = None
        if incremental and wm_date is not None and effective_lookback == 0:
            c_dt, c_accn = parse_watermark_cursor(companyfacts_cursor)
            strict_cursor = (c_dt or wm_date.isoformat(), c_accn or "")

        for cik10 in normalized_ciks:
            sub_payload = self.fetch_submissions(cik10)
            sub_rec, periodic_filings = extract_submission_record(
                sub_payload,
                allowed_forms=allowed_forms,
            )
            submission_records.append(sub_rec)

            needs_cf = should_fetch_companyfacts(
                cik10,
                periodic_filings,
                incremental=incremental,
                watermark_value=companyfacts_watermark,
                watermark_cursor=companyfacts_cursor,
                lookback_days=effective_lookback,
                populated_ciks=populated_ciks,
            )
            if not needs_cf:
                logger.info(
                    "Skipping SEC companyfacts download for CIK=%s (no periodic XBRL filing past watermark)",
                    cik10,
                )
                skipped_cf_ciks.append(cik10)
                continue

            is_backfill_cik = populated_ciks is not None and cik10 not in populated_ciks
            cf_payload = self.fetch_companyfacts(cik10)
            cik_facts, inspected = extract_companyfacts_records(
                cf_payload,
                allowlisted_concepts=allowlisted_concepts,
                allowed_forms=allowed_forms,
                min_end_date=min_end_date,
                min_filed_date=None if is_backfill_cik else cutoff_filed_iso,
                watermark_cursor_strict=None if is_backfill_cik else strict_cursor,
            )
            companyfact_records.extend(cik_facts)
            total_cf_inspected += inspected
            fetched_cf_ciks.append(cik10)

        sub_wm_to, sub_cursor = compute_filing_watermark(
            [
                (rec.get("latest_filing_date"), rec.get("latest_accession_number"))
                for rec in submission_records
            ]
        )
        cf_wm_to, cf_cursor = compute_filing_watermark(
            [(rec.get("filed"), rec.get("accn")) for rec in companyfact_records]
        )

        return SecSyncBatchPayloads(
            submission_records=submission_records,
            companyfact_records=companyfact_records,
            submissions_rows_fetched=len(submission_records),
            companyfacts_rows_fetched=max(len(companyfact_records), total_cf_inspected),
            fetched_companyfacts_ciks=tuple(fetched_cf_ciks),
            skipped_companyfacts_ciks=tuple(skipped_cf_ciks),
            submissions_watermark_to=sub_wm_to,
            submissions_watermark_cursor=sub_cursor,
            companyfacts_watermark_to=cf_wm_to,
            companyfacts_watermark_cursor=cf_cursor,
        )
