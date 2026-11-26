"""Keyless FDIC BankFind Suite API client with pagination, rate limiting, and filter builders."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import logging
import re
from typing import Any

from ingestion.http_client import PublicApiError, ResilientHttpClient
from ingestion.public_ingestor import RAW_PAYLOAD_KEY

logger = logging.getLogger(__name__)

# Canonical FDIC endpoint (avoids HTTP 301 redirect from legacy banks.data.fdic.gov/api/*).
FDIC_BASE_URL = "https://api.fdic.gov/banks"
FDIC_INSTITUTIONS_URL = f"{FDIC_BASE_URL}/institutions"
FDIC_FINANCIALS_URL = f"{FDIC_BASE_URL}/financials"

# FDIC gateway enforces a 20-request burst window; >= 0.4s spacing keeps throughput <= 2.5 req/s.
FDIC_MIN_INTERVAL_SECONDS = 0.4
FDIC_MAX_PAGE_LIMIT = 10_000
DEFAULT_FDIC_USER_AGENT = "FinVaultWarehouse/1.0 (FDIC BankFind Public Data Client)"
DEFAULT_FDIC_START_REPDTE = "20230331"

# Curated uppercase FDIC API fields matching bronze.fdic_institutions (23 fields).
FDIC_INSTITUTIONS_FIELD_MAP: tuple[tuple[str, str], ...] = (
    ("CERT", "cert"),
    ("FED_RSSD", "fed_rssd"),
    ("NAME", "name"),
    ("CITY", "city"),
    ("STALP", "stalp"),
    ("STNAME", "stname"),
    ("ZIP", "zip"),
    ("ACTIVE", "active"),
    ("BKCLASS", "bkclass"),
    ("CHRTAGNT", "chrtagnt"),
    ("REGAGNT", "regagnt"),
    ("FDICREGN", "fdicregn"),
    ("ESTYMD", "estymd"),
    ("INSDATE", "insdate"),
    ("ENDEFYMD", "endefymd"),
    ("DATEUPDT", "dateupdt"),
    ("REPDTE", "repdte"),
    ("RISDATE", "risdate"),
    ("LEI", "lei"),
    ("RSSDHCR", "rssdhcr"),
    ("NAMEHCR", "namehcr"),
    ("OFFDOM", "offdom"),
    ("WEBADDR", "webaddr"),
)
FDIC_INSTITUTIONS_API_FIELDS: str = ",".join(api_col for api_col, _ in FDIC_INSTITUTIONS_FIELD_MAP)

# Curated uppercase FDIC API fields matching bronze.fdic_financials (40 fields).
FDIC_FINANCIALS_FIELD_MAP: tuple[tuple[str, str], ...] = (
    ("ID", "fdic_row_id"),
    ("CERT", "cert"),
    ("RSSDID", "rssdid"),
    ("NAME", "name"),
    ("CITY", "city"),
    ("STALP", "stalp"),
    ("ACTIVE", "active"),
    ("BKCLASS", "bkclass"),
    ("CALLFORM", "callform"),
    ("REPDTE", "repdte"),
    ("RISDATE", "risdate"),
    ("EFFDATE", "effdate"),
    ("ASSET", "asset"),
    ("LIAB", "liab"),
    ("EQ", "eq"),
    ("EQTOT", "eqtot"),
    ("DEP", "dep"),
    ("DEPDOM", "depdom"),
    ("DEPFOR", "depfor"),
    ("DEPINS", "depins"),
    ("COREDEP", "coredep"),
    ("LNLSNET", "lnlsnet"),
    ("SC", "sc"),
    ("CHBAL", "chbal"),
    ("INTINC", "intinc"),
    ("EINTEXP", "eintexp"),
    ("NIM", "nim"),
    ("NONII", "nonii"),
    ("NONIX", "nonix"),
    ("ELNATR", "elnatr"),
    ("NETINC", "netinc"),
    ("ROA", "roa"),
    ("ROAPTX", "roaptx"),
    ("ROE", "roe"),
    ("NIMY", "nimy"),
    ("IDT1CER", "idt1cer"),
    ("RBCRWAJ", "rbcrwaj"),
    ("RBC1AAJ", "rbc1aaj"),
    ("NUMEMP", "numemp"),
    ("OFFDOM", "offdom"),
)
FDIC_FINANCIALS_API_FIELDS: str = ",".join(api_col for api_col, _ in FDIC_FINANCIALS_FIELD_MAP)

_YYYYMMDD_RE = re.compile(r"^\d{8}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_US_SLASH_DATE_RE = re.compile(r"^\d{2}/\d{2}/\d{4}$")


@dataclass(frozen=True)
class FdicEndpointFetchPayload:
    """Paginated raw Bronze records and index metadata returned by a single FDIC endpoint."""

    records: list[dict[str, Any]]
    rows_fetched: int
    reported_total: int
    pages_fetched: int
    filters_applied: str
    index_name: str | None
    index_create_timestamp: str | None
    watermark_to: datetime | None
    watermark_cursor: str | None


@dataclass(frozen=True)
class FdicSyncBatchPayloads:
    """Combined Bronze-ready records fetched from `/institutions` and `/financials`."""

    institutions: FdicEndpointFetchPayload
    financials: FdicEndpointFetchPayload


def parse_fdic_date_string(value: date | datetime | str | int | None) -> date | None:
    """Parse an FDIC date across `YYYYMMDD`, `MM/DD/YYYY`, and `YYYY-MM-DD` formats."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).date() if value.tzinfo else value.date()
    if isinstance(value, date):
        return value
    raw = str(value).strip()
    if not raw or raw in ("0", "00000000", "99991231", "12/31/9999", "9999-12-31"):
        return None
    try:
        if _YYYYMMDD_RE.match(raw):
            return datetime.strptime(raw, "%Y%m%d").date()
        if _ISO_DATE_RE.match(raw):
            return datetime.strptime(raw, "%Y-%m-%d").date()
        if _US_SLASH_DATE_RE.match(raw):
            return datetime.strptime(raw, "%m/%d/%Y").date()
    except ValueError:
        return None
    return None


def normalize_fdic_repdte_token(value: date | datetime | str | int) -> str:
    """Normalize a report date into FDIC `/financials` 8-digit `YYYYMMDD` filter token."""
    parsed = parse_fdic_date_string(value)
    if parsed is None:
        raise ValueError(f"Invalid FDIC report date '{value}'; expected YYYYMMDD or YYYY-MM-DD.")
    return parsed.strftime("%Y%m%d")


def normalize_fdic_iso_date_token(value: date | datetime | str) -> str:
    """Normalize an update date into FDIC `/institutions` ISO `YYYY-MM-DD` filter token."""
    parsed = parse_fdic_date_string(value)
    if parsed is None:
        raise ValueError(f"Invalid FDIC date '{value}'; expected YYYY-MM-DD or MM/DD/YYYY.")
    return parsed.isoformat()


def normalize_cert_list(certs: Sequence[int | str] | None) -> tuple[int, ...]:
    """Validate and deduplicate FDIC certificate numbers preserving order."""
    if not certs:
        return ()
    seen: set[int] = set()
    out: list[int] = []
    for raw in certs:
        text = str(raw).strip()
        if not text:
            continue
        if not text.isdigit():
            raise ValueError(f"Invalid FDIC certificate number '{raw}'; must be a positive integer.")
        cert_num = int(text)
        if cert_num <= 0:
            raise ValueError(f"Invalid FDIC certificate number '{raw}'; must be > 0.")
        if cert_num not in seen:
            seen.add(cert_num)
            out.append(cert_num)
    return tuple(out)


def build_fdic_cert_filter(certs: Sequence[int | str] | None) -> str:
    """Build a Lucene `CERT:...` filter expression from one or more FDIC certificate numbers."""
    normalized = normalize_cert_list(certs)
    if not normalized:
        return ""
    if len(normalized) == 1:
        return f"CERT:{normalized[0]}"
    joined = " OR ".join(f"CERT:{c}" for c in normalized)
    return f"({joined})"


def build_institutions_filter(
    *,
    certs: Sequence[int | str] | None = None,
    updated_since: date | datetime | str | None = None,
    active_only: bool = False,
    extra_filters: str | None = None,
) -> str:
    """Construct an uppercase Lucene `filters` string for `/banks/institutions`."""
    clauses: list[str] = []
    cert_clause = build_fdic_cert_filter(certs)
    if cert_clause:
        clauses.append(cert_clause)
    if active_only:
        clauses.append("ACTIVE:1")
    if updated_since is not None:
        iso_tok = normalize_fdic_iso_date_token(updated_since)
        clauses.append(f'DATEUPDT:["{iso_tok}" TO "9999-12-31"]')
    if extra_filters and extra_filters.strip():
        clauses.append(f"({extra_filters.strip()})")
    return " AND ".join(clauses)


def build_financials_filter(
    *,
    certs: Sequence[int | str] | None = None,
    start_repdte: date | datetime | str | int | None = None,
    end_repdte: date | datetime | str | int | None = None,
    active_only: bool = False,
    extra_filters: str | None = None,
) -> str:
    """Construct an uppercase Lucene `filters` string for `/banks/financials`."""
    clauses: list[str] = []
    cert_clause = build_fdic_cert_filter(certs)
    if cert_clause:
        clauses.append(cert_clause)
    if active_only:
        clauses.append("ACTIVE:1")
    if start_repdte is not None or end_repdte is not None:
        lo = normalize_fdic_repdte_token(start_repdte) if start_repdte is not None else "19000101"
        hi = normalize_fdic_repdte_token(end_repdte) if end_repdte is not None else "99991231"
        if lo > hi:
            raise ValueError(f"FDIC financials filter start_repdte ({lo}) > end_repdte ({hi}).")
        clauses.append(f"REPDTE:[{lo} TO {hi}]")
    if extra_filters and extra_filters.strip():
        clauses.append(f"({extra_filters.strip()})")
    return " AND ".join(clauses)


def compute_institutions_watermark(
    dates: Sequence[date | datetime | str | None],
) -> tuple[datetime | None, str | None]:
    """Compute `(watermark_utc, iso_cursor)` from institution `DATEUPDT` values."""
    valid_dates = [parsed for raw in dates if (parsed := parse_fdic_date_string(raw)) is not None]
    if not valid_dates:
        return None, None
    max_dt = max(valid_dates)
    wm_utc = datetime(max_dt.year, max_dt.month, max_dt.day, tzinfo=timezone.utc)
    return wm_utc, max_dt.isoformat()


def compute_financials_watermark(
    repdtes: Sequence[date | datetime | str | int | None],
) -> tuple[datetime | None, str | None]:
    """Compute `(watermark_utc, yyyymmdd_cursor)` from Call Report `REPDTE` values."""
    valid_dates = [parsed for raw in repdtes if (parsed := parse_fdic_date_string(raw)) is not None]
    if not valid_dates:
        return None, None
    max_dt = max(valid_dates)
    wm_utc = datetime(max_dt.year, max_dt.month, max_dt.day, tzinfo=timezone.utc)
    return wm_utc, max_dt.strftime("%Y%m%d")


def _validate_sort_field(sort_by: str) -> str:
    cleaned = sort_by.strip().upper()
    if not cleaned:
        raise ValueError("FDIC sort_by must be a non-empty uppercase field name.")
    if cleaned == "ID":
        raise ValueError(
            "FDIC BankFind API does not allow sort_by='ID' (Elasticsearch _id causes HTTP 400); "
            "use sort_by='CERT' or sort_by='REPDTE'."
        )
    return cleaned


def _extract_bronze_record(
    raw_data: Mapping[str, Any],
    field_map: tuple[tuple[str, str], ...],
) -> dict[str, Any]:
    row: dict[str, Any] = {
        bronze_col: raw_data.get(api_col) for api_col, bronze_col in field_map
    }
    row[RAW_PAYLOAD_KEY] = dict(raw_data)
    return row


class FdicApiClient:
    """Synchronous client for keyless FDIC BankFind `/institutions` and `/financials` APIs."""

    def __init__(
        self,
        *,
        base_url: str = FDIC_BASE_URL,
        user_agent: str = DEFAULT_FDIC_USER_AGENT,
        timeout_seconds: float = 30.0,
        min_interval_seconds: float = FDIC_MIN_INTERVAL_SECONDS,
        max_retries: int = 3,
        page_size: int = FDIC_MAX_PAGE_LIMIT,
        http_client: ResilientHttpClient | None = None,
    ) -> None:
        if page_size < 1 or page_size > FDIC_MAX_PAGE_LIMIT:
            raise ValueError(f"FDIC page_size must be between 1 and {FDIC_MAX_PAGE_LIMIT}.")
        self.base_url = base_url.rstrip("/")
        self.page_size = int(page_size)
        self._owns_client = http_client is None
        if http_client is not None:
            self._http = http_client
        else:
            effective_interval = max(FDIC_MIN_INTERVAL_SECONDS, float(min_interval_seconds))
            self._http = ResilientHttpClient(
                headers={"User-Agent": (user_agent or DEFAULT_FDIC_USER_AGENT).strip()},
                timeout_seconds=timeout_seconds,
                min_interval_seconds=effective_interval,
                max_retries=max_retries,
            )

    def __enter__(self) -> FdicApiClient:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._http.close()

    def _paginate_endpoint(
        self,
        endpoint_path: str,
        *,
        filters: str,
        fields: str,
        sort_by: str,
        sort_order: str = "ASC",
        field_map: tuple[tuple[str, str], ...],
        page_size: int | None = None,
        max_records: int | None = None,
    ) -> tuple[list[dict[str, Any]], int, int, str | None, str | None]:
        validated_sort_by = _validate_sort_field(sort_by)
        validated_sort_order = sort_order.strip().upper()
        if validated_sort_order not in ("ASC", "DESC"):
            raise ValueError(f"FDIC sort_order must be 'ASC' or 'DESC'; got '{sort_order}'.")

        eff_limit = self.page_size if page_size is None else int(page_size)
        if eff_limit < 1 or eff_limit > FDIC_MAX_PAGE_LIMIT:
            raise ValueError(f"FDIC limit must be between 1 and {FDIC_MAX_PAGE_LIMIT}.")

        url = f"{self.base_url}/{endpoint_path.lstrip('/')}"
        records: list[dict[str, Any]] = []
        offset = 0
        pages_fetched = 0
        reported_total = 0
        index_name: str | None = None
        index_ts: str | None = None

        while True:
            req_limit = eff_limit
            if max_records is not None:
                remaining_budget = max_records - len(records)
                if remaining_budget <= 0:
                    break
                req_limit = min(req_limit, remaining_budget)

            params: dict[str, Any] = {
                "fields": fields,
                "sort_by": validated_sort_by,
                "sort_order": validated_sort_order,
                "limit": req_limit,
                "offset": offset,
            }
            if filters:
                params["filters"] = filters

            payload = self._http.get_json(url, params=params)
            if not isinstance(payload, Mapping) or "data" not in payload:
                raise PublicApiError(
                    f"Unexpected FDIC JSON envelope from {url}: missing 'data' array.",
                    url=url,
                )
            data_items = payload.get("data")
            if not isinstance(data_items, list):
                raise PublicApiError(
                    f"Unexpected FDIC JSON envelope from {url}: 'data' is not a list.",
                    url=url,
                )

            meta = payload.get("meta")
            if isinstance(meta, Mapping):
                if meta.get("total") is not None:
                    reported_total = int(meta["total"])
                idx_meta = meta.get("index")
                if isinstance(idx_meta, Mapping):
                    index_name = str(idx_meta.get("name") or "") or index_name
                    index_ts = str(idx_meta.get("createTimestamp") or "") or index_ts

            pages_fetched += 1
            if not data_items:
                break

            for wrapper in data_items:
                raw_data = wrapper.get("data") if isinstance(wrapper, Mapping) else None
                if isinstance(raw_data, Mapping):
                    records.append(_extract_bronze_record(raw_data, field_map))

            offset += len(data_items)
            if max_records is not None and len(records) >= max_records:
                break
            if len(data_items) < req_limit:
                break
            if reported_total > 0 and offset >= reported_total:
                break

        return records, reported_total, pages_fetched, index_name, index_ts

    def fetch_institutions(
        self,
        *,
        certs: Sequence[int | str] | None = None,
        updated_since: date | datetime | str | None = None,
        active_only: bool = False,
        extra_filters: str | None = None,
        sort_order: str = "ASC",
        page_size: int | None = None,
        max_records: int | None = None,
    ) -> FdicEndpointFetchPayload:
        """Fetch FDIC insured institution directory records sorted deterministically by `CERT`."""
        flt = build_institutions_filter(
            certs=certs,
            updated_since=updated_since,
            active_only=active_only,
            extra_filters=extra_filters,
        )
        records, total, pages, idx_name, idx_ts = self._paginate_endpoint(
            "institutions",
            filters=flt,
            fields=FDIC_INSTITUTIONS_API_FIELDS,
            sort_by="CERT",
            sort_order=sort_order,
            field_map=FDIC_INSTITUTIONS_FIELD_MAP,
            page_size=page_size,
            max_records=max_records,
        )
        wm_to, wm_cursor = compute_institutions_watermark(
            [r.get("dateupdt") for r in records]
        )
        return FdicEndpointFetchPayload(
            records=records,
            rows_fetched=len(records),
            reported_total=total,
            pages_fetched=pages,
            filters_applied=flt,
            index_name=idx_name,
            index_create_timestamp=idx_ts,
            watermark_to=wm_to,
            watermark_cursor=wm_cursor,
        )

    def fetch_financials(
        self,
        *,
        certs: Sequence[int | str] | None = None,
        start_repdte: date | datetime | str | int | None = DEFAULT_FDIC_START_REPDTE,
        end_repdte: date | datetime | str | int | None = None,
        active_only: bool = False,
        extra_filters: str | None = None,
        sort_order: str = "ASC",
        page_size: int | None = None,
        max_records: int | None = None,
    ) -> FdicEndpointFetchPayload:
        """Fetch FDIC quarterly Call Report financial records sorted deterministically by `REPDTE`."""
        flt = build_financials_filter(
            certs=certs,
            start_repdte=start_repdte,
            end_repdte=end_repdte,
            active_only=active_only,
            extra_filters=extra_filters,
        )
        records, total, pages, idx_name, idx_ts = self._paginate_endpoint(
            "financials",
            filters=flt,
            fields=FDIC_FINANCIALS_API_FIELDS,
            sort_by="REPDTE",
            sort_order=sort_order,
            field_map=FDIC_FINANCIALS_FIELD_MAP,
            page_size=page_size,
            max_records=max_records,
        )
        wm_to, wm_cursor = compute_financials_watermark(
            [r.get("repdte") for r in records]
        )
        return FdicEndpointFetchPayload(
            records=records,
            rows_fetched=len(records),
            reported_total=total,
            pages_fetched=pages,
            filters_applied=flt,
            index_name=idx_name,
            index_create_timestamp=idx_ts,
            watermark_to=wm_to,
            watermark_cursor=wm_cursor,
        )

    def fetch_sync_payloads(
        self,
        *,
        incremental: bool = True,
        institutions_watermark: datetime | None = None,
        institutions_lookback_days: int = 14,
        institutions_populated: bool = False,
        financials_watermark: datetime | None = None,
        financials_lookback_days: int = 365,
        start_repdte: date | datetime | str | int | None = DEFAULT_FDIC_START_REPDTE,
        end_repdte: date | datetime | str | int | None = None,
        certs: Sequence[int | str] | None = None,
        active_only: bool = False,
        institutions_extra_filters: str | None = None,
        financials_extra_filters: str | None = None,
        page_size: int | None = None,
        max_records: int | None = None,
    ) -> FdicSyncBatchPayloads:
        """Fetch coordinated Bronze payloads for `fdic_institutions` and `fdic_financials`."""
        inst_since: date | None = None
        if incremental and institutions_watermark is not None and institutions_populated:
            wm_dt = (
                institutions_watermark.astimezone(timezone.utc).date()
                if institutions_watermark.tzinfo is not None
                else institutions_watermark.date()
            )
            inst_since = wm_dt - timedelta(days=max(0, int(institutions_lookback_days)))

        fin_start: date | datetime | str | int | None = start_repdte
        if incremental and financials_watermark is not None:
            fin_wm_dt = (
                financials_watermark.astimezone(timezone.utc).date()
                if financials_watermark.tzinfo is not None
                else financials_watermark.date()
            )
            lookback_cutoff = fin_wm_dt - timedelta(days=max(0, int(financials_lookback_days)))
            if start_repdte is not None:
                parsed_floor = parse_fdic_date_string(start_repdte)
                fin_start = max(lookback_cutoff, parsed_floor) if parsed_floor else lookback_cutoff
            else:
                fin_start = lookback_cutoff

        inst_payload = self.fetch_institutions(
            certs=certs,
            updated_since=inst_since,
            active_only=active_only,
            extra_filters=institutions_extra_filters,
            page_size=page_size,
            max_records=max_records,
        )
        fin_payload = self.fetch_financials(
            certs=certs,
            start_repdte=fin_start,
            end_repdte=end_repdte,
            active_only=active_only,
            extra_filters=financials_extra_filters,
            page_size=page_size,
            max_records=max_records,
        )
        return FdicSyncBatchPayloads(
            institutions=inst_payload,
            financials=fin_payload,
        )
