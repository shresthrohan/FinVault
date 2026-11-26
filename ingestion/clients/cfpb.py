"""Keyless CFPB Consumer Complaint Database API client with search_after cursor pagination."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import logging
from typing import Any

import pandas as pd

from ingestion.http_client import PublicApiError, ResilientHttpClient
from ingestion.public_ingestor import RAW_PAYLOAD_KEY
from ingestion.sources.public_schemas import CFPB_COMPLAINTS_SCHEMA

logger = logging.getLogger(__name__)

CFPB_COMPLAINTS_API_URL = (
    "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
)

# Conservative <= 2 req/s fair-access spacing against CFPB's OpenSearch backend.
CFPB_MIN_INTERVAL_SECONDS = 0.5
CFPB_MAX_PAGE_SIZE = 1000
CFPB_API_WINDOW_HARD_MAX = 10_000

DEFAULT_CFPB_USER_AGENT = "FinVaultWarehouse/1.0 (CFPB Consumer Complaint Public Data Client)"
DEFAULT_CFPB_INITIAL_DAYS = 30
DEFAULT_CFPB_LOOKBACK_DAYS = 21
DEFAULT_CFPB_MAX_RECORDS = 2000

ALLOWED_CFPB_SORTS: frozenset[str] = frozenset({"created_date_asc", "created_date_desc"})
CFPB_BRONZE_FIELDS: tuple[str, ...] = CFPB_COMPLAINTS_SCHEMA.column_names


@dataclass(frozen=True)
class CfpbFetchPayload:
    """Paginated raw Bronze records, cursor state, and metadata returned by CFPB search API."""

    records: list[dict[str, Any]]
    rows_fetched: int
    duplicates_skipped: int
    reported_total: int
    pages_fetched: int
    source_endpoint: str
    date_received_min: str | None
    date_received_max: str | None
    resume_search_after: str | None
    next_search_after: str | None
    watermark_to: datetime | None
    watermark_cursor: str | None
    license_name: str | None = None
    last_updated: str | None = None
    last_indexed: str | None = None


def _coerce_iso_date_str(value: date | datetime | str | None, param_name: str) -> str | None:
    """Normalize a date/datetime/YYYY-MM-DD string into an ISO `YYYY-MM-DD` query value."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt_utc = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt_utc.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    cleaned = str(value).strip()
    if not cleaned:
        return None
    try:
        parsed = date.fromisoformat(cleaned[:10])
    except ValueError as exc:
        raise ValueError(
            f"Invalid CFPB {param_name}={value!r}; expected YYYY-MM-DD date."
        ) from exc
    return parsed.isoformat()


def format_search_after_cursor(sort_values: Sequence[Any]) -> str:
    """Format a CFPB OpenSearch hit `sort` pair `[epoch_ms, complaint_id]` as `<epoch_ms>_<complaint_id>`."""
    if not isinstance(sort_values, Sequence) or isinstance(sort_values, (str, bytes)) or len(sort_values) < 2:
        raise ValueError(
            f"CFPB sort array must contain [epoch_ms, complaint_id]; got {sort_values!r}."
        )
    try:
        epoch_ms = int(sort_values[0])
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"CFPB sort[0] must be an integer epoch millisecond value; got {sort_values[0]!r}."
        ) from exc
    if epoch_ms < 0:
        raise ValueError(f"CFPB sort[0] epoch_ms must be >= 0; got {epoch_ms}.")

    complaint_id = "" if sort_values[1] is None else str(sort_values[1]).strip()
    if not complaint_id or len(complaint_id) > 64:
        raise ValueError(
            f"CFPB sort[1] complaint_id must be a non-empty string <= 64 chars; got {sort_values[1]!r}."
        )
    return f"{epoch_ms}_{complaint_id}"


def parse_search_after_cursor(cursor: str | None) -> tuple[int, str] | None:
    """Parse and validate a `<epoch_ms>_<complaint_id>` cursor token (preserving `_` inside IDs)."""
    if cursor is None:
        return None
    cleaned = str(cursor).strip()
    if not cleaned:
        return None
    if "_" not in cleaned:
        raise ValueError(
            f"Invalid CFPB search_after cursor {cursor!r}; expected '<epoch_ms>_<complaint_id>'."
        )
    epoch_part, id_part = cleaned.split("_", 1)
    id_trimmed = id_part.strip()
    try:
        epoch_ms = int(epoch_part)
    except ValueError as exc:
        raise ValueError(
            f"Invalid epoch_ms in CFPB search_after cursor {cursor!r}."
        ) from exc
    if epoch_ms < 0 or not id_trimmed or len(id_trimmed) > 64:
        raise ValueError(
            f"Invalid CFPB search_after cursor components in {cursor!r}."
        )
    return epoch_ms, id_trimmed


def parse_cfpb_timestamp_utc(value: datetime | date | str | None) -> datetime | None:
    """Parse a CFPB timestamp string (including `.000Z` milliseconds) into a UTC `datetime`."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    cleaned = str(value).strip()
    if not cleaned:
        return None
    ts = pd.to_datetime(cleaned, utc=True, errors="coerce", format="ISO8601")
    if pd.isna(ts):
        ts = pd.to_datetime(cleaned, utc=True, errors="coerce")
    if pd.isna(ts):
        return None
    return ts.to_pydatetime()


def compute_cfpb_watermark(
    observations: Sequence[tuple[datetime | date | str | None, str | None]],
) -> tuple[datetime | None, str | None]:
    """Compute `(max_date_received_utc, '<epoch_ms>_<complaint_id>')` from valid CFPB rows."""
    best_key: tuple[int, str] | None = None
    best_dt: datetime | None = None

    for raw_dt, raw_cid in observations:
        cid = "" if raw_cid is None else str(raw_cid).strip()
        if not cid or len(cid) > 64:
            continue
        parsed_dt = parse_cfpb_timestamp_utc(raw_dt)
        if parsed_dt is None:
            continue
        epoch_ms = int(round(parsed_dt.timestamp() * 1000))
        cand_key = (epoch_ms, cid)
        if best_key is None or cand_key > best_key:
            best_key = cand_key
            best_dt = parsed_dt

    if best_key is None or best_dt is None:
        return None, None
    return best_dt, f"{best_key[0]}_{best_key[1]}"


def resolve_cfpb_date_window(
    *,
    incremental: bool = True,
    watermark_value: datetime | None = None,
    lookback_days: int = DEFAULT_CFPB_LOOKBACK_DAYS,
    initial_days: int = DEFAULT_CFPB_INITIAL_DAYS,
    date_received_min: date | datetime | str | None = None,
    date_received_max: date | datetime | str | None = None,
    resume_search_after: str | None = None,
    now_utc: datetime | None = None,
) -> tuple[str | None, str | None, datetime | None]:
    """Resolve `(min_date_iso, max_date_iso, effective_watermark_from_utc)` for CFPB queries."""
    explicit_min = _coerce_iso_date_str(date_received_min, "date_received_min")
    explicit_max = _coerce_iso_date_str(date_received_max, "date_received_max")
    wm_from_utc: datetime | None = None

    if explicit_min is not None:
        min_iso = explicit_min
        parsed_min = date.fromisoformat(min_iso)
        wm_from_utc = datetime(parsed_min.year, parsed_min.month, parsed_min.day, tzinfo=timezone.utc)
    elif resume_search_after:
        parsed_cursor = parse_search_after_cursor(resume_search_after)
        if parsed_cursor is not None:
            cursor_dt = datetime.fromtimestamp(parsed_cursor[0] / 1000.0, tz=timezone.utc)
            min_iso = cursor_dt.date().isoformat()
            wm_from_utc = cursor_dt
        else:
            min_iso = None
    elif incremental and watermark_value is not None:
        wm_utc = (
            watermark_value.astimezone(timezone.utc)
            if watermark_value.tzinfo is not None
            else watermark_value.replace(tzinfo=timezone.utc)
        )
        effective_lb = max(0, int(lookback_days))
        cutoff_dt = wm_utc - timedelta(days=effective_lb)
        min_iso = cutoff_dt.date().isoformat()
        wm_from_utc = cutoff_dt
    elif initial_days is not None and int(initial_days) > 0:
        ref_now = now_utc or datetime.now(timezone.utc)
        start_dt = ref_now - timedelta(days=int(initial_days))
        min_iso = start_dt.date().isoformat()
        wm_from_utc = datetime(start_dt.year, start_dt.month, start_dt.day, tzinfo=timezone.utc)
    else:
        min_iso = None

    if min_iso is not None and explicit_max is not None and min_iso > explicit_max:
        raise ValueError(
            f"CFPB date_received_min ({min_iso}) cannot exceed date_received_max ({explicit_max})."
        )
    return min_iso, explicit_max, wm_from_utc


def _extract_cfpb_bronze_record(hit: Mapping[str, Any]) -> dict[str, Any]:
    """Extract the 18 Bronze columns + immutable `_raw_payload` from a single OpenSearch hit."""
    raw_source = hit.get("_source")
    if not isinstance(raw_source, Mapping):
        raw_source = {}

    row: dict[str, Any] = {col: raw_source.get(col) for col in CFPB_BRONZE_FIELDS}
    if row.get("complaint_id") is None and hit.get("_id") is not None:
        row["complaint_id"] = hit.get("_id")

    payload_copy = dict(raw_source)
    if "complaint_id" not in payload_copy and row.get("complaint_id") is not None:
        payload_copy["complaint_id"] = row["complaint_id"]
    row[RAW_PAYLOAD_KEY] = payload_copy
    return row


def _build_canonical_endpoint_descriptor(
    base_url: str,
    *,
    sort: str,
    date_received_min: str | None,
    date_received_max: str | None,
    company: Sequence[str] | None,
    product: str | None,
    state: str | None,
    resume_search_after: str | None,
) -> str:
    parts: list[str] = ["no_aggs=true", f"sort={sort}"]
    if date_received_min:
        parts.append(f"date_received_min={date_received_min}")
    if date_received_max:
        parts.append(f"date_received_max={date_received_max}")
    if company:
        parts.append(f"company={','.join(company)}")
    if product:
        parts.append(f"product={product}")
    if state:
        parts.append(f"state={state}")
    if resume_search_after:
        parts.append(f"resume_search_after={resume_search_after}")
    return f"{base_url}?{'&'.join(parts)}"


class CfpbApiClient:
    """Synchronous client for the keyless CFPB Consumer Complaint Database search API."""

    def __init__(
        self,
        *,
        base_url: str = CFPB_COMPLAINTS_API_URL,
        user_agent: str = DEFAULT_CFPB_USER_AGENT,
        timeout_seconds: float = 30.0,
        min_interval_seconds: float = CFPB_MIN_INTERVAL_SECONDS,
        max_retries: int = 3,
        page_size: int = CFPB_MAX_PAGE_SIZE,
        http_client: ResilientHttpClient | None = None,
    ) -> None:
        if page_size < 1 or page_size > CFPB_MAX_PAGE_SIZE:
            raise ValueError(
                f"CFPB page_size must be between 1 and {CFPB_MAX_PAGE_SIZE}; got {page_size}."
            )
        self.base_url = base_url
        self.page_size = int(page_size)
        self._owns_client = http_client is None
        if http_client is not None:
            self._http = http_client
        else:
            effective_interval = max(CFPB_MIN_INTERVAL_SECONDS, float(min_interval_seconds))
            cleaned_ua = (user_agent or DEFAULT_CFPB_USER_AGENT).strip()
            if not cleaned_ua:
                cleaned_ua = DEFAULT_CFPB_USER_AGENT
            self._http = ResilientHttpClient(
                headers={
                    "User-Agent": cleaned_ua,
                    "Accept": "application/json",
                },
                timeout_seconds=timeout_seconds,
                min_interval_seconds=effective_interval,
                max_retries=max_retries,
            )

    def __enter__(self) -> CfpbApiClient:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._http.close()

    def fetch_complaints(
        self,
        *,
        date_received_min: date | datetime | str | None = None,
        date_received_max: date | datetime | str | None = None,
        company: str | Sequence[str] | None = None,
        product: str | None = None,
        state: str | None = None,
        has_narrative: bool | None = None,
        search_term: str | None = None,
        sort: str = "created_date_asc",
        page_size: int | None = None,
        max_records: int | None = DEFAULT_CFPB_MAX_RECORDS,
        resume_search_after: str | None = None,
        deduplicate_across_pages: bool = True,
        extra_params: Mapping[str, Any] | None = None,
    ) -> CfpbFetchPayload:
        """Fetch CFPB complaint records using deterministic `search_after` cursor pagination.

        Never uses standalone `frm` offset pagination (which silently loops on CFPB's OpenSearch
        gateway) and always passes `no_aggs=true` to avoid expensive 19M-row bucket aggregations.
        """
        if sort not in ALLOWED_CFPB_SORTS:
            raise ValueError(
                f"Unsupported CFPB sort={sort!r}; must be one of {sorted(ALLOWED_CFPB_SORTS)}."
            )
        effective_page_size = self.page_size if page_size is None else int(page_size)
        if effective_page_size < 1 or effective_page_size > CFPB_MAX_PAGE_SIZE:
            raise ValueError(
                f"CFPB page_size must be between 1 and {CFPB_MAX_PAGE_SIZE}; got {effective_page_size}."
            )
        if max_records is not None and int(max_records) < 0:
            raise ValueError(f"CFPB max_records must be >= 0 or None; got {max_records}.")

        if extra_params and ("frm" in extra_params or "from" in extra_params):
            raise ValueError(
                "Standalone 'frm'/'from' offset pagination is forbidden on CFPB API; "
                "use resume_search_after cursor pagination."
            )

        min_iso = _coerce_iso_date_str(date_received_min, "date_received_min")
        max_iso = _coerce_iso_date_str(date_received_max, "date_received_max")
        if min_iso is not None and max_iso is not None and min_iso > max_iso:
            raise ValueError(
                f"CFPB date_received_min ({min_iso}) cannot exceed date_received_max ({max_iso})."
            )

        initial_cursor: str | None = None
        if resume_search_after is not None and str(resume_search_after).strip():
            ep_ms, cid = parse_search_after_cursor(resume_search_after)  # type: ignore[misc]
            initial_cursor = f"{ep_ms}_{cid}"

        company_list: list[str] | None = None
        if isinstance(company, str):
            if company.strip():
                company_list = [company.strip()]
        elif isinstance(company, Sequence):
            cleaned_co = [str(c).strip() for c in company if str(c).strip()]
            if cleaned_co:
                company_list = cleaned_co

        endpoint_desc = _build_canonical_endpoint_descriptor(
            self.base_url,
            sort=sort,
            date_received_min=min_iso,
            date_received_max=max_iso,
            company=company_list,
            product=product.strip() if product and product.strip() else None,
            state=state.strip().upper() if state and state.strip() else None,
            resume_search_after=initial_cursor,
        )

        if max_records is not None and int(max_records) == 0:
            return CfpbFetchPayload(
                records=[],
                rows_fetched=0,
                duplicates_skipped=0,
                reported_total=0,
                pages_fetched=0,
                source_endpoint=endpoint_desc,
                date_received_min=min_iso,
                date_received_max=max_iso,
                resume_search_after=initial_cursor,
                next_search_after=initial_cursor,
                watermark_to=None,
                watermark_cursor=None,
            )

        records: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        rows_fetched = 0
        duplicates_skipped = 0
        pages_fetched = 0
        reported_total = 0
        license_name: str | None = None
        last_updated: str | None = None
        last_indexed: str | None = None

        current_cursor: str | None = initial_cursor
        last_processed_cursor: str | None = initial_cursor
        prev_page_dups = 0

        while True:
            if max_records is not None and len(records) >= int(max_records):
                break

            if max_records is not None:
                remaining = int(max_records) - len(records)
                req_size = min(effective_page_size, remaining + prev_page_dups)
                req_size = max(1, req_size)
            else:
                req_size = effective_page_size

            params: dict[str, Any] = {
                "size": req_size,
                "no_aggs": "true",
                "sort": sort,
            }
            if min_iso is not None:
                params["date_received_min"] = min_iso
            if max_iso is not None:
                params["date_received_max"] = max_iso
            if company_list is not None:
                params["company"] = company_list if len(company_list) > 1 else company_list[0]
            if product and product.strip():
                params["product"] = product.strip()
            if state and state.strip():
                params["state"] = state.strip().upper()
            if has_narrative is not None:
                params["has_narrative"] = "true" if has_narrative else "false"
            if search_term and search_term.strip():
                params["search_term"] = search_term.strip()
            if extra_params:
                for k, v in extra_params.items():
                    if v is not None:
                        params[k] = v
            if current_cursor is not None:
                params["search_after"] = current_cursor

            payload = self._http.get_json(self.base_url, params=params)
            if not isinstance(payload, Mapping):
                raise PublicApiError(
                    f"Unexpected non-object JSON payload from CFPB API: {type(payload).__name__}",
                    url=self.base_url,
                )
            if payload.get("timed_out") is True:
                raise PublicApiError(
                    "CFPB OpenSearch query reported timed_out=true.",
                    url=self.base_url,
                )

            pages_fetched += 1
            meta_obj = payload.get("_meta")
            if isinstance(meta_obj, Mapping):
                license_name = meta_obj.get("license") or license_name
                last_updated = meta_obj.get("last_updated") or last_updated
                last_indexed = meta_obj.get("last_indexed") or last_indexed

            hits_wrapper = payload.get("hits")
            if not isinstance(hits_wrapper, Mapping):
                raise PublicApiError(
                    "CFPB API response missing 'hits' envelope.",
                    url=self.base_url,
                )

            total_field = hits_wrapper.get("total")
            if isinstance(total_field, Mapping) and total_field.get("value") is not None:
                reported_total = int(total_field["value"])
            elif isinstance(total_field, int):
                reported_total = total_field

            hits_list = hits_wrapper.get("hits")
            if not isinstance(hits_list, list) or not hits_list:
                break

            prev_page_dups = 0
            page_last_cursor: str | None = None
            stopped_at_max = False

            for hit in hits_list:
                if not isinstance(hit, Mapping):
                    continue
                rows_fetched += 1

                hit_cursor: str | None = None
                sort_arr = hit.get("sort")
                if isinstance(sort_arr, Sequence) and not isinstance(sort_arr, (str, bytes)) and len(sort_arr) >= 2:
                    try:
                        hit_cursor = format_search_after_cursor(sort_arr)
                    except ValueError:
                        hit_cursor = None

                rec = _extract_cfpb_bronze_record(hit)
                raw_cid = rec.get("complaint_id")
                cid_norm = "" if raw_cid is None else str(raw_cid).strip()

                if deduplicate_across_pages and cid_norm:
                    if cid_norm in seen_ids:
                        duplicates_skipped += 1
                        prev_page_dups += 1
                        if hit_cursor is not None:
                            page_last_cursor = hit_cursor
                            last_processed_cursor = hit_cursor
                        continue
                    seen_ids.add(cid_norm)

                records.append(rec)
                if hit_cursor is not None:
                    page_last_cursor = hit_cursor
                    last_processed_cursor = hit_cursor

                if max_records is not None and len(records) >= int(max_records):
                    stopped_at_max = True
                    break

            if stopped_at_max:
                break

            if len(hits_list) < req_size:
                break

            if page_last_cursor is None or page_last_cursor == current_cursor:
                break

            current_cursor = page_last_cursor

        wm_to, wm_cursor = compute_cfpb_watermark(
            [(r.get("date_received"), r.get("complaint_id")) for r in records]
        )
        effective_next_cursor = last_processed_cursor or wm_cursor or initial_cursor

        return CfpbFetchPayload(
            records=records,
            rows_fetched=rows_fetched,
            duplicates_skipped=duplicates_skipped,
            reported_total=reported_total,
            pages_fetched=pages_fetched,
            source_endpoint=endpoint_desc,
            date_received_min=min_iso,
            date_received_max=max_iso,
            resume_search_after=initial_cursor,
            next_search_after=effective_next_cursor,
            watermark_to=wm_to,
            watermark_cursor=wm_cursor,
            license_name=license_name,
            last_updated=last_updated,
            last_indexed=last_indexed,
        )
