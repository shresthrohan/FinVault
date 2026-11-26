"""CFPB Consumer Complaint Database public domain adapter and Bronze/Silver ingestion workflow."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

import pandas as pd
import psycopg

from ingestion.adapters import (
    PublicFetchResult,
    register_domain_adapter,
    register_source_validator,
)
from ingestion.batch_manager import BatchManager
from ingestion.clients.cfpb import (
    DEFAULT_CFPB_INITIAL_DAYS,
    DEFAULT_CFPB_LOOKBACK_DAYS,
    DEFAULT_CFPB_MAX_RECORDS,
    CfpbApiClient,
    compute_cfpb_watermark,
    parse_search_after_cursor,
    resolve_cfpb_date_window,
)
from ingestion.config import Settings, get_settings
from ingestion.public_ingestor import (
    PublicBronzeLoadResult,
    PublicSilverLoadResult,
    fetch_public_bronze_batch_dataframe,
    ingest_api_records_to_bronze,
    validate_and_load_public_silver,
)
from ingestion.sources.public_schemas import PUBLIC_WATERMARK_COLUMNS
from ingestion.validators.cfpb_rules import validate_cfpb_complaints
from ingestion.validators.rules import ValidationOutcome


@dataclass(frozen=True)
class CfpbSourceRunSummary:
    """Combined Bronze + Silver metrics and pending watermark state for `cfpb_complaints`."""

    source_name: str
    batch_id: str
    status: str
    skipped_duplicate: bool
    rows_fetched: int
    rows_received: int
    rows_loaded: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int
    rows_updated: int
    rows_unchanged: int
    duplicate_count: int
    late_arrival_count: int
    quality_score_pct: float
    watermark_from: datetime | None
    watermark_to: datetime | None
    watermark_cursor: str | None
    next_search_after: str | None = None


@dataclass(frozen=True)
class CfpbIngestionRunResult:
    """Complete execution summary for the CFPB Consumer Complaints domain pipeline."""

    complaints: CfpbSourceRunSummary
    watermarks_committed: bool

    @property
    def rows_fetched(self) -> int:
        return self.complaints.rows_fetched

    @property
    def rows_received(self) -> int:
        return self.complaints.rows_received

    @property
    def rows_loaded(self) -> int:
        return self.complaints.rows_loaded

    @property
    def rows_accepted(self) -> int:
        return self.complaints.rows_accepted

    @property
    def rows_rejected(self) -> int:
        return self.complaints.rows_rejected

    @property
    def rows_inserted(self) -> int:
        return self.complaints.rows_inserted

    @property
    def rows_updated(self) -> int:
        return self.complaints.rows_updated

    @property
    def rows_unchanged(self) -> int:
        return self.complaints.rows_unchanged


def _normalize_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _cursor_sort_key(
    wm_dt: datetime | None,
    cursor: str | None,
) -> tuple[int, str] | None:
    if cursor:
        try:
            parsed = parse_search_after_cursor(cursor)
            if parsed is not None:
                return parsed
        except ValueError:
            pass
    norm_dt = _normalize_utc(wm_dt)
    if norm_dt is None:
        return None
    return (int(round(norm_dt.timestamp() * 1000)), "")


def _monotonic_cfpb_watermark(
    candidate_wm: datetime | None,
    candidate_cursor: str | None,
    existing_wm: datetime | None,
    existing_cursor: str | None,
) -> tuple[datetime | None, str | None]:
    """Ensure out-of-order/late CFPB batches never regress committed watermarks or cursors."""
    cand_utc = _normalize_utc(candidate_wm)
    exist_utc = _normalize_utc(existing_wm)
    if cand_utc is None and candidate_cursor is None:
        return exist_utc, existing_cursor
    if exist_utc is None and existing_cursor is None:
        return cand_utc, candidate_cursor

    cand_key = _cursor_sort_key(cand_utc, candidate_cursor)
    exist_key = _cursor_sort_key(exist_utc, existing_cursor)
    if cand_key is None:
        return exist_utc, existing_cursor
    if exist_key is not None and exist_key > cand_key:
        return exist_utc, existing_cursor
    return cand_utc, candidate_cursor


def _accepted_watermark_for_cfpb(
    accepted_df: pd.DataFrame,
    existing_wm: datetime | None,
    existing_cursor: str | None,
) -> tuple[datetime | None, str | None]:
    """Compute candidate watermark strictly from accepted Silver rows (never poisoned by rejected rows)."""
    if accepted_df.empty:
        return _normalize_utc(existing_wm), existing_cursor

    pairs = list(
        zip(
            accepted_df["date_received"].tolist(),
            accepted_df["complaint_id"].tolist(),
        )
    )
    cand_wm, cand_cursor = compute_cfpb_watermark(pairs)
    return _monotonic_cfpb_watermark(cand_wm, cand_cursor, existing_wm, existing_cursor)


def commit_cfpb_watermarks(
    conn: psycopg.Connection,
    run_result: CfpbIngestionRunResult,
    *,
    batch_manager: BatchManager | None = None,
    lookback_days: int | None = None,
) -> None:
    """Commit CFPB `date_received` watermark and `search_after` cursor after Silver/dbt checks pass."""
    summary = run_result.complaints
    if summary.status not in ("SUCCEEDED", "PARTIALLY_SUCCEEDED", "DUPLICATE_SKIPPED"):
        return
    if summary.watermark_to is None and summary.watermark_cursor is None:
        return

    mgr = batch_manager or BatchManager()
    existing_wm, _, saved_lb = mgr.get_watermark_state(conn, summary.source_name)
    if lookback_days is not None:
        effective_lb = int(lookback_days)
    elif existing_wm is None:
        effective_lb = DEFAULT_CFPB_LOOKBACK_DAYS
    else:
        effective_lb = saved_lb

    mgr.commit_watermark(
        conn=conn,
        source_name=summary.source_name,
        watermark_column=PUBLIC_WATERMARK_COLUMNS[summary.source_name],
        watermark_value=summary.watermark_to,
        batch_id=summary.batch_id,
        lookback_days=effective_lb,
        watermark_cursor=summary.watermark_cursor,
    )
    conn.commit()


class CfpbAdapter:
    """Domain adapter orchestrating the CFPB `cfpb_complaints` public API pipeline."""

    domain: str = "cfpb"
    dag_id: str = "finvault_cfpb_pipeline"
    dbt_tag: str = "cfpb"
    sources: tuple[str, ...] = ("cfpb_complaints",)

    def fetch(
        self,
        settings: Settings,
        conn: psycopg.Connection,
        *,
        incremental: bool = True,
        **options: Any,
    ) -> list[PublicFetchResult]:
        """Fetch raw CFPB complaints using 21-day rolling lookback or explicit cursor resume."""
        mgr: BatchManager = options.get("batch_manager") or BatchManager()
        existing_wm, existing_cursor, saved_lb = mgr.get_watermark_state(conn, "cfpb_complaints")

        if options.get("lookback_days") is not None:
            lookback_days = int(options["lookback_days"])
        elif existing_wm is None:
            lookback_days = DEFAULT_CFPB_LOOKBACK_DAYS
        else:
            lookback_days = saved_lb

        initial_days = int(
            options.get(
                "initial_days",
                getattr(settings, "cfpb_initial_days", DEFAULT_CFPB_INITIAL_DAYS),
            )
        )
        max_records_opt = (
            options["max_records"]
            if "max_records" in options
            else getattr(settings, "cfpb_max_records", DEFAULT_CFPB_MAX_RECORDS)
        )
        page_size: int | None = options.get("page_size")
        company: str | Sequence[str] | None = options.get("company")
        product: str | None = options.get("product")
        state: str | None = options.get("state")
        has_narrative: bool | None = options.get("has_narrative")
        search_term: str | None = options.get("search_term")
        sort: str = str(options.get("sort", "created_date_asc"))
        deduplicate_across_pages: bool = bool(options.get("deduplicate_across_pages", True))

        resume_cursor: str | None = options.get("resume_search_after")
        if resume_cursor is None and bool(options.get("use_saved_cursor", False)):
            resume_cursor = existing_cursor

        min_iso, max_iso, wm_from_utc = resolve_cfpb_date_window(
            incremental=incremental,
            watermark_value=existing_wm if incremental else None,
            lookback_days=lookback_days,
            initial_days=initial_days,
            date_received_min=options.get("date_received_min"),
            date_received_max=options.get("date_received_max"),
            resume_search_after=resume_cursor,
        )

        provided_client: CfpbApiClient | None = options.get("client")
        timeout_sec = float(getattr(settings, "http_timeout_seconds", 30.0))

        def _do_fetch(cfpb_client: CfpbApiClient) -> Any:
            return cfpb_client.fetch_complaints(
                date_received_min=min_iso,
                date_received_max=max_iso,
                company=company,
                product=product,
                state=state,
                has_narrative=has_narrative,
                search_term=search_term,
                sort=sort,
                page_size=page_size,
                max_records=max_records_opt,
                resume_search_after=resume_cursor,
                deduplicate_across_pages=deduplicate_across_pages,
            )

        if provided_client is not None:
            payload = _do_fetch(provided_client)
        else:
            with CfpbApiClient(timeout_seconds=timeout_sec) as live_client:
                payload = _do_fetch(live_client)

        return [
            PublicFetchResult(
                source_name="cfpb_complaints",
                source_endpoint=payload.source_endpoint,
                records=payload.records,
                rows_fetched=payload.rows_fetched,
                watermark_from=wm_from_utc,
                watermark_to=payload.watermark_to,
                watermark_cursor=payload.watermark_cursor,
                metadata={
                    "reported_total": payload.reported_total,
                    "pages_fetched": payload.pages_fetched,
                    "duplicates_skipped": payload.duplicates_skipped,
                    "date_received_min": payload.date_received_min,
                    "date_received_max": payload.date_received_max,
                    "resume_search_after": payload.resume_search_after,
                    "next_search_after": payload.next_search_after,
                    "license": payload.license_name,
                    "last_updated": payload.last_updated,
                    "last_indexed": payload.last_indexed,
                },
            )
        ]

    def validate(
        self,
        source_name: str,
        bronze_df: pd.DataFrame,
        batch_id: str,
        conn: psycopg.Connection,
        watermark_cutoff: datetime | None = None,
    ) -> ValidationOutcome:
        """Validate a Bronze `cfpb_complaints` DataFrame into Silver rows and Quarantine ERRORs."""
        if source_name != "cfpb_complaints":
            raise ValueError(f"Unsupported CFPB source_name '{source_name}'.")
        return validate_cfpb_complaints(bronze_df, batch_id, conn, watermark_cutoff)

    def ingest(
        self,
        conn: psycopg.Connection,
        *,
        settings: Settings | None = None,
        incremental: bool = True,
        commit_watermarks: bool = False,
        force: bool = False,
        lookback_days: int | None = None,
        initial_days: int | None = None,
        date_received_min: date | datetime | str | None = None,
        date_received_max: date | datetime | str | None = None,
        company: str | Sequence[str] | None = None,
        product: str | None = None,
        state: str | None = None,
        has_narrative: bool | None = None,
        search_term: str | None = None,
        sort: str = "created_date_asc",
        page_size: int | None = None,
        max_records: int | None = None,
        resume_search_after: str | None = None,
        use_saved_cursor: bool = False,
        deduplicate_across_pages: bool = True,
        pipeline_run_id: str | None = None,
        client: CfpbApiClient | None = None,
        batch_manager: BatchManager | None = None,
    ) -> CfpbIngestionRunResult:
        """Execute end-to-end CFPB fetch -> Bronze -> Silver/Quarantine.

        Defaults `commit_watermarks=False` so full pipeline orchestration commits watermarks
        ONLY after downstream `dbt test` passes.
        """
        cfg = settings or get_settings()
        mgr = batch_manager or BatchManager()

        fetch_kwargs: dict[str, Any] = {
            "batch_manager": mgr,
            "lookback_days": lookback_days,
            "date_received_min": date_received_min,
            "date_received_max": date_received_max,
            "company": company,
            "product": product,
            "state": state,
            "has_narrative": has_narrative,
            "search_term": search_term,
            "sort": sort,
            "page_size": page_size,
            "resume_search_after": resume_search_after,
            "use_saved_cursor": use_saved_cursor,
            "deduplicate_across_pages": deduplicate_across_pages,
            "client": client,
        }
        if initial_days is not None:
            fetch_kwargs["initial_days"] = initial_days
        if max_records is not None:
            fetch_kwargs["max_records"] = max_records

        fetch_res = self.fetch(cfg, conn, incremental=incremental, **fetch_kwargs)[0]
        existing_wm, existing_cursor, _ = mgr.get_watermark_state(conn, "cfpb_complaints")
        next_cursor = fetch_res.metadata.get("next_search_after")

        bronze_res: PublicBronzeLoadResult = ingest_api_records_to_bronze(
            conn,
            fetch_res.source_name,
            fetch_res.records,
            source_endpoint=fetch_res.source_endpoint,
            batch_manager=mgr,
            pipeline_run_id=pipeline_run_id,
            incremental=incremental,
            watermark_from=fetch_res.watermark_from,
            watermark_to=fetch_res.watermark_to,
            watermark_cursor=fetch_res.watermark_cursor,
            rows_fetched=fetch_res.rows_fetched,
            force=force,
        )

        if bronze_res.skipped_duplicate:
            dup_wm_to, dup_cursor = _monotonic_cfpb_watermark(
                bronze_res.watermark_to or fetch_res.watermark_to,
                fetch_res.watermark_cursor,
                existing_wm,
                existing_cursor,
            )
            dup_summary = CfpbSourceRunSummary(
                source_name=fetch_res.source_name,
                batch_id=bronze_res.batch_id,
                status="DUPLICATE_SKIPPED",
                skipped_duplicate=True,
                rows_fetched=bronze_res.rows_fetched,
                rows_received=bronze_res.rows_received,
                rows_loaded=0,
                rows_accepted=0,
                rows_rejected=0,
                rows_inserted=0,
                rows_updated=0,
                rows_unchanged=0,
                duplicate_count=0,
                late_arrival_count=0,
                quality_score_pct=100.0,
                watermark_from=fetch_res.watermark_from,
                watermark_to=dup_wm_to,
                watermark_cursor=dup_cursor,
                next_search_after=next_cursor,
            )
            dup_result = CfpbIngestionRunResult(
                complaints=dup_summary,
                watermarks_committed=commit_watermarks,
            )
            if commit_watermarks:
                commit_cfpb_watermarks(
                    conn,
                    dup_result,
                    batch_manager=mgr,
                    lookback_days=lookback_days,
                )
            return dup_result

        try:
            raw_df = fetch_public_bronze_batch_dataframe(
                conn,
                fetch_res.source_name,
                bronze_res.batch_id,
            )
            outcome = self.validate(
                fetch_res.source_name,
                raw_df,
                bronze_res.batch_id,
                conn,
                existing_wm,
            )
            accepted_wm_to, accepted_cursor = _accepted_watermark_for_cfpb(
                outcome.accepted_df,
                existing_wm,
                existing_cursor,
            )
        except Exception as exc:
            conn.rollback()
            mgr.mark_failed(
                conn,
                bronze_res.batch_id,
                f"CFPB Silver validation failed: {exc}",
            )
            conn.commit()
            raise

        silver_res: PublicSilverLoadResult = validate_and_load_public_silver(
            conn,
            fetch_res.source_name,
            bronze_res.batch_id,
            precomputed_outcome=outcome,
            batch_manager=mgr,
            commit_watermark=False,
            watermark_to_override=accepted_wm_to,
            watermark_cursor=accepted_cursor,
        )

        summary = CfpbSourceRunSummary(
            source_name=fetch_res.source_name,
            batch_id=bronze_res.batch_id,
            status=silver_res.status,
            skipped_duplicate=False,
            rows_fetched=bronze_res.rows_fetched,
            rows_received=silver_res.rows_received,
            rows_loaded=bronze_res.rows_loaded,
            rows_accepted=silver_res.rows_accepted,
            rows_rejected=silver_res.rows_rejected,
            rows_inserted=silver_res.rows_inserted,
            rows_updated=silver_res.rows_updated,
            rows_unchanged=silver_res.rows_unchanged,
            duplicate_count=silver_res.duplicate_count,
            late_arrival_count=silver_res.late_arrival_count,
            quality_score_pct=silver_res.quality_score_pct,
            watermark_from=fetch_res.watermark_from,
            watermark_to=accepted_wm_to,
            watermark_cursor=accepted_cursor,
            next_search_after=next_cursor,
        )
        result = CfpbIngestionRunResult(
            complaints=summary,
            watermarks_committed=commit_watermarks,
        )
        if commit_watermarks:
            commit_cfpb_watermarks(
                conn,
                result,
                batch_manager=mgr,
                lookback_days=lookback_days,
            )
        return result


ADAPTER = CfpbAdapter()
register_domain_adapter(ADAPTER)
register_source_validator("cfpb_complaints", validate_cfpb_complaints)


def run_cfpb_ingestion(
    conn: psycopg.Connection,
    **kwargs: Any,
) -> CfpbIngestionRunResult:
    """Convenience entrypoint delegating to `ADAPTER.ingest(...)`."""
    return ADAPTER.ingest(conn, **kwargs)


__all__ = [
    "ADAPTER",
    "CfpbAdapter",
    "CfpbIngestionRunResult",
    "CfpbSourceRunSummary",
    "commit_cfpb_watermarks",
    "run_cfpb_ingestion",
]
