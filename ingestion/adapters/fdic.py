"""FDIC BankFind public domain adapter and end-to-end Bronze/Silver ingestion workflow."""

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
from ingestion.clients.fdic import (
    DEFAULT_FDIC_START_REPDTE,
    FDIC_FINANCIALS_URL,
    FDIC_INSTITUTIONS_URL,
    FdicApiClient,
    compute_financials_watermark,
    compute_institutions_watermark,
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
from ingestion.validators.fdic_rules import (
    compute_fdic_standalone_quarterly_flows,
    derive_standalone_quarterly_value,
    validate_fdic_financials,
    validate_fdic_institutions,
)
from ingestion.validators.rules import ValidationOutcome


@dataclass(frozen=True)
class FdicSourceRunSummary:
    """Combined Bronze + Silver metrics and pending watermark state for a single FDIC source."""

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


@dataclass(frozen=True)
class FdicIngestionRunResult:
    """Complete execution summary across `fdic_institutions` and `fdic_financials`."""

    institutions: FdicSourceRunSummary
    financials: FdicSourceRunSummary
    watermarks_committed: bool

    @property
    def rows_fetched(self) -> int:
        return self.institutions.rows_fetched + self.financials.rows_fetched

    @property
    def rows_received(self) -> int:
        return self.institutions.rows_received + self.financials.rows_received

    @property
    def rows_accepted(self) -> int:
        return self.institutions.rows_accepted + self.financials.rows_accepted

    @property
    def rows_rejected(self) -> int:
        return self.institutions.rows_rejected + self.financials.rows_rejected

    @property
    def rows_inserted(self) -> int:
        return self.institutions.rows_inserted + self.financials.rows_inserted

    @property
    def rows_updated(self) -> int:
        return self.institutions.rows_updated + self.financials.rows_updated

    @property
    def rows_unchanged(self) -> int:
        return self.institutions.rows_unchanged + self.financials.rows_unchanged


def _has_populated_institutions(conn: psycopg.Connection) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT EXISTS (SELECT 1 FROM silver.fdic_institutions LIMIT 1);")
        row = cur.fetchone()
        return bool(row and row[0])


def _normalize_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _monotonic_watermark(
    candidate_wm: datetime | None,
    candidate_cursor: str | None,
    existing_wm: datetime | None,
    existing_cursor: str | None,
) -> tuple[datetime | None, str | None]:
    """Ensure out-of-order historical restatements never regress a committed watermark."""
    cand_utc = _normalize_utc(candidate_wm)
    exist_utc = _normalize_utc(existing_wm)
    if cand_utc is None:
        return exist_utc, existing_cursor
    if exist_utc is not None and exist_utc > cand_utc:
        return exist_utc, existing_cursor
    return cand_utc, candidate_cursor


def _accepted_watermark_for_fdic_source(
    source_name: str,
    accepted_df: pd.DataFrame,
    existing_wm: datetime | None,
    existing_cursor: str | None,
) -> tuple[datetime | None, str | None]:
    """Compute candidate watermark strictly from accepted Silver rows (never poisoned by bad rows)."""
    if accepted_df.empty:
        return _normalize_utc(existing_wm), existing_cursor

    if source_name == "fdic_institutions":
        dates = [
            d
            for d in accepted_df["source_updated_date"].tolist()
            if d is not None and not pd.isna(d)
        ]
        cand_wm, cand_cursor = compute_institutions_watermark(dates)
        return _monotonic_watermark(cand_wm, cand_cursor, existing_wm, existing_cursor)

    if source_name == "fdic_financials":
        repdtes = [
            d
            for d in accepted_df["repdte"].tolist()
            if d is not None and not pd.isna(d)
        ]
        cand_wm, cand_cursor = compute_financials_watermark(repdtes)
        return _monotonic_watermark(cand_wm, cand_cursor, existing_wm, existing_cursor)

    return None, None


def commit_fdic_watermarks(
    conn: psycopg.Connection,
    run_result: FdicIngestionRunResult,
    *,
    batch_manager: BatchManager | None = None,
) -> None:
    """Commit FDIC source watermarks after downstream validation / dbt tests succeed."""
    mgr = batch_manager or BatchManager()
    for summary in (run_result.institutions, run_result.financials):
        if summary.status not in ("SUCCEEDED", "PARTIALLY_SUCCEEDED", "DUPLICATE_SKIPPED"):
            continue
        if summary.watermark_to is None and summary.watermark_cursor is None:
            continue
        _, _, saved_lb = mgr.get_watermark_state(conn, summary.source_name)
        mgr.commit_watermark(
            conn=conn,
            source_name=summary.source_name,
            watermark_column=PUBLIC_WATERMARK_COLUMNS[summary.source_name],
            watermark_value=summary.watermark_to,
            batch_id=summary.batch_id,
            lookback_days=saved_lb,
            watermark_cursor=summary.watermark_cursor,
        )
    conn.commit()


def _execute_single_fdic_source(
    conn: psycopg.Connection,
    fetch_res: PublicFetchResult,
    *,
    adapter: FdicAdapter,
    batch_manager: BatchManager,
    pipeline_run_id: str | None,
    incremental: bool,
    commit_watermark: bool,
    force: bool,
) -> FdicSourceRunSummary:
    existing_wm, existing_cursor, _ = batch_manager.get_watermark_state(conn, fetch_res.source_name)

    bronze_res: PublicBronzeLoadResult = ingest_api_records_to_bronze(
        conn,
        fetch_res.source_name,
        fetch_res.records,
        source_endpoint=fetch_res.source_endpoint,
        batch_manager=batch_manager,
        pipeline_run_id=pipeline_run_id,
        incremental=incremental,
        watermark_from=fetch_res.watermark_from,
        watermark_to=fetch_res.watermark_to,
        watermark_cursor=fetch_res.watermark_cursor,
        rows_fetched=fetch_res.rows_fetched,
        force=force,
    )

    if bronze_res.skipped_duplicate:
        dup_wm_to, dup_cursor = _monotonic_watermark(
            bronze_res.watermark_to or fetch_res.watermark_to,
            fetch_res.watermark_cursor,
            existing_wm,
            existing_cursor,
        )
        if commit_watermark and (dup_wm_to is not None or dup_cursor is not None):
            _, _, saved_lb = batch_manager.get_watermark_state(conn, fetch_res.source_name)
            batch_manager.commit_watermark(
                conn=conn,
                source_name=fetch_res.source_name,
                watermark_column=PUBLIC_WATERMARK_COLUMNS[fetch_res.source_name],
                watermark_value=dup_wm_to,
                batch_id=bronze_res.batch_id,
                lookback_days=saved_lb,
                watermark_cursor=dup_cursor,
            )
            conn.commit()
        return FdicSourceRunSummary(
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
        )

    try:
        raw_df = fetch_public_bronze_batch_dataframe(
            conn,
            fetch_res.source_name,
            bronze_res.batch_id,
        )
        outcome = adapter.validate(
            fetch_res.source_name,
            raw_df,
            bronze_res.batch_id,
            conn,
            existing_wm,
        )
        accepted_wm_to, accepted_cursor = _accepted_watermark_for_fdic_source(
            fetch_res.source_name,
            outcome.accepted_df,
            existing_wm,
            existing_cursor,
        )
    except Exception as exc:
        conn.rollback()
        batch_manager.mark_failed(
            conn,
            bronze_res.batch_id,
            f"FDIC Silver validation failed: {exc}",
        )
        conn.commit()
        raise

    silver_res: PublicSilverLoadResult = validate_and_load_public_silver(
        conn,
        fetch_res.source_name,
        bronze_res.batch_id,
        precomputed_outcome=outcome,
        batch_manager=batch_manager,
        commit_watermark=commit_watermark,
        watermark_to_override=accepted_wm_to,
        watermark_cursor=accepted_cursor,
    )

    return FdicSourceRunSummary(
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
    )


class FdicAdapter:
    """Domain adapter orchestrating FDIC `fdic_institutions` and `fdic_financials` pipelines."""

    domain: str = "fdic"
    dag_id: str = "finvault_fdic_pipeline"
    dbt_tag: str = "fdic"
    sources: tuple[str, ...] = ("fdic_institutions", "fdic_financials")

    def fetch(
        self,
        settings: Settings,
        conn: psycopg.Connection,
        *,
        incremental: bool = True,
        **options: Any,
    ) -> list[PublicFetchResult]:
        """Fetch raw FDIC institutions and Call Report financials respecting rate limits & watermarks."""
        mgr: BatchManager = options.get("batch_manager") or BatchManager()
        certs: Sequence[int | str] | None = options.get("certs")
        active_only: bool = bool(options.get("active_only", False))
        start_repdte: date | datetime | str | int | None = options.get(
            "start_repdte",
            getattr(settings, "fdic_start_repdte", DEFAULT_FDIC_START_REPDTE),
        )
        end_repdte: date | datetime | str | int | None = options.get("end_repdte")
        inst_extra_filters: str | None = options.get("institutions_extra_filters")
        fin_extra_filters: str | None = options.get("financials_extra_filters")
        page_size: int | None = options.get("page_size")
        max_records: int | None = options.get("max_records")
        provided_client: FdicApiClient | None = options.get("client")

        inst_wm, _, inst_lookback = mgr.get_watermark_state(conn, "fdic_institutions")
        fin_wm, _, fin_lookback = mgr.get_watermark_state(conn, "fdic_financials")

        if options.get("institutions_lookback_days") is not None:
            inst_lookback = int(options["institutions_lookback_days"])
        if options.get("financials_lookback_days") is not None:
            fin_lookback = int(options["financials_lookback_days"])

        inst_populated = _has_populated_institutions(conn) if incremental else False
        timeout_sec = float(getattr(settings, "http_timeout_seconds", 30.0))

        def _do_fetch(fdic_client: FdicApiClient) -> Any:
            return fdic_client.fetch_sync_payloads(
                incremental=incremental,
                institutions_watermark=inst_wm if incremental else None,
                institutions_lookback_days=inst_lookback,
                institutions_populated=inst_populated,
                financials_watermark=fin_wm if incremental else None,
                financials_lookback_days=fin_lookback,
                start_repdte=start_repdte,
                end_repdte=end_repdte,
                certs=certs,
                active_only=active_only,
                institutions_extra_filters=inst_extra_filters,
                financials_extra_filters=fin_extra_filters,
                page_size=page_size,
                max_records=max_records,
            )

        if provided_client is not None:
            sync_payloads = _do_fetch(provided_client)
        else:
            with FdicApiClient(timeout_seconds=timeout_sec) as live_client:
                sync_payloads = _do_fetch(live_client)

        inst_ep = (
            f"{FDIC_INSTITUTIONS_URL}?filters={sync_payloads.institutions.filters_applied}"
            if sync_payloads.institutions.filters_applied
            else FDIC_INSTITUTIONS_URL
        )
        fin_ep = (
            f"{FDIC_FINANCIALS_URL}?filters={sync_payloads.financials.filters_applied}"
            if sync_payloads.financials.filters_applied
            else FDIC_FINANCIALS_URL
        )

        return [
            PublicFetchResult(
                source_name="fdic_institutions",
                source_endpoint=inst_ep,
                records=sync_payloads.institutions.records,
                rows_fetched=sync_payloads.institutions.rows_fetched,
                watermark_from=inst_wm if (incremental and inst_populated) else None,
                watermark_to=sync_payloads.institutions.watermark_to,
                watermark_cursor=sync_payloads.institutions.watermark_cursor,
                metadata={
                    "reported_total": sync_payloads.institutions.reported_total,
                    "pages_fetched": sync_payloads.institutions.pages_fetched,
                    "index_name": sync_payloads.institutions.index_name,
                    "index_create_timestamp": sync_payloads.institutions.index_create_timestamp,
                },
            ),
            PublicFetchResult(
                source_name="fdic_financials",
                source_endpoint=fin_ep,
                records=sync_payloads.financials.records,
                rows_fetched=sync_payloads.financials.rows_fetched,
                watermark_from=fin_wm if incremental else None,
                watermark_to=sync_payloads.financials.watermark_to,
                watermark_cursor=sync_payloads.financials.watermark_cursor,
                metadata={
                    "reported_total": sync_payloads.financials.reported_total,
                    "pages_fetched": sync_payloads.financials.pages_fetched,
                    "index_name": sync_payloads.financials.index_name,
                    "index_create_timestamp": sync_payloads.financials.index_create_timestamp,
                },
            ),
        ]

    def validate(
        self,
        source_name: str,
        bronze_df: pd.DataFrame,
        batch_id: str,
        conn: psycopg.Connection,
        watermark_cutoff: datetime | None = None,
    ) -> ValidationOutcome:
        """Validate a Bronze FDIC DataFrame into standardized Silver rows and Quarantine issues."""
        if source_name == "fdic_institutions":
            return validate_fdic_institutions(bronze_df, batch_id, conn, watermark_cutoff)
        if source_name == "fdic_financials":
            return validate_fdic_financials(bronze_df, batch_id, conn, watermark_cutoff)
        raise ValueError(f"Unsupported FDIC source_name '{source_name}'.")

    def ingest(
        self,
        conn: psycopg.Connection,
        *,
        settings: Settings | None = None,
        certs: Sequence[int | str] | None = None,
        active_only: bool = False,
        start_repdte: date | datetime | str | int | None = None,
        end_repdte: date | datetime | str | int | None = None,
        incremental: bool = True,
        commit_watermarks: bool = False,
        force: bool = False,
        institutions_lookback_days: int | None = None,
        financials_lookback_days: int | None = None,
        institutions_extra_filters: str | None = None,
        financials_extra_filters: str | None = None,
        page_size: int | None = None,
        max_records: int | None = None,
        pipeline_run_id: str | None = None,
        client: FdicApiClient | None = None,
        batch_manager: BatchManager | None = None,
    ) -> FdicIngestionRunResult:
        """Execute end-to-end FDIC fetch -> Bronze -> Silver/Quarantine.

        Defaults `commit_watermarks=False` so full pipeline orchestration commits watermarks
        ONLY after downstream `dbt test` passes.
        """
        cfg = settings or get_settings()
        mgr = batch_manager or BatchManager()
        effective_start = (
            start_repdte
            if start_repdte is not None
            else getattr(cfg, "fdic_start_repdte", DEFAULT_FDIC_START_REPDTE)
        )

        fetch_results = self.fetch(
            cfg,
            conn,
            incremental=incremental,
            certs=certs,
            active_only=active_only,
            start_repdte=effective_start,
            end_repdte=end_repdte,
            institutions_lookback_days=institutions_lookback_days,
            financials_lookback_days=financials_lookback_days,
            institutions_extra_filters=institutions_extra_filters,
            financials_extra_filters=financials_extra_filters,
            page_size=page_size,
            max_records=max_records,
            client=client,
            batch_manager=mgr,
        )
        inst_fetch, fin_fetch = fetch_results[0], fetch_results[1]

        # Defer watermark commit until BOTH sources succeed when commit_watermarks=True.
        inst_summary = _execute_single_fdic_source(
            conn,
            inst_fetch,
            adapter=self,
            batch_manager=mgr,
            pipeline_run_id=pipeline_run_id,
            incremental=incremental,
            commit_watermark=False,
            force=force,
        )
        fin_summary = _execute_single_fdic_source(
            conn,
            fin_fetch,
            adapter=self,
            batch_manager=mgr,
            pipeline_run_id=pipeline_run_id,
            incremental=incremental,
            commit_watermark=False,
            force=force,
        )

        result = FdicIngestionRunResult(
            institutions=inst_summary,
            financials=fin_summary,
            watermarks_committed=commit_watermarks,
        )
        if commit_watermarks:
            commit_fdic_watermarks(conn, result, batch_manager=mgr)
        return result


ADAPTER = FdicAdapter()
register_domain_adapter(ADAPTER)
register_source_validator("fdic_institutions", validate_fdic_institutions)
register_source_validator("fdic_financials", validate_fdic_financials)


def run_fdic_ingestion(
    conn: psycopg.Connection,
    **kwargs: Any,
) -> FdicIngestionRunResult:
    """Convenience entrypoint delegating to `ADAPTER.ingest(...)`."""
    return ADAPTER.ingest(conn, **kwargs)


__all__ = [
    "ADAPTER",
    "FdicAdapter",
    "FdicIngestionRunResult",
    "FdicSourceRunSummary",
    "commit_fdic_watermarks",
    "compute_fdic_standalone_quarterly_flows",
    "derive_standalone_quarterly_value",
    "run_fdic_ingestion",
]
