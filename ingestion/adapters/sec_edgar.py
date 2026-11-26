"""SEC EDGAR public domain adapter and end-to-end Bronze/Silver ingestion workflow."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pandas as pd
import psycopg

from ingestion.adapters import PublicFetchResult, register_domain_adapter
from ingestion.batch_manager import BatchManager
from ingestion.clients.sec_edgar import (
    ALLOWLISTED_US_GAAP_CONCEPTS,
    ALLOWED_SEC_FORMS,
    DEFAULT_MIN_END_DATE,
    SEC_COMPANYFACTS_URL_TEMPLATE,
    SEC_SUBMISSIONS_URL_TEMPLATE,
    SecEdgarClient,
    compute_filing_watermark,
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
from ingestion.validators.rules import ValidationOutcome
from ingestion.validators.sec_rules import (
    validate_sec_companyfacts,
    validate_sec_submissions,
)


@dataclass(frozen=True)
class SecSourceRunSummary:
    """Combined Bronze + Silver metrics and pending watermark state for a single SEC source."""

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
class SecIngestionRunResult:
    """Complete execution summary across `sec_submissions` and `sec_companyfacts`."""

    submissions: SecSourceRunSummary
    companyfacts: SecSourceRunSummary
    fetched_companyfacts_ciks: tuple[str, ...]
    skipped_companyfacts_ciks: tuple[str, ...]
    watermarks_committed: bool

    @property
    def rows_fetched(self) -> int:
        return self.submissions.rows_fetched + self.companyfacts.rows_fetched

    @property
    def rows_received(self) -> int:
        return self.submissions.rows_received + self.companyfacts.rows_received

    @property
    def rows_accepted(self) -> int:
        return self.submissions.rows_accepted + self.companyfacts.rows_accepted

    @property
    def rows_rejected(self) -> int:
        return self.submissions.rows_rejected + self.companyfacts.rows_rejected

    @property
    def rows_inserted(self) -> int:
        return self.submissions.rows_inserted + self.companyfacts.rows_inserted

    @property
    def rows_updated(self) -> int:
        return self.submissions.rows_updated + self.companyfacts.rows_updated

    @property
    def rows_unchanged(self) -> int:
        return self.submissions.rows_unchanged + self.companyfacts.rows_unchanged


def _query_populated_fact_ciks(conn: psycopg.Connection) -> frozenset[str]:
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT cik FROM silver.sec_company_facts;")
        return frozenset(str(r[0]).strip() for r in cur.fetchall() if r and r[0])


def _accepted_watermark_for_source(
    source_name: str,
    accepted_df: pd.DataFrame,
) -> tuple[datetime | None, str | None]:
    """Compute candidate watermark strictly from validated Silver rows so bad dates never poison watermarks."""
    if accepted_df.empty:
        return None, None

    if source_name == "sec_submissions":
        pairs = [
            (
                d.isoformat() if d is not None and not pd.isna(d) else None,
                str(a) if a is not None and not pd.isna(a) else None,
            )
            for d, a in zip(
                accepted_df["latest_filing_date"].tolist(),
                accepted_df["latest_accession_number"].tolist(),
            )
        ]
        return compute_filing_watermark(pairs)

    if source_name == "sec_companyfacts":
        pairs = [
            (
                d.isoformat() if d is not None and not pd.isna(d) else None,
                str(a) if a is not None and not pd.isna(a) else None,
            )
            for d, a in zip(
                accepted_df["filed_date"].tolist(),
                accepted_df["accn"].tolist(),
            )
        ]
        return compute_filing_watermark(pairs)

    return None, None


def commit_sec_watermarks(
    conn: psycopg.Connection,
    run_result: SecIngestionRunResult,
    *,
    batch_manager: BatchManager | None = None,
) -> None:
    """Commit SEC source watermarks after downstream validation / dbt tests succeed."""
    mgr = batch_manager or BatchManager()
    for summary in (run_result.submissions, run_result.companyfacts):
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


def _execute_single_sec_source(
    conn: psycopg.Connection,
    fetch_res: PublicFetchResult,
    *,
    adapter: SecEdgarAdapter,
    batch_manager: BatchManager,
    pipeline_run_id: str | None,
    incremental: bool,
    commit_watermark: bool,
    force: bool,
) -> SecSourceRunSummary:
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
        if commit_watermark and (
            fetch_res.watermark_to is not None or fetch_res.watermark_cursor is not None
        ):
            _, _, saved_lb = batch_manager.get_watermark_state(conn, fetch_res.source_name)
            batch_manager.commit_watermark(
                conn=conn,
                source_name=fetch_res.source_name,
                watermark_column=PUBLIC_WATERMARK_COLUMNS[fetch_res.source_name],
                watermark_value=fetch_res.watermark_to,
                batch_id=bronze_res.batch_id,
                lookback_days=saved_lb,
                watermark_cursor=fetch_res.watermark_cursor,
            )
            conn.commit()
        return SecSourceRunSummary(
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
            watermark_to=fetch_res.watermark_to,
            watermark_cursor=fetch_res.watermark_cursor,
        )

    existing_wm, _, _ = batch_manager.get_watermark_state(conn, fetch_res.source_name)
    try:
        raw_df = fetch_public_bronze_batch_dataframe(conn, fetch_res.source_name, bronze_res.batch_id)
        outcome = adapter.validate(
            fetch_res.source_name,
            raw_df,
            bronze_res.batch_id,
            conn,
            existing_wm,
        )
        accepted_wm_to, accepted_cursor = _accepted_watermark_for_source(
            fetch_res.source_name,
            outcome.accepted_df,
        )
    except Exception as exc:
        conn.rollback()
        batch_manager.mark_failed(
            conn,
            bronze_res.batch_id,
            f"SEC Silver validation failed: {exc}",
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

    return SecSourceRunSummary(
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


class SecEdgarAdapter:
    """Domain adapter orchestrating SEC EDGAR `submissions` and `companyfacts` pipelines."""

    domain: str = "sec_edgar"
    dag_id: str = "finvault_sec_edgar_pipeline"
    dbt_tag: str = "sec_edgar"
    sources: tuple[str, ...] = ("sec_submissions", "sec_companyfacts")

    def fetch(
        self,
        settings: Settings,
        conn: psycopg.Connection,
        *,
        incremental: bool = True,
        **options: Any,
    ) -> list[PublicFetchResult]:
        """Fetch raw SEC EDGAR submissions and XBRL companyfacts respecting Fair Access & watermarks."""
        mgr: BatchManager = options.get("batch_manager") or BatchManager()
        ciks: Sequence[str | int] = options.get("ciks") or settings.sec_cik_list
        min_end_date: str | None = options.get("min_end_date", DEFAULT_MIN_END_DATE)
        allowlisted_concepts: Sequence[str] = options.get(
            "allowlisted_concepts",
            ALLOWLISTED_US_GAAP_CONCEPTS,
        )
        allowed_forms: frozenset[str] = options.get("allowed_forms", ALLOWED_SEC_FORMS)
        provided_client: SecEdgarClient | None = options.get("client")

        sub_wm, _, _ = mgr.get_watermark_state(conn, "sec_submissions")
        cf_wm, cf_cursor, cf_lookback = mgr.get_watermark_state(conn, "sec_companyfacts")
        if "lookback_days" in options and options["lookback_days"] is not None:
            cf_lookback = int(options["lookback_days"])

        populated_ciks = _query_populated_fact_ciks(conn) if incremental else None

        user_agent = getattr(settings, "sec_user_agent", None) or getattr(
            settings,
            "finvault_sec_user_agent",
            "",
        )
        timeout_sec = float(getattr(settings, "http_timeout_seconds", 30.0))

        def _do_fetch(sec_client: SecEdgarClient) -> Any:
            return sec_client.fetch_sync_payloads(
                ciks,
                incremental=incremental,
                companyfacts_watermark=cf_wm if incremental else None,
                companyfacts_cursor=cf_cursor if incremental else None,
                lookback_days=cf_lookback,
                populated_ciks=populated_ciks,
                min_end_date=min_end_date,
                allowlisted_concepts=allowlisted_concepts,
                allowed_forms=allowed_forms,
            )

        if provided_client is not None:
            sync_payloads = _do_fetch(provided_client)
        else:
            with SecEdgarClient(user_agent=user_agent, timeout_seconds=timeout_sec) as live_client:
                sync_payloads = _do_fetch(live_client)

        ciks_label = ",".join(str(c).strip().zfill(10) for c in ciks)
        sub_endpoint = f"{SEC_SUBMISSIONS_URL_TEMPLATE.format(cik10='{cik10}')}?ciks={ciks_label}"
        cf_endpoint = f"{SEC_COMPANYFACTS_URL_TEMPLATE.format(cik10='{cik10}')}?ciks={ciks_label}"

        return [
            PublicFetchResult(
                source_name="sec_submissions",
                source_endpoint=sub_endpoint,
                records=sync_payloads.submission_records,
                rows_fetched=sync_payloads.submissions_rows_fetched,
                watermark_from=sub_wm if incremental else None,
                watermark_to=sync_payloads.submissions_watermark_to,
                watermark_cursor=sync_payloads.submissions_watermark_cursor,
                metadata={"requested_ciks": tuple(str(c).strip().zfill(10) for c in ciks)},
            ),
            PublicFetchResult(
                source_name="sec_companyfacts",
                source_endpoint=cf_endpoint,
                records=sync_payloads.companyfact_records,
                rows_fetched=sync_payloads.companyfacts_rows_fetched,
                watermark_from=cf_wm if incremental else None,
                watermark_to=sync_payloads.companyfacts_watermark_to,
                watermark_cursor=sync_payloads.companyfacts_watermark_cursor,
                metadata={
                    "fetched_ciks": sync_payloads.fetched_companyfacts_ciks,
                    "skipped_ciks": sync_payloads.skipped_companyfacts_ciks,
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
        """Validate a Bronze SEC DataFrame into standardized Silver rows and Quarantine issues."""
        if source_name == "sec_submissions":
            return validate_sec_submissions(bronze_df, batch_id, conn, watermark_cutoff)
        if source_name == "sec_companyfacts":
            return validate_sec_companyfacts(bronze_df, batch_id, conn, watermark_cutoff)
        raise ValueError(f"Unsupported SEC source_name '{source_name}'.")

    def ingest(
        self,
        conn: psycopg.Connection,
        *,
        settings: Settings | None = None,
        ciks: Sequence[str | int] | None = None,
        incremental: bool = True,
        commit_watermarks: bool = False,
        force: bool = False,
        min_end_date: str | None = DEFAULT_MIN_END_DATE,
        lookback_days: int | None = None,
        pipeline_run_id: str | None = None,
        client: SecEdgarClient | None = None,
        batch_manager: BatchManager | None = None,
    ) -> SecIngestionRunResult:
        """Execute end-to-end SEC EDGAR fetch -> Bronze -> Silver/Quarantine.

        Defaults `commit_watermarks=False` so full pipeline orchestration commits watermarks
        ONLY after downstream `dbt test` passes.
        """
        cfg = settings or get_settings()
        mgr = batch_manager or BatchManager()

        fetch_results = self.fetch(
            cfg,
            conn,
            incremental=incremental,
            ciks=ciks,
            min_end_date=min_end_date,
            lookback_days=lookback_days,
            client=client,
            batch_manager=mgr,
        )
        sub_fetch, cf_fetch = fetch_results[0], fetch_results[1]

        # Note: Do NOT commit watermarks until BOTH sources succeed when commit_watermarks=True.
        sub_summary = _execute_single_sec_source(
            conn,
            sub_fetch,
            adapter=self,
            batch_manager=mgr,
            pipeline_run_id=pipeline_run_id,
            incremental=incremental,
            commit_watermark=False,
            force=force,
        )
        cf_summary = _execute_single_sec_source(
            conn,
            cf_fetch,
            adapter=self,
            batch_manager=mgr,
            pipeline_run_id=pipeline_run_id,
            incremental=incremental,
            commit_watermark=False,
            force=force,
        )

        result = SecIngestionRunResult(
            submissions=sub_summary,
            companyfacts=cf_summary,
            fetched_companyfacts_ciks=tuple(cf_fetch.metadata.get("fetched_ciks", ())),
            skipped_companyfacts_ciks=tuple(cf_fetch.metadata.get("skipped_ciks", ())),
            watermarks_committed=commit_watermarks,
        )
        if commit_watermarks:
            commit_sec_watermarks(conn, result, batch_manager=mgr)
        return result


ADAPTER = SecEdgarAdapter()
register_domain_adapter(ADAPTER)


def run_sec_edgar_ingestion(
    conn: psycopg.Connection,
    **kwargs: Any,
) -> SecIngestionRunResult:
    """Convenience entrypoint delegating to `ADAPTER.ingest(...)`."""
    return ADAPTER.ingest(conn, **kwargs)
