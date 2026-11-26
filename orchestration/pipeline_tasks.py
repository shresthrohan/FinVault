"""End-to-end FinVault batch pipeline task implementations, retries, and run logging."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import time
from typing import Any, Callable
from uuid import uuid4

from ingestion.adapters import (
    DOMAIN_SPECS,
    PublicDomainAdapter,
    PublicFetchResult,
    get_domain_adapter,
)
from ingestion.batch_manager import BatchManager
from ingestion.config import Settings, get_settings
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.fx_rates import sync_fx_rates_to_db
from ingestion.loaders.bronze_loader import _copy_chunk_to_bronze
from ingestion.loaders.silver_loader import (
    _bulk_insert_quarantine,
    _bulk_upsert_silver,
    _fetch_bronze_batch_dataframe,
    _fetch_reference_sets,
    _upsert_quality_metrics,
)
from ingestion.public_ingestor import (
    SilverUpsertCounts,
    bulk_insert_public_quarantine,
    bulk_upsert_public_silver,
    compute_records_checksum,
    copy_records_to_public_bronze,
    fetch_public_bronze_batch_dataframe,
    upsert_public_quality_metrics,
)
from ingestion.readers.csv_reader import (
    WATERMARK_COLUMNS,
    CsvReadResult,
    compute_file_sha256,
    read_source_csv,
)
from ingestion.sources.public_schemas import PUBLIC_WATERMARK_COLUMNS
from ingestion.sources.schemas import DATASET_ORDER, SOURCE_SCHEMAS
from ingestion.validators.rules import ValidationOutcome, validate_bronze_dataframe
from warehouse.dbt_runner import run_dbt

logger = logging.getLogger(__name__)

DAG_ID = "finvault_batch_pipeline"

PIPELINE_TASK_ORDER: tuple[str, ...] = (
    "check_source_availability",
    "register_batch",
    "ingest_to_bronze",
    "validate_and_profile",
    "load_valid_silver",
    "write_quarantine",
    "build_gold",
    "run_dbt_tests",
    "calculate_quality_metrics",
    "finalize_batch",
)


@dataclass
class PipelineContext:
    """Shared execution state passed across pipeline tasks for a single run."""

    run_id: str
    input_dir: Path
    incremental: bool = False
    apply_watermark_filter: bool = False
    lookback_days: int = 7
    force: bool = False
    full_refresh_gold: bool = False
    dbt_vars: dict[str, Any] | None = None
    triggered_by: str = "manual"
    settings: Settings = field(default_factory=get_settings)

    read_results: dict[str, CsvReadResult] = field(default_factory=dict)
    batch_ids: dict[str, str] = field(default_factory=dict)
    skipped_sources: set[str] = field(default_factory=set)
    validation_outcomes: dict[str, ValidationOutcome] = field(default_factory=dict)
    stage_timings: dict[str, float] = field(default_factory=dict)


def _new_run_id() -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    return f"run_{stamp}_{uuid4().hex[:8]}"


def task_check_source_availability(ctx: PipelineContext) -> str:
    ensure_warehouse_ddl(settings=ctx.settings)
    mgr = BatchManager()
    lines: list[str] = []

    with get_connection(settings=ctx.settings) as conn:
        sync_fx_rates_to_db(conn)
        conn.commit()
        for src in DATASET_ORDER:
            path = ctx.input_dir / SOURCE_SCHEMAS[src].filename
            existing_wm, saved_lb = mgr.get_watermark(conn, src)
            lb = ctx.lookback_days if ctx.lookback_days is not None else saved_lb
            res = read_source_csv(
                source_name=src,
                file_path=path,
                watermark_value=existing_wm if ctx.incremental else None,
                lookback_days=lb,
                apply_watermark_filter=ctx.apply_watermark_filter and ctx.incremental,
            )
            ctx.read_results[src] = res
            lines.append(
                f"{src}: file={res.filename} rows={res.filtered_rows} sha256={res.sha256[:12]}"
            )
    return "\n".join(lines)


def task_register_batch(ctx: PipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in DATASET_ORDER:
            res = ctx.read_results[src]
            if not ctx.force:
                existing = mgr.find_completed_batch(conn, src, res.sha256)
                if existing is not None:
                    ctx.skipped_sources.add(src)
                    ctx.batch_ids[src] = existing.batch_id
                    lines.append(
                        f"{src}: duplicate checksum {res.sha256[:12]} -> reusing batch {existing.batch_id}"
                    )
                    continue
                mgr.cleanup_incomplete_batches(conn, src, res.sha256)

            batch = mgr.register_batch(
                conn=conn,
                source_name=src,
                source_filename=res.filename,
                source_checksum=res.sha256,
                pipeline_run_id=ctx.run_id,
                is_incremental=ctx.incremental,
                watermark_from=res.watermark_from,
                watermark_to=res.watermark_to,
            )
            mgr.mark_running(conn, batch.batch_id)
            ctx.batch_ids[src] = batch.batch_id
            lines.append(f"{src}: registered batch {batch.batch_id}")
        conn.commit()
    return "\n".join(lines)


def task_ingest_to_bronze(ctx: PipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in DATASET_ORDER:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped duplicate Bronze load")
                continue
            batch_id = ctx.batch_ids[src]
            res = ctx.read_results[src]
            # Make retries inside ingest_to_bronze idempotent by clearing partial rows for batch_id.
            with conn.cursor() as cur:
                cur.execute(f"DELETE FROM bronze.{src} WHERE batch_id = %s;", (batch_id,))
            loaded = _copy_chunk_to_bronze(conn, src, batch_id, res.filename, res)
            mgr.update_bronze_counts(conn, batch_id, res.filtered_rows, loaded, status="RUNNING")
            lines.append(f"{src}: loaded {loaded} rows into bronze.{src} (batch={batch_id})")
        conn.commit()
    return "\n".join(lines)


def _compute_validation_outcome(conn, src: str, batch_id: str, mgr: BatchManager) -> ValidationOutcome:
    existing_wm, _ = mgr.get_watermark(conn, src)
    raw_df = _fetch_bronze_batch_dataframe(conn, src, batch_id)
    valid_cust_ids, account_type_map = _fetch_reference_sets(conn, src)
    return validate_bronze_dataframe(
        source_name=src,
        df=raw_df,
        batch_id=batch_id,
        valid_customer_ids=valid_cust_ids,
        account_type_map=account_type_map,
        watermark_cutoff=existing_wm,
    )


def task_validate_and_profile(ctx: PipelineContext) -> str:
    # Validate and profile in dependency order; note parents must load Silver for child FK checks.
    # For single-process execution, load_valid_silver consumes cached outcomes or validates cleanly.
    lines: list[str] = []
    mgr = BatchManager()
    with get_connection(settings=ctx.settings) as conn:
        # Customers & accounts validate against cumulative accepted keys in batch/Silver.
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT customer_id FROM silver.customers;")
            cum_customers = {r[0] for r in cur.fetchall()}
            cur.execute("SELECT account_id, account_type FROM silver.accounts;")
            cum_accounts = {r[0]: r[1] for r in cur.fetchall()}

        for src in DATASET_ORDER:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped validation (duplicate batch)")
                continue
            batch_id = ctx.batch_ids[src]
            existing_wm, _ = mgr.get_watermark(conn, src)
            raw_df = _fetch_bronze_batch_dataframe(conn, src, batch_id)
            outcome = validate_bronze_dataframe(
                source_name=src,
                df=raw_df,
                batch_id=batch_id,
                valid_customer_ids=cum_customers,
                account_type_map=cum_accounts,
                watermark_cutoff=existing_wm,
            )
            ctx.validation_outcomes[src] = outcome
            if src == "customers" and not outcome.accepted_df.empty:
                cum_customers.update(outcome.accepted_df["customer_id"].tolist())
            elif src == "accounts" and not outcome.accepted_df.empty:
                for aid, atype in zip(
                    outcome.accepted_df["account_id"].tolist(),
                    outcome.accepted_df["account_type"].tolist(),
                ):
                    cum_accounts[aid] = atype
            lines.append(
                f"{src}: received={outcome.rows_received} accepted={outcome.rows_accepted} "
                f"rejected={outcome.rows_rejected} late={outcome.late_arrival_count}"
            )
    return "\n".join(lines)


def task_load_valid_silver(ctx: PipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in DATASET_ORDER:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped Silver load")
                continue
            batch_id = ctx.batch_ids[src]
            outcome = ctx.validation_outcomes.get(src)
            if outcome is None:
                outcome = _compute_validation_outcome(conn, src, batch_id, mgr)
                ctx.validation_outcomes[src] = outcome
            _bulk_upsert_silver(conn, src, outcome.accepted_df)
            lines.append(f"{src}: upserted {len(outcome.accepted_df)} rows into silver.{src}")
        conn.commit()
    return "\n".join(lines)


def task_write_quarantine(ctx: PipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in DATASET_ORDER:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped Quarantine write")
                continue
            batch_id = ctx.batch_ids[src]
            outcome = ctx.validation_outcomes.get(src)
            if outcome is None:
                outcome = _compute_validation_outcome(conn, src, batch_id, mgr)
            _bulk_insert_quarantine(conn, outcome.issues_df)
            lines.append(f"{src}: recorded {len(outcome.issues_df)} quarantine issues")
        conn.commit()
    return "\n".join(lines)


def task_build_gold(ctx: PipelineContext) -> str:
    seed_res = run_dbt(["seed"], settings=ctx.settings)
    if seed_res.returncode != 0:
        raise RuntimeError(f"dbt seed failed:\n{seed_res.stdout}\n{seed_res.stderr}")

    cmd = ["run", "--full-refresh"] if ctx.full_refresh_gold else ["run"]
    if ctx.dbt_vars is not None:
        cmd.extend(["--vars", json.dumps(ctx.dbt_vars)])
    run_res = run_dbt(cmd, settings=ctx.settings)
    if run_res.returncode != 0:
        raise RuntimeError(f"dbt run failed:\n{run_res.stdout}\n{run_res.stderr}")
    return f"dbt seed ({seed_res.elapsed_seconds:.2f}s) + dbt {' '.join(cmd)} ({run_res.elapsed_seconds:.2f}s)\n{run_res.stdout[-1500:]}"


def task_run_dbt_tests(ctx: PipelineContext) -> str:
    test_res = run_dbt(["test"], settings=ctx.settings)
    if test_res.returncode != 0:
        raise RuntimeError(f"dbt test failed:\n{test_res.stdout}\n{test_res.stderr}")
    return f"dbt test passed in {test_res.elapsed_seconds:.2f}s\n{test_res.stdout[-1500:]}"


def task_calculate_quality_metrics(ctx: PipelineContext) -> str:
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in DATASET_ORDER:
            if src in ctx.skipped_sources:
                continue
            outcome = ctx.validation_outcomes.get(src)
            if outcome is None:
                continue
            score = _upsert_quality_metrics(conn, ctx.batch_ids[src], outcome)
            lines.append(f"{src}: quality_score={score:.2f}% (accepted={outcome.rows_accepted}, rejected={outcome.rows_rejected})")
        conn.commit()
    return "\n".join(lines) or "No new batches needed quality metric recalculation."


def task_finalize_batch(ctx: PipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in DATASET_ORDER:
            if src in ctx.skipped_sources:
                continue
            batch_id = ctx.batch_ids[src]
            outcome = ctx.validation_outcomes[src]
            status = mgr.finalize_batch(
                conn=conn,
                batch_id=batch_id,
                rows_accepted=outcome.rows_accepted,
                rows_rejected=outcome.rows_rejected,
                duplicate_count=outcome.duplicate_count,
                late_arrival_count=outcome.late_arrival_count,
            )
            if src in WATERMARK_COLUMNS:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT watermark_to FROM meta.ingestion_batches WHERE batch_id = %s;",
                        (batch_id,),
                    )
                    wm_row = cur.fetchone()
                if wm_row and wm_row[0] is not None:
                    mgr.commit_watermark(
                        conn=conn,
                        source_name=src,
                        watermark_column=WATERMARK_COLUMNS[src],
                        watermark_value=wm_row[0],
                        batch_id=batch_id,
                        lookback_days=ctx.lookback_days,
                    )
            lines.append(f"{src}: finalized batch={batch_id} status={status}")
        conn.commit()
    return "\n".join(lines) or "All batches were duplicates; watermarks unchanged."


TASK_CALLABLES: dict[str, Callable[[PipelineContext], str]] = {
    "check_source_availability": task_check_source_availability,
    "register_batch": task_register_batch,
    "ingest_to_bronze": task_ingest_to_bronze,
    "validate_and_profile": task_validate_and_profile,
    "load_valid_silver": task_load_valid_silver,
    "write_quarantine": task_write_quarantine,
    "build_gold": task_build_gold,
    "run_dbt_tests": task_run_dbt_tests,
    "calculate_quality_metrics": task_calculate_quality_metrics,
    "finalize_batch": task_finalize_batch,
}


@dataclass(frozen=True)
class PipelineRunSummary:
    """Result returned by run_pipeline and run_public_pipeline."""

    run_id: str
    dag_id: str
    status: str
    elapsed_seconds: float
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    stage_timings: dict[str, float]
    error_summary: str | None = None
    data_origin: str = "SYNTHETIC_DEMO"
    rows_fetched: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0


def _record_pipeline_start(ctx: PipelineContext) -> None:
    ensure_warehouse_ddl(settings=ctx.settings)
    with get_connection(settings=ctx.settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.pipeline_runs (
                    run_id, dag_id, triggered_by, input_dir, is_incremental, status
                )
                VALUES (%s, %s, %s, %s, %s, 'RUNNING');
                """,
                (ctx.run_id, DAG_ID, ctx.triggered_by, str(ctx.input_dir), ctx.incremental),
            )
        conn.commit()


def _record_task_attempt(
    ctx: PipelineContext,
    task_id: str,
    attempt: int,
    status: str,
    duration_seconds: float,
    log_output: str,
) -> None:
    with get_connection(settings=ctx.settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.pipeline_task_runs (
                    run_id, task_id, attempt, status, started_at, completed_at, duration_seconds, log_output
                )
                VALUES (
                    %s, %s, %s, %s,
                    NOW() - (%s || ' seconds')::interval,
                    NOW(),
                    %s,
                    %s
                );
                """,
                (
                    ctx.run_id,
                    task_id,
                    attempt,
                    status,
                    f"{duration_seconds:.3f}",
                    round(duration_seconds, 3),
                    log_output[:16000],
                ),
            )
        conn.commit()


def _finalize_pipeline_run_record(
    ctx: PipelineContext,
    status: str,
    elapsed_seconds: float,
    rows_received: int,
    rows_accepted: int,
    rows_rejected: int,
    error_summary: str | None = None,
) -> None:
    with get_connection(settings=ctx.settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE meta.pipeline_runs
                SET status = %s,
                    completed_at = NOW(),
                    duration_seconds = %s,
                    rows_received = %s,
                    rows_accepted = %s,
                    rows_rejected = %s,
                    error_summary = %s
                WHERE run_id = %s;
                """,
                (
                    status,
                    round(elapsed_seconds, 3),
                    rows_received,
                    rows_accepted,
                    rows_rejected,
                    error_summary[:2000] if error_summary else None,
                    ctx.run_id,
                ),
            )
        conn.commit()


def run_pipeline(
    input_dir: Path | str,
    incremental: bool = False,
    apply_watermark_filter: bool = False,
    lookback_days: int = 7,
    force: bool = False,
    full_refresh_gold: bool = False,
    dbt_vars: dict[str, Any] | None = None,
    triggered_by: str = "manual",
    max_retries: int = 2,
    retry_delay_seconds: float = 0.0,
    settings: Settings | None = None,
    task_overrides: dict[str, Callable[[PipelineContext], str]] | None = None,
) -> PipelineRunSummary:
    """Execute the full FinVault 10-task batch pipeline with retries and structured metadata logs."""
    cfg = settings or get_settings()
    ctx = PipelineContext(
        run_id=_new_run_id(),
        input_dir=Path(input_dir),
        incremental=incremental,
        apply_watermark_filter=apply_watermark_filter,
        lookback_days=lookback_days,
        force=force,
        full_refresh_gold=full_refresh_gold,
        dbt_vars=dbt_vars,
        triggered_by=triggered_by,
        settings=cfg,
    )
    _record_pipeline_start(ctx)

    callables = dict(TASK_CALLABLES)
    if task_overrides:
        callables.update(task_overrides)

    pipeline_start = time.perf_counter()
    mgr = BatchManager()
    error_msg: str | None = None

    try:
        for task_id in PIPELINE_TASK_ORDER:
            fn = callables[task_id]
            last_exc: Exception | None = None
            for attempt in range(1, max_retries + 2):
                task_start = time.perf_counter()
                try:
                    output = fn(ctx)
                    dur = time.perf_counter() - task_start
                    ctx.stage_timings[task_id] = dur
                    _record_task_attempt(ctx, task_id, attempt, "SUCCEEDED", dur, output)
                    last_exc = None
                    break
                except Exception as exc:
                    dur = time.perf_counter() - task_start
                    last_exc = exc
                    _record_task_attempt(ctx, task_id, attempt, "FAILED", dur, str(exc))
                    if attempt <= max_retries and retry_delay_seconds > 0:
                        time.sleep(retry_delay_seconds)
            if last_exc is not None:
                raise last_exc

        rows_received = sum(o.rows_received for o in ctx.validation_outcomes.values())
        rows_accepted = sum(o.rows_accepted for o in ctx.validation_outcomes.values())
        rows_rejected = sum(o.rows_rejected for o in ctx.validation_outcomes.values())
        final_status = "SUCCEEDED" if rows_rejected == 0 else "PARTIALLY_SUCCEEDED"
    except Exception as exc:
        error_msg = str(exc)
        final_status = "FAILED"
        rows_received = sum(o.rows_received for o in ctx.validation_outcomes.values())
        rows_accepted = sum(o.rows_accepted for o in ctx.validation_outcomes.values())
        rows_rejected = sum(o.rows_rejected for o in ctx.validation_outcomes.values())
        # Mark any open batches in this run FAILED without advancing watermarks.
        with get_connection(settings=cfg) as conn:
            for src, batch_id in ctx.batch_ids.items():
                if src not in ctx.skipped_sources:
                    mgr.mark_failed(conn, batch_id, error_msg)
            conn.commit()

    total_elapsed = time.perf_counter() - pipeline_start
    _finalize_pipeline_run_record(
        ctx=ctx,
        status=final_status,
        elapsed_seconds=total_elapsed,
        rows_received=rows_received,
        rows_accepted=rows_accepted,
        rows_rejected=rows_rejected,
        error_summary=error_msg,
    )
    return PipelineRunSummary(
        run_id=ctx.run_id,
        dag_id=DAG_ID,
        status=final_status,
        elapsed_seconds=total_elapsed,
        rows_received=rows_received,
        rows_accepted=rows_accepted,
        rows_rejected=rows_rejected,
        stage_timings=ctx.stage_timings,
        error_summary=error_msg,
    )


# ---------------------------------------------------------------------------
# Stage 6: Public Financial API Pipeline Orchestration (SEC EDGAR, FDIC, CFPB)
# ---------------------------------------------------------------------------


@dataclass
class PublicPipelineContext:
    """Shared execution state passed across the 10 tasks of a public domain pipeline run."""

    run_id: str
    domain: str
    dag_id: str
    dbt_tag: str
    sources: tuple[str, ...]
    adapter: PublicDomainAdapter
    incremental: bool = True
    force: bool = False
    full_refresh_gold: bool = False
    dbt_vars: dict[str, Any] | None = None
    triggered_by: str = "manual"
    options: dict[str, Any] = field(default_factory=dict)
    settings: Settings = field(default_factory=get_settings)

    fetch_results: dict[str, PublicFetchResult] = field(default_factory=dict)
    checksums: dict[str, str] = field(default_factory=dict)
    batch_ids: dict[str, str] = field(default_factory=dict)
    skipped_sources: set[str] = field(default_factory=set)
    validation_outcomes: dict[str, ValidationOutcome] = field(default_factory=dict)
    upsert_counts: dict[str, SilverUpsertCounts] = field(default_factory=dict)
    stage_timings: dict[str, float] = field(default_factory=dict)


def _record_public_pipeline_start(ctx: PublicPipelineContext) -> None:
    ensure_warehouse_ddl(settings=ctx.settings)
    with get_connection(settings=ctx.settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.pipeline_runs (
                    run_id, dag_id, data_origin, triggered_by, input_dir, is_incremental, status
                )
                VALUES (%s, %s, 'REAL_PUBLIC', %s, %s, %s, 'RUNNING');
                """,
                (ctx.run_id, ctx.dag_id, ctx.triggered_by, f"public_api:{ctx.domain}", ctx.incremental),
            )
        conn.commit()


def _finalize_public_pipeline_run_record(
    ctx: PublicPipelineContext,
    status: str,
    elapsed_seconds: float,
    rows_received: int,
    rows_accepted: int,
    rows_rejected: int,
    rows_inserted: int,
    rows_updated: int,
    error_summary: str | None = None,
) -> None:
    with get_connection(settings=ctx.settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE meta.pipeline_runs
                SET status = %s,
                    completed_at = NOW(),
                    duration_seconds = %s,
                    rows_received = %s,
                    rows_accepted = %s,
                    rows_rejected = %s,
                    rows_inserted = %s,
                    rows_updated = %s,
                    error_summary = %s
                WHERE run_id = %s;
                """,
                (
                    status,
                    round(elapsed_seconds, 3),
                    rows_received,
                    rows_accepted,
                    rows_rejected,
                    rows_inserted,
                    rows_updated,
                    error_summary[:2000] if error_summary else None,
                    ctx.run_id,
                ),
            )
        conn.commit()


def public_task_check_source_availability(ctx: PublicPipelineContext) -> str:
    ensure_warehouse_ddl(settings=ctx.settings)
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        fetched_list = ctx.adapter.fetch(
            ctx.settings,
            conn,
            incremental=ctx.incremental,
            **ctx.options,
        )
        for res in fetched_list:
            checksum = compute_records_checksum(
                res.source_name,
                res.records,
                empty_token=f"{res.source_endpoint}:{res.watermark_from}:{res.watermark_to}:{res.watermark_cursor}",
            )
            ctx.fetch_results[res.source_name] = res
            ctx.checksums[res.source_name] = checksum
            lines.append(
                f"{res.source_name}: endpoint={res.source_endpoint} fetched={res.rows_fetched} "
                f"records={len(res.records)} sha256={checksum[:12]}"
            )
    return "\n".join(lines)


def public_task_register_batch(ctx: PublicPipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in ctx.sources:
            res = ctx.fetch_results[src]
            checksum = ctx.checksums[src]
            if not ctx.force and len(res.records) > 0:
                existing = mgr.find_completed_batch(conn, src, checksum)
                if existing is not None:
                    ctx.skipped_sources.add(src)
                    ctx.batch_ids[src] = existing.batch_id
                    lines.append(
                        f"{src}: duplicate checksum {checksum[:12]} -> reusing batch {existing.batch_id}"
                    )
                    continue
            if not ctx.force:
                mgr.cleanup_incomplete_batches(conn, src, checksum)

            batch = mgr.register_batch(
                conn=conn,
                source_name=src,
                source_filename=res.source_endpoint,
                source_checksum=checksum,
                pipeline_run_id=ctx.run_id,
                is_incremental=ctx.incremental,
                watermark_from=res.watermark_from,
                watermark_to=res.watermark_to,
                data_origin="REAL_PUBLIC",
                source_endpoint=res.source_endpoint,
                rows_fetched=res.rows_fetched,
            )
            mgr.mark_running(conn, batch.batch_id)
            ctx.batch_ids[src] = batch.batch_id
            lines.append(f"{src}: registered batch {batch.batch_id} (origin=REAL_PUBLIC)")
        conn.commit()
    return "\n".join(lines)


def public_task_ingest_to_bronze(ctx: PublicPipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in ctx.sources:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped duplicate Bronze load")
                continue
            batch_id = ctx.batch_ids[src]
            res = ctx.fetch_results[src]
            with conn.cursor() as cur:
                cur.execute(f"DELETE FROM bronze.{src} WHERE batch_id = %s;", (batch_id,))
            loaded = copy_records_to_public_bronze(
                conn=conn,
                source_name=src,
                batch_id=batch_id,
                source_endpoint=res.source_endpoint,
                records=res.records,
            )
            mgr.update_bronze_counts(
                conn=conn,
                batch_id=batch_id,
                rows_received=len(res.records),
                rows_loaded=loaded,
                status="RUNNING",
                rows_fetched=res.rows_fetched,
            )
            lines.append(f"{src}: loaded {loaded} rows into bronze.{src} (batch={batch_id})")
        conn.commit()
    return "\n".join(lines)


def public_task_validate_and_profile(ctx: PublicPipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        cum_sec_ciks: set[str] | None = None
        if ctx.domain == "sec_edgar":
            with conn.cursor() as cur:
                cur.execute("SELECT DISTINCT cik FROM silver.sec_companies;")
                cum_sec_ciks = {str(r[0]).strip() for r in cur.fetchall() if r and r[0]}

        for src in ctx.sources:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped validation (duplicate batch)")
                continue
            batch_id = ctx.batch_ids[src]
            existing_wm, _, _ = mgr.get_watermark_state(conn, src)
            raw_df = fetch_public_bronze_batch_dataframe(conn, src, batch_id)
            if src == "sec_companyfacts" and cum_sec_ciks is not None:
                from ingestion.validators.sec_rules import validate_sec_companyfacts

                outcome = validate_sec_companyfacts(
                    raw_df,
                    batch_id,
                    conn,
                    existing_wm,
                    valid_ciks_override=cum_sec_ciks,
                )
            else:
                outcome = ctx.adapter.validate(src, raw_df, batch_id, conn, existing_wm)
            ctx.validation_outcomes[src] = outcome
            if src == "sec_submissions" and cum_sec_ciks is not None and not outcome.accepted_df.empty:
                cum_sec_ciks.update(outcome.accepted_df["cik"].tolist())
            lines.append(
                f"{src}: received={outcome.rows_received} accepted={outcome.rows_accepted} "
                f"rejected={outcome.rows_rejected} late={outcome.late_arrival_count}"
            )
    return "\n".join(lines)


def public_task_load_valid_silver(ctx: PublicPipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in ctx.sources:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped Silver load")
                continue
            batch_id = ctx.batch_ids[src]
            outcome = ctx.validation_outcomes.get(src)
            if outcome is None:
                existing_wm, _, _ = mgr.get_watermark_state(conn, src)
                raw_df = fetch_public_bronze_batch_dataframe(conn, src, batch_id)
                outcome = ctx.adapter.validate(src, raw_df, batch_id, conn, existing_wm)
                ctx.validation_outcomes[src] = outcome
            counts = bulk_upsert_public_silver(conn, src, outcome.accepted_df)
            ctx.upsert_counts[src] = counts
            lines.append(
                f"{src}: accepted={counts.rows_accepted} inserted={counts.rows_inserted} "
                f"updated={counts.rows_updated} unchanged={counts.rows_unchanged}"
            )
        conn.commit()
    return "\n".join(lines)


def public_task_write_quarantine(ctx: PublicPipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in ctx.sources:
            if src in ctx.skipped_sources:
                lines.append(f"{src}: skipped Quarantine write")
                continue
            batch_id = ctx.batch_ids[src]
            outcome = ctx.validation_outcomes.get(src)
            if outcome is None:
                existing_wm, _, _ = mgr.get_watermark_state(conn, src)
                raw_df = fetch_public_bronze_batch_dataframe(conn, src, batch_id)
                outcome = ctx.adapter.validate(src, raw_df, batch_id, conn, existing_wm)
                ctx.validation_outcomes[src] = outcome
            bulk_insert_public_quarantine(conn, outcome.issues_df)
            lines.append(f"{src}: recorded {len(outcome.issues_df)} quarantine issues")
        conn.commit()
    return "\n".join(lines)


def public_task_build_gold(ctx: PublicPipelineContext) -> str:
    cmd = ["run", "--full-refresh"] if ctx.full_refresh_gold else ["run"]
    cmd.extend(["--select", "dim_date", f"tag:{ctx.dbt_tag}"])
    if ctx.dbt_vars is not None:
        cmd.extend(["--vars", json.dumps(ctx.dbt_vars)])
    run_res = run_dbt(cmd, settings=ctx.settings)
    if run_res.returncode != 0:
        raise RuntimeError(f"dbt run failed for tag:{ctx.dbt_tag}:\n{run_res.stdout}\n{run_res.stderr}")
    return f"dbt {' '.join(cmd)} ({run_res.elapsed_seconds:.2f}s)\n{run_res.stdout[-1500:]}"


def public_task_run_dbt_tests(ctx: PublicPipelineContext) -> str:
    cmd = ["test", "--select", f"tag:{ctx.dbt_tag}"]
    test_res = run_dbt(cmd, settings=ctx.settings)
    if test_res.returncode != 0:
        raise RuntimeError(f"dbt test failed for tag:{ctx.dbt_tag}:\n{test_res.stdout}\n{test_res.stderr}")
    return f"dbt test tag:{ctx.dbt_tag} passed in {test_res.elapsed_seconds:.2f}s\n{test_res.stdout[-1500:]}"


def public_task_calculate_quality_metrics(ctx: PublicPipelineContext) -> str:
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in ctx.sources:
            if src in ctx.skipped_sources:
                continue
            outcome = ctx.validation_outcomes.get(src)
            if outcome is None:
                continue
            counts = ctx.upsert_counts.get(
                src,
                SilverUpsertCounts(
                    rows_accepted=outcome.rows_accepted,
                    rows_inserted=0,
                    rows_updated=0,
                    rows_unchanged=0,
                ),
            )
            score = upsert_public_quality_metrics(conn, ctx.batch_ids[src], outcome, counts)
            lines.append(
                f"{src}: quality_score={score:.2f}% (accepted={outcome.rows_accepted}, "
                f"rejected={outcome.rows_rejected}, inserted={counts.rows_inserted}, updated={counts.rows_updated})"
            )
        conn.commit()
    return "\n".join(lines) or "No new public batches needed quality metric recalculation."


def _compute_accepted_public_watermark(
    source_name: str,
    accepted_df: Any,
    fallback_wm: datetime | None,
    fallback_cursor: str | None,
) -> tuple[datetime | None, str | None]:
    """Compute candidate watermark strictly from validated Silver rows (falling back to fetch metadata only when valid)."""
    if accepted_df is None or getattr(accepted_df, "empty", True):
        return None, None
    if source_name in ("sec_submissions", "sec_companyfacts"):
        from ingestion.adapters.sec_edgar import _accepted_watermark_for_source

        return _accepted_watermark_for_source(source_name, accepted_df)
    if source_name in ("fdic_institutions", "fdic_financials"):
        from ingestion.adapters.fdic import _accepted_watermark_for_fdic_source

        return _accepted_watermark_for_fdic_source(source_name, accepted_df, None, None)
    if source_name == "cfpb_complaints":
        from ingestion.adapters.cfpb import _accepted_watermark_for_cfpb

        return _accepted_watermark_for_cfpb(accepted_df, None, None)
    return fallback_wm, fallback_cursor


def public_task_finalize_batch(ctx: PublicPipelineContext) -> str:
    mgr = BatchManager()
    lines: list[str] = []
    with get_connection(settings=ctx.settings) as conn:
        for src in ctx.sources:
            res = ctx.fetch_results[src]
            batch_id = ctx.batch_ids[src]
            if src in ctx.skipped_sources:
                if src in PUBLIC_WATERMARK_COLUMNS and (
                    res.watermark_to is not None or res.watermark_cursor is not None
                ):
                    _, _, saved_lb = mgr.get_watermark_state(conn, src)
                    mgr.commit_watermark(
                        conn=conn,
                        source_name=src,
                        watermark_column=PUBLIC_WATERMARK_COLUMNS[src],
                        watermark_value=res.watermark_to,
                        batch_id=batch_id,
                        lookback_days=saved_lb,
                        watermark_cursor=res.watermark_cursor,
                    )
                continue

            outcome = ctx.validation_outcomes[src]
            counts = ctx.upsert_counts.get(
                src,
                SilverUpsertCounts(
                    rows_accepted=outcome.rows_accepted,
                    rows_inserted=0,
                    rows_updated=0,
                    rows_unchanged=0,
                ),
            )
            status = mgr.finalize_batch(
                conn=conn,
                batch_id=batch_id,
                rows_accepted=outcome.rows_accepted,
                rows_rejected=outcome.rows_rejected,
                duplicate_count=outcome.duplicate_count,
                late_arrival_count=outcome.late_arrival_count,
                rows_fetched=res.rows_fetched,
                rows_inserted=counts.rows_inserted,
                rows_updated=counts.rows_updated,
                rows_unchanged=counts.rows_unchanged,
            )
            wm_to, wm_cursor = _compute_accepted_public_watermark(
                src,
                outcome.accepted_df,
                res.watermark_to,
                res.watermark_cursor,
            )
            if src in PUBLIC_WATERMARK_COLUMNS and (wm_to is not None or wm_cursor is not None):
                _, _, saved_lb = mgr.get_watermark_state(conn, src)
                mgr.commit_watermark(
                    conn=conn,
                    source_name=src,
                    watermark_column=PUBLIC_WATERMARK_COLUMNS[src],
                    watermark_value=wm_to,
                    batch_id=batch_id,
                    lookback_days=saved_lb,
                    watermark_cursor=wm_cursor,
                )
            lines.append(
                f"{src}: finalized batch={batch_id} status={status} "
                f"(inserted={counts.rows_inserted}, updated={counts.rows_updated})"
            )
        conn.commit()
    return "\n".join(lines) or "All public batches were duplicates; watermarks verified."


PUBLIC_TASK_CALLABLES: dict[str, Callable[[PublicPipelineContext], str]] = {
    "check_source_availability": public_task_check_source_availability,
    "register_batch": public_task_register_batch,
    "ingest_to_bronze": public_task_ingest_to_bronze,
    "validate_and_profile": public_task_validate_and_profile,
    "load_valid_silver": public_task_load_valid_silver,
    "write_quarantine": public_task_write_quarantine,
    "build_gold": public_task_build_gold,
    "run_dbt_tests": public_task_run_dbt_tests,
    "calculate_quality_metrics": public_task_calculate_quality_metrics,
    "finalize_batch": public_task_finalize_batch,
}


def run_public_pipeline(
    domain: str,
    *,
    incremental: bool = True,
    force: bool = False,
    full_refresh_gold: bool = False,
    dbt_vars: dict[str, Any] | None = None,
    triggered_by: str = "manual",
    max_retries: int = 2,
    retry_delay_seconds: float = 0.0,
    settings: Settings | None = None,
    task_overrides: dict[str, Callable[[PublicPipelineContext], str]] | None = None,
    **options: Any,
) -> PipelineRunSummary:
    """Execute the 10-task public financial data pipeline (SEC EDGAR, FDIC, or CFPB).

    Watermarks and `meta.source_registry.last_successful_ingested_at` are committed ONLY in
    `finalize_batch` after `build_gold` and `run_dbt_tests` pass.
    """
    if domain not in DOMAIN_SPECS:
        raise ValueError(f"Unsupported public data domain '{domain}'. Expected one of {sorted(DOMAIN_SPECS)}.")

    cfg = settings or get_settings()
    adapter = get_domain_adapter(domain)
    spec = DOMAIN_SPECS[domain]

    ctx = PublicPipelineContext(
        run_id=_new_run_id(),
        domain=domain,
        dag_id=spec["dag_id"],
        dbt_tag=spec["dbt_tag"],
        sources=tuple(spec["sources"]),
        adapter=adapter,
        incremental=incremental,
        force=force,
        full_refresh_gold=full_refresh_gold,
        dbt_vars=dbt_vars,
        triggered_by=triggered_by,
        options=dict(options),
        settings=cfg,
    )
    _record_public_pipeline_start(ctx)

    callables = dict(PUBLIC_TASK_CALLABLES)
    if task_overrides:
        callables.update(task_overrides)

    pipeline_start = time.perf_counter()
    mgr = BatchManager()
    error_msg: str | None = None

    try:
        for task_id in PIPELINE_TASK_ORDER:
            fn = callables[task_id]
            last_exc: Exception | None = None
            for attempt in range(1, max_retries + 2):
                task_start = time.perf_counter()
                try:
                    output = fn(ctx)
                    dur = time.perf_counter() - task_start
                    ctx.stage_timings[task_id] = dur
                    _record_task_attempt(ctx, task_id, attempt, "SUCCEEDED", dur, output)  # type: ignore[arg-type]
                    last_exc = None
                    break
                except Exception as exc:
                    dur = time.perf_counter() - task_start
                    last_exc = exc
                    _record_task_attempt(ctx, task_id, attempt, "FAILED", dur, str(exc))  # type: ignore[arg-type]
                    if attempt <= max_retries and retry_delay_seconds > 0:
                        time.sleep(retry_delay_seconds)
            if last_exc is not None:
                raise last_exc

        rows_fetched = sum(r.rows_fetched for r in ctx.fetch_results.values())
        rows_received = sum(o.rows_received for o in ctx.validation_outcomes.values())
        rows_accepted = sum(o.rows_accepted for o in ctx.validation_outcomes.values())
        rows_rejected = sum(o.rows_rejected for o in ctx.validation_outcomes.values())
        rows_inserted = sum(c.rows_inserted for c in ctx.upsert_counts.values())
        rows_updated = sum(c.rows_updated for c in ctx.upsert_counts.values())
        rows_unchanged = sum(c.rows_unchanged for c in ctx.upsert_counts.values())
        final_status = "SUCCEEDED" if rows_rejected == 0 else "PARTIALLY_SUCCEEDED"
    except Exception as exc:
        error_msg = str(exc)
        final_status = "FAILED"
        rows_fetched = sum(r.rows_fetched for r in ctx.fetch_results.values())
        rows_received = sum(o.rows_received for o in ctx.validation_outcomes.values())
        rows_accepted = sum(o.rows_accepted for o in ctx.validation_outcomes.values())
        rows_rejected = sum(o.rows_rejected for o in ctx.validation_outcomes.values())
        rows_inserted = sum(c.rows_inserted for c in ctx.upsert_counts.values())
        rows_updated = sum(c.rows_updated for c in ctx.upsert_counts.values())
        rows_unchanged = sum(c.rows_unchanged for c in ctx.upsert_counts.values())
        with get_connection(settings=cfg) as conn:
            for src, batch_id in ctx.batch_ids.items():
                if src not in ctx.skipped_sources:
                    mgr.mark_failed(conn, batch_id, error_msg)
            conn.commit()

    total_elapsed = time.perf_counter() - pipeline_start
    _finalize_public_pipeline_run_record(
        ctx=ctx,
        status=final_status,
        elapsed_seconds=total_elapsed,
        rows_received=rows_received,
        rows_accepted=rows_accepted,
        rows_rejected=rows_rejected,
        rows_inserted=rows_inserted,
        rows_updated=rows_updated,
        error_summary=error_msg,
    )
    return PipelineRunSummary(
        run_id=ctx.run_id,
        dag_id=ctx.dag_id,
        status=final_status,
        elapsed_seconds=total_elapsed,
        rows_received=rows_received,
        rows_accepted=rows_accepted,
        rows_rejected=rows_rejected,
        stage_timings=ctx.stage_timings,
        error_summary=error_msg,
        data_origin="REAL_PUBLIC",
        rows_fetched=rows_fetched,
        rows_inserted=rows_inserted,
        rows_updated=rows_updated,
        rows_unchanged=rows_unchanged,
    )

