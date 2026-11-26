"""Shared Bronze/Silver/Quarantine ingestion engine for keyless public financial APIs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import logging
import time
from typing import Any

import numpy as np
import pandas as pd
import psycopg
from psycopg import sql

from ingestion.adapters import PublicSourceValidatorFn, get_source_validator
from ingestion.batch_manager import BatchManager
from ingestion.loaders.silver_loader import _bulk_insert_quarantine
from ingestion.sources.public_schemas import (
    PUBLIC_SOURCE_SCHEMAS,
    PUBLIC_WATERMARK_COLUMNS,
)
from ingestion.validators.rules import QUALITY_SCORE_FORMULA, ValidationOutcome

logger = logging.getLogger(__name__)

RAW_PAYLOAD_KEY = "_raw_payload"


@dataclass(frozen=True)
class PublicBronzeLoadResult:
    """Outcome summary of loading public API records into Bronze."""

    source_name: str
    batch_id: str
    source_endpoint: str
    source_checksum: str
    rows_fetched: int
    rows_received: int
    rows_loaded: int
    skipped_duplicate: bool
    status: str
    watermark_from: datetime | None
    watermark_to: datetime | None
    watermark_cursor: str | None
    elapsed_seconds: float


@dataclass(frozen=True)
class SilverUpsertCounts:
    """Exact Silver row accounting returned by hash-aware ON CONFLICT upsert."""

    rows_accepted: int
    rows_inserted: int
    rows_updated: int
    rows_unchanged: int


@dataclass(frozen=True)
class PublicSilverLoadResult:
    """Outcome summary after validating a public Bronze batch into Silver & Quarantine."""

    source_name: str
    batch_id: str
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    rows_inserted: int
    rows_updated: int
    rows_unchanged: int
    duplicate_count: int
    late_arrival_count: int
    quality_score_pct: float
    status: str
    elapsed_seconds: float


def compute_record_hash(payload: Mapping[str, Any]) -> str:
    """Compute a deterministic SHA-256 hex digest over a canonicalized record dict."""
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_records_checksum(
    source_name: str,
    records: Sequence[Mapping[str, Any]],
    *,
    empty_token: str = "",
) -> str:
    """Compute a deterministic SHA-256 batch checksum over canonicalized API records."""
    hasher = hashlib.sha256()
    hasher.update(source_name.encode("utf-8"))
    hasher.update(b"\n")
    if not records:
        hasher.update(f"EMPTY:{empty_token}".encode("utf-8"))
        return hasher.hexdigest()

    for rec in records:
        raw_obj = rec.get(RAW_PAYLOAD_KEY)
        payload = raw_obj if isinstance(raw_obj, Mapping) else {k: v for k, v in rec.items() if k != RAW_PAYLOAD_KEY}
        canonical = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            default=str,
        )
        hasher.update(canonical.encode("utf-8"))
        hasher.update(b"\n")
    return hasher.hexdigest()


def _coerce_bronze_cell(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str)
    return str(value)


def copy_records_to_public_bronze(
    conn: psycopg.Connection,
    source_name: str,
    batch_id: str,
    source_endpoint: str,
    records: Sequence[Mapping[str, Any]],
    chunk_size: int = 50_000,
) -> int:
    """Bulk-stream raw public API records into bronze.<source_name> via PostgreSQL COPY."""
    if source_name not in PUBLIC_SOURCE_SCHEMAS:
        raise ValueError(f"Unsupported public source '{source_name}'.")
    total_rows = len(records)
    if total_rows == 0:
        return 0

    schema = PUBLIC_SOURCE_SCHEMAS[source_name]
    bronze_schema_name, bronze_table_name = schema.bronze_table.split(".")
    source_cols = list(schema.column_names)
    target_cols = [
        "batch_id",
        "source_filename",
        "source_row_number",
        "record_hash",
        "raw_payload",
        *source_cols,
    ]
    copy_stmt = sql.SQL("COPY {table} ({cols}) FROM STDIN").format(
        table=sql.Identifier(bronze_schema_name, bronze_table_name),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in target_cols),
    )

    loaded = 0
    with conn.cursor() as cur:
        for start in range(0, total_rows, chunk_size):
            end = min(total_rows, start + chunk_size)
            with cur.copy(copy_stmt) as copy:
                for idx in range(start, end):
                    rec = records[idx]
                    raw_obj = rec.get(RAW_PAYLOAD_KEY)
                    payload_dict = (
                        raw_obj
                        if isinstance(raw_obj, Mapping)
                        else {k: v for k, v in rec.items() if k != RAW_PAYLOAD_KEY}
                    )
                    payload_json = json.dumps(
                        payload_dict,
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False,
                        default=str,
                    )
                    rec_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
                    raw_values = [_coerce_bronze_cell(rec.get(col)) for col in source_cols]
                    copy.write_row(
                        (
                            batch_id,
                            source_endpoint,
                            idx + 1,
                            rec_hash,
                            payload_json,
                            *raw_values,
                        )
                    )
            loaded += end - start
    return loaded


def ingest_api_records_to_bronze(
    conn: psycopg.Connection,
    source_name: str,
    records: Sequence[Mapping[str, Any]],
    *,
    source_endpoint: str,
    batch_manager: BatchManager | None = None,
    pipeline_run_id: str | None = None,
    incremental: bool = False,
    watermark_from: datetime | None = None,
    watermark_to: datetime | None = None,
    watermark_cursor: str | None = None,
    rows_fetched: int | None = None,
    source_checksum: str | None = None,
    force: bool = False,
    finalize_bronze_only: bool = False,
) -> PublicBronzeLoadResult:
    """Register a REAL_PUBLIC batch, enforce checksum idempotency, and COPY API records to Bronze."""
    if source_name not in PUBLIC_SOURCE_SCHEMAS:
        raise ValueError(f"Unsupported public source '{source_name}'.")

    started = time.perf_counter()
    mgr = batch_manager or BatchManager()
    schema = PUBLIC_SOURCE_SCHEMAS[source_name]
    effective_fetched = len(records) if rows_fetched is None else int(rows_fetched)
    rows_received = len(records)
    checksum = source_checksum or compute_records_checksum(
        source_name,
        records,
        empty_token=f"{source_endpoint}:{watermark_from}:{watermark_to}:{watermark_cursor}",
    )

    if not force and rows_received > 0:
        completed = mgr.find_completed_batch(conn, source_name, checksum)
        if completed is not None:
            elapsed = time.perf_counter() - started
            logger.info(
                "Skipping duplicate public API batch source=%s checksum=%s existing_batch_id=%s",
                source_name,
                checksum[:12],
                completed.batch_id,
            )
            return PublicBronzeLoadResult(
                source_name=source_name,
                batch_id=completed.batch_id,
                source_endpoint=source_endpoint,
                source_checksum=checksum,
                rows_fetched=effective_fetched,
                rows_received=rows_received,
                rows_loaded=0,
                skipped_duplicate=True,
                status="DUPLICATE_SKIPPED",
                watermark_from=watermark_from,
                watermark_to=completed.watermark_to,
                watermark_cursor=watermark_cursor,
                elapsed_seconds=elapsed,
            )

    if not force:
        mgr.cleanup_incomplete_batches(conn, source_name, checksum)

    batch = mgr.register_batch(
        conn=conn,
        source_name=source_name,
        source_filename=source_endpoint,
        source_checksum=checksum,
        pipeline_run_id=pipeline_run_id,
        is_incremental=incremental,
        watermark_from=watermark_from,
        watermark_to=watermark_to,
        data_origin="REAL_PUBLIC",
        source_endpoint=source_endpoint,
        rows_fetched=effective_fetched,
    )
    mgr.mark_running(conn, batch.batch_id)
    conn.commit()

    try:
        bronze_schema_name, bronze_table_name = schema.bronze_table.split(".")
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("DELETE FROM {tbl} WHERE batch_id = %s;").format(
                    tbl=sql.Identifier(bronze_schema_name, bronze_table_name)
                ),
                (batch.batch_id,),
            )
        loaded = copy_records_to_public_bronze(
            conn=conn,
            source_name=source_name,
            batch_id=batch.batch_id,
            source_endpoint=source_endpoint,
            records=records,
        )
        target_status = "SUCCEEDED" if finalize_bronze_only else "RUNNING"
        mgr.update_bronze_counts(
            conn=conn,
            batch_id=batch.batch_id,
            rows_received=rows_received,
            rows_loaded=loaded,
            status=target_status,
            rows_fetched=effective_fetched,
        )
        if finalize_bronze_only and (watermark_to is not None or watermark_cursor is not None):
            _, _, saved_lb = mgr.get_watermark_state(conn, source_name)
            mgr.commit_watermark(
                conn=conn,
                source_name=source_name,
                watermark_column=PUBLIC_WATERMARK_COLUMNS[source_name],
                watermark_value=watermark_to,
                batch_id=batch.batch_id,
                lookback_days=saved_lb,
                watermark_cursor=watermark_cursor,
            )
        conn.commit()
    except Exception as exc:
        conn.rollback()
        mgr.mark_failed(conn, batch.batch_id, f"Public Bronze load failed: {exc}")
        conn.commit()
        raise

    elapsed = time.perf_counter() - started
    return PublicBronzeLoadResult(
        source_name=source_name,
        batch_id=batch.batch_id,
        source_endpoint=source_endpoint,
        source_checksum=checksum,
        rows_fetched=effective_fetched,
        rows_received=rows_received,
        rows_loaded=loaded,
        skipped_duplicate=False,
        status=target_status,
        watermark_from=watermark_from,
        watermark_to=watermark_to,
        watermark_cursor=watermark_cursor,
        elapsed_seconds=elapsed,
    )


def fetch_public_bronze_batch_dataframe(
    conn: psycopg.Connection,
    source_name: str,
    batch_id: str,
) -> pd.DataFrame:
    """Read a Bronze batch for a public source into a DataFrame preserving row lineage and record_hash."""
    if source_name not in PUBLIC_SOURCE_SCHEMAS:
        raise ValueError(f"Unsupported public source '{source_name}'.")
    schema = PUBLIC_SOURCE_SCHEMAS[source_name]
    bronze_schema_name, bronze_table_name = schema.bronze_table.split(".")
    select_cols = [
        sql.Identifier("bronze_row_id"),
        sql.Identifier("source_row_number"),
        sql.Identifier("record_hash"),
        sql.SQL("raw_payload::text AS raw_payload_json"),
        *(sql.Identifier(c) for c in schema.column_names),
    ]
    query = sql.SQL(
        "SELECT {cols} FROM {table} WHERE batch_id = %s ORDER BY source_row_number ASC;"
    ).format(
        cols=sql.SQL(", ").join(select_cols),
        table=sql.Identifier(bronze_schema_name, bronze_table_name),
    )
    out_cols = [
        "bronze_row_id",
        "source_row_number",
        "record_hash",
        "raw_payload_json",
        *schema.column_names,
    ]
    with conn.cursor() as cur:
        cur.execute(query, (batch_id,))
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=out_cols)


def _normalize_silver_copy_cell(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (dict, list)):
        return json.dumps(val, separators=(",", ":"), ensure_ascii=False, default=str)
    if isinstance(val, pd.Timestamp):
        return None if pd.isna(val) else val.to_pydatetime()
    if isinstance(val, np.generic):
        py_val = val.item()
        if isinstance(py_val, float) and np.isnan(py_val):
            return None
        return py_val
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    return val


def bulk_upsert_public_silver(
    conn: psycopg.Connection,
    source_name: str,
    accepted_df: pd.DataFrame,
    chunk_size: int = 50_000,
) -> SilverUpsertCounts:
    """Bulk-upsert validated Silver rows via temp table and compute exact (inserted, updated, unchanged)."""
    if source_name not in PUBLIC_SOURCE_SCHEMAS:
        raise ValueError(f"Unsupported public source '{source_name}'.")

    total_accepted = len(accepted_df)
    if total_accepted == 0:
        return SilverUpsertCounts(
            rows_accepted=0,
            rows_inserted=0,
            rows_updated=0,
            rows_unchanged=0,
        )

    schema = PUBLIC_SOURCE_SCHEMAS[source_name]
    silver_schema_name, silver_table_name = schema.silver_table.split(".")
    cols = list(schema.silver_columns)
    missing_cols = [c for c in cols if c not in accepted_df.columns]
    if missing_cols:
        raise ValueError(
            f"Accepted Silver DataFrame for '{source_name}' is missing required columns: "
            f"{', '.join(missing_cols)}"
        )

    tmp_name = f"tmp_silver_{source_name}"
    target_ident = sql.Identifier(silver_schema_name, silver_table_name)
    tmp_ident = sql.Identifier(tmp_name)
    cols_sql = sql.SQL(", ").join(sql.Identifier(c) for c in cols)
    conflict_sql = sql.SQL(", ").join(sql.Identifier(c) for c in schema.silver_conflict_columns)
    update_cols = [c for c in cols if c not in schema.silver_conflict_columns]
    set_clauses = [
        sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c)) for c in update_cols
    ]
    set_clauses.append(sql.SQL("cleaned_at = NOW()"))

    with conn.cursor() as cur:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {tmp};").format(tmp=tmp_ident))
        cur.execute(
            sql.SQL(
                "CREATE TEMP TABLE {tmp} ON COMMIT DROP AS SELECT {cols} FROM {target} WHERE FALSE;"
            ).format(
                tmp=tmp_ident,
                cols=cols_sql,
                target=target_ident,
            )
        )
        copy_stmt = sql.SQL("COPY {tmp} ({cols}) FROM STDIN").format(
            tmp=tmp_ident,
            cols=cols_sql,
        )
        col_lists = [accepted_df[c].tolist() for c in cols]
        for start in range(0, total_accepted, chunk_size):
            end = min(total_accepted, start + chunk_size)
            with cur.copy(copy_stmt) as copy:
                for idx in range(start, end):
                    row = tuple(_normalize_silver_copy_cell(lst[idx]) for lst in col_lists)
                    copy.write_row(row)

        upsert_stmt = sql.SQL(
            """
            INSERT INTO {target} ({cols}, cleaned_at)
            SELECT {cols}, NOW()
            FROM {tmp}
            ON CONFLICT ({conflict_cols}) DO UPDATE SET
                {set_sql}
            WHERE {target}.record_hash IS DISTINCT FROM EXCLUDED.record_hash
            RETURNING (xmax = 0) AS is_insert;
            """
        ).format(
            target=target_ident,
            cols=cols_sql,
            tmp=tmp_ident,
            conflict_cols=conflict_sql,
            set_sql=sql.SQL(", ").join(set_clauses),
        )
        cur.execute(upsert_stmt)
        returned = cur.fetchall()

    rows_inserted = sum(1 for r in returned if bool(r[0]))
    rows_updated = sum(1 for r in returned if not bool(r[0]))
    rows_unchanged = max(0, total_accepted - rows_inserted - rows_updated)
    return SilverUpsertCounts(
        rows_accepted=total_accepted,
        rows_inserted=rows_inserted,
        rows_updated=rows_updated,
        rows_unchanged=rows_unchanged,
    )


def bulk_insert_public_quarantine(
    conn: psycopg.Connection,
    issues_df: pd.DataFrame,
    chunk_size: int = 50_000,
) -> None:
    """Write public source validation issues into quarantine.validation_issues idempotently."""
    _bulk_insert_quarantine(conn, issues_df, chunk_size=chunk_size)


def upsert_public_quality_metrics(
    conn: psycopg.Connection,
    batch_id: str,
    outcome: ValidationOutcome,
    upsert_counts: SilverUpsertCounts,
) -> float:
    """Insert or update meta.quality_run_metrics including granular Silver upsert counts."""
    score = (
        round(100.0 * outcome.rows_accepted / outcome.rows_received, 2)
        if outcome.rows_received > 0
        else 100.0
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO meta.quality_run_metrics (
                batch_id, source_name, rows_received, rows_accepted, rows_rejected,
                duplicate_count, null_failure_count, invalid_format_count,
                invalid_domain_or_range_count, referential_failure_count,
                late_arrival_count, rows_inserted, rows_updated, rows_unchanged,
                quality_score_pct, score_formula, calculated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (batch_id) DO UPDATE SET
                rows_received = EXCLUDED.rows_received,
                rows_accepted = EXCLUDED.rows_accepted,
                rows_rejected = EXCLUDED.rows_rejected,
                duplicate_count = EXCLUDED.duplicate_count,
                null_failure_count = EXCLUDED.null_failure_count,
                invalid_format_count = EXCLUDED.invalid_format_count,
                invalid_domain_or_range_count = EXCLUDED.invalid_domain_or_range_count,
                referential_failure_count = EXCLUDED.referential_failure_count,
                late_arrival_count = EXCLUDED.late_arrival_count,
                rows_inserted = EXCLUDED.rows_inserted,
                rows_updated = EXCLUDED.rows_updated,
                rows_unchanged = EXCLUDED.rows_unchanged,
                quality_score_pct = EXCLUDED.quality_score_pct,
                score_formula = EXCLUDED.score_formula,
                calculated_at = NOW();
            """,
            (
                batch_id,
                outcome.source_name,
                outcome.rows_received,
                outcome.rows_accepted,
                outcome.rows_rejected,
                outcome.duplicate_count,
                outcome.null_failure_count,
                outcome.invalid_format_count,
                outcome.invalid_domain_or_range_count,
                outcome.referential_failure_count,
                outcome.late_arrival_count,
                upsert_counts.rows_inserted,
                upsert_counts.rows_updated,
                upsert_counts.rows_unchanged,
                score,
                QUALITY_SCORE_FORMULA,
            ),
        )
    return score


def validate_and_load_public_silver(
    conn: psycopg.Connection,
    source_name: str,
    batch_id: str,
    *,
    validator_fn: PublicSourceValidatorFn | Callable[..., ValidationOutcome] | None = None,
    precomputed_outcome: ValidationOutcome | None = None,
    batch_manager: BatchManager | None = None,
    finalize_batch_status: bool = True,
    commit_watermark: bool = True,
    watermark_to_override: datetime | None = None,
    watermark_cursor: str | None = None,
) -> PublicSilverLoadResult:
    """Validate a public Bronze batch, upsert Silver with hash diffing, write Quarantine, and finalize."""
    if source_name not in PUBLIC_SOURCE_SCHEMAS:
        raise ValueError(f"Unsupported public source '{source_name}'.")

    started = time.perf_counter()
    mgr = batch_manager or BatchManager()

    try:
        existing_wm, _, saved_lookback = mgr.get_watermark_state(conn, source_name)
        if precomputed_outcome is not None:
            outcome = precomputed_outcome
        else:
            raw_df = fetch_public_bronze_batch_dataframe(conn, source_name, batch_id)
            resolved_validator = validator_fn or get_source_validator(source_name)
            outcome = resolved_validator(raw_df, batch_id, conn, existing_wm)

        upsert_counts = bulk_upsert_public_silver(conn, source_name, outcome.accepted_df)
        bulk_insert_public_quarantine(conn, outcome.issues_df)
        score = upsert_public_quality_metrics(conn, batch_id, outcome, upsert_counts)

        if finalize_batch_status:
            status = mgr.finalize_batch(
                conn=conn,
                batch_id=batch_id,
                rows_accepted=outcome.rows_accepted,
                rows_rejected=outcome.rows_rejected,
                duplicate_count=outcome.duplicate_count,
                late_arrival_count=outcome.late_arrival_count,
                rows_inserted=upsert_counts.rows_inserted,
                rows_updated=upsert_counts.rows_updated,
                rows_unchanged=upsert_counts.rows_unchanged,
            )
            if commit_watermark and source_name in PUBLIC_WATERMARK_COLUMNS:
                target_wm = watermark_to_override
                if target_wm is None:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT watermark_to FROM meta.ingestion_batches WHERE batch_id = %s;",
                            (batch_id,),
                        )
                        wm_row = cur.fetchone()
                    if wm_row and wm_row[0] is not None:
                        target_wm = wm_row[0]
                if target_wm is not None or watermark_cursor is not None:
                    mgr.commit_watermark(
                        conn=conn,
                        source_name=source_name,
                        watermark_column=PUBLIC_WATERMARK_COLUMNS[source_name],
                        watermark_value=target_wm,
                        batch_id=batch_id,
                        lookback_days=saved_lookback,
                        watermark_cursor=watermark_cursor,
                    )
        else:
            status = "SUCCEEDED" if outcome.rows_rejected == 0 else "PARTIALLY_SUCCEEDED"
        conn.commit()
    except Exception as exc:
        conn.rollback()
        mgr.mark_failed(conn, batch_id, f"Public Silver/Quarantine load failed: {exc}")
        conn.commit()
        raise

    elapsed = time.perf_counter() - started
    return PublicSilverLoadResult(
        source_name=source_name,
        batch_id=batch_id,
        rows_received=outcome.rows_received,
        rows_accepted=outcome.rows_accepted,
        rows_rejected=outcome.rows_rejected,
        rows_inserted=upsert_counts.rows_inserted,
        rows_updated=upsert_counts.rows_updated,
        rows_unchanged=upsert_counts.rows_unchanged,
        duplicate_count=outcome.duplicate_count,
        late_arrival_count=outcome.late_arrival_count,
        quality_score_pct=score,
        status=status,
        elapsed_seconds=elapsed,
    )
