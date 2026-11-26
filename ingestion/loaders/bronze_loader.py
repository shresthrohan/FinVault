"""High-throughput idempotent Bronze layer CSV loader."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import logging
from pathlib import Path
import time

import psycopg
from psycopg import sql

from ingestion.batch_manager import BatchManager
from ingestion.readers.csv_reader import (
    WATERMARK_COLUMNS,
    CsvReadResult,
    CsvValidationError,
    compute_file_sha256,
    read_source_csv,
)
from ingestion.sources.schemas import SOURCE_SCHEMAS

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BronzeLoadResult:
    """Outcome summary of loading a source CSV file into Bronze."""

    source_name: str
    batch_id: str
    source_filename: str
    source_checksum: str
    rows_received: int
    rows_loaded: int
    skipped_duplicate: bool
    status: str
    watermark_to: datetime | None
    elapsed_seconds: float


def _copy_chunk_to_bronze(
    conn: psycopg.Connection,
    source_name: str,
    batch_id: str,
    filename: str,
    read_result: CsvReadResult,
    chunk_size: int = 50_000,
) -> int:
    schema = SOURCE_SCHEMAS[source_name]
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
        table=sql.Identifier("bronze", source_name),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in target_cols),
    )

    df = read_result.dataframe
    total_rows = len(df)
    if total_rows == 0:
        return 0

    col_arrays = [df[col].tolist() for col in source_cols]
    row_numbers = df["source_row_number"].tolist()

    loaded = 0
    with conn.cursor() as cur:
        for start in range(0, total_rows, chunk_size):
            end = min(total_rows, start + chunk_size)
            with cur.copy(copy_stmt) as copy:
                for i in range(start, end):
                    raw_values = [arr[i] for arr in col_arrays]
                    payload_dict = dict(zip(source_cols, raw_values))
                    payload_json = json.dumps(payload_dict, separators=(",", ":"), ensure_ascii=False)
                    rec_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
                    copy.write_row(
                        (
                            batch_id,
                            filename,
                            int(row_numbers[i]),
                            rec_hash,
                            payload_json,
                            *raw_values,
                        )
                    )
            loaded += end - start
    return loaded


def ingest_csv_to_bronze(
    conn: psycopg.Connection,
    source_name: str,
    file_path: Path | str,
    batch_manager: BatchManager | None = None,
    pipeline_run_id: str | None = None,
    incremental: bool = False,
    apply_watermark_filter: bool = False,
    lookback_days: int = 7,
    force: bool = False,
    finalize_bronze_only: bool = True,
) -> BronzeLoadResult:
    """Validate CSV structure, enforce batch idempotency, and load unchanged rows into Bronze."""
    started = time.perf_counter()
    mgr = batch_manager or BatchManager()
    path = Path(file_path)

    if source_name not in SOURCE_SCHEMAS:
        raise CsvValidationError(f"Unsupported source '{source_name}'.")

    existing_wm, saved_lookback = mgr.get_watermark(conn, source_name)
    effective_lookback = lookback_days if lookback_days is not None else saved_lookback

    try:
        read_result = read_source_csv(
            source_name=source_name,
            file_path=path,
            watermark_value=existing_wm if incremental else None,
            lookback_days=effective_lookback,
            apply_watermark_filter=apply_watermark_filter and incremental,
        )
    except CsvValidationError as exc:
        checksum = compute_file_sha256(path) if path.exists() and path.is_file() else ("0" * 64)
        failed_batch = mgr.register_batch(
            conn=conn,
            source_name=source_name,
            source_filename=path.name,
            source_checksum=checksum,
            pipeline_run_id=pipeline_run_id,
            is_incremental=incremental,
        )
        mgr.mark_failed(conn, failed_batch.batch_id, str(exc))
        conn.commit()
        raise

    if not force:
        completed = mgr.find_completed_batch(conn, source_name, read_result.sha256)
        if completed is not None:
            elapsed = time.perf_counter() - started
            logger.info(
                "Skipping duplicate batch source=%s checksum=%s existing_batch_id=%s",
                source_name,
                read_result.sha256[:12],
                completed.batch_id,
            )
            return BronzeLoadResult(
                source_name=source_name,
                batch_id=completed.batch_id,
                source_filename=read_result.filename,
                source_checksum=read_result.sha256,
                rows_received=read_result.filtered_rows,
                rows_loaded=0,
                skipped_duplicate=True,
                status="DUPLICATE_SKIPPED",
                watermark_to=completed.watermark_to,
                elapsed_seconds=elapsed,
            )

    # Clean up prior incomplete attempts for the same file before starting a fresh attempt.
    if not force:
        mgr.cleanup_incomplete_batches(conn, source_name, read_result.sha256)
    else:
        # When forced, still keep unique batch_id; no deletion needed.
        pass

    batch = mgr.register_batch(
        conn=conn,
        source_name=source_name,
        source_filename=read_result.filename,
        source_checksum=read_result.sha256,
        pipeline_run_id=pipeline_run_id,
        is_incremental=incremental,
        watermark_from=read_result.watermark_from,
        watermark_to=read_result.watermark_to,
    )
    mgr.mark_running(conn, batch.batch_id)
    conn.commit()

    try:
        loaded = _copy_chunk_to_bronze(
            conn=conn,
            source_name=source_name,
            batch_id=batch.batch_id,
            filename=read_result.filename,
            read_result=read_result,
        )
        target_status = "SUCCEEDED" if finalize_bronze_only else "RUNNING"
        mgr.update_bronze_counts(
            conn=conn,
            batch_id=batch.batch_id,
            rows_received=read_result.filtered_rows,
            rows_loaded=loaded,
            status=target_status,
        )
        if finalize_bronze_only and read_result.watermark_to is not None and source_name in WATERMARK_COLUMNS:
            mgr.commit_watermark(
                conn=conn,
                source_name=source_name,
                watermark_column=WATERMARK_COLUMNS[source_name],
                watermark_value=read_result.watermark_to,
                batch_id=batch.batch_id,
                lookback_days=effective_lookback,
            )
        conn.commit()
    except Exception as exc:
        conn.rollback()
        mgr.mark_failed(conn, batch.batch_id, f"Bronze load failed: {exc}")
        conn.commit()
        raise

    elapsed = time.perf_counter() - started
    return BronzeLoadResult(
        source_name=source_name,
        batch_id=batch.batch_id,
        source_filename=read_result.filename,
        source_checksum=read_result.sha256,
        rows_received=read_result.filtered_rows,
        rows_loaded=loaded,
        skipped_duplicate=False,
        status=target_status,
        watermark_to=read_result.watermark_to,
        elapsed_seconds=elapsed,
    )
