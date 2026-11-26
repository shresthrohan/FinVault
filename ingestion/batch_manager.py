"""Batch lifecycle metadata, source registry freshness, and watermark management for FinVault."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

import psycopg

from ingestion.sources.public_schemas import PUBLIC_SOURCE_SCHEMAS


@dataclass(frozen=True)
class BatchRecord:
    """Metadata snapshot for a single ingestion batch."""

    batch_id: str
    pipeline_run_id: str | None
    source_name: str
    source_filename: str
    source_checksum: str
    is_incremental: bool
    watermark_from: datetime | None
    watermark_to: datetime | None
    status: str
    rows_received: int
    rows_loaded: int
    rows_accepted: int
    rows_rejected: int
    duplicate_count: int
    late_arrival_count: int
    error_summary: str | None
    data_origin: str = "SYNTHETIC_DEMO"
    source_endpoint: str | None = None
    rows_fetched: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0


_BATCH_SELECT_COLS = """
    batch_id, pipeline_run_id, source_name, source_filename, source_checksum,
    is_incremental, watermark_from, watermark_to, status,
    rows_received, rows_loaded, rows_accepted, rows_rejected,
    duplicate_count, late_arrival_count, error_summary,
    data_origin, source_endpoint, rows_fetched, rows_inserted, rows_updated, rows_unchanged
"""


class BatchManager:
    """Manages meta.ingestion_batches, meta.source_registry, and meta.source_watermarks safely."""

    @staticmethod
    def new_batch_id(source_name: str) -> str:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        return f"batch_{source_name}_{stamp}_{uuid4().hex[:8]}"

    def find_completed_batch(
        self,
        conn: psycopg.Connection,
        source_name: str,
        source_checksum: str,
    ) -> BatchRecord | None:
        """Return an existing completed batch matching source_name and checksum, if any."""
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {_BATCH_SELECT_COLS}
                FROM meta.ingestion_batches
                WHERE source_name = %s
                  AND source_checksum = %s
                  AND status IN ('SUCCEEDED', 'PARTIALLY_SUCCEEDED')
                ORDER BY started_at DESC
                LIMIT 1;
                """,
                (source_name, source_checksum),
            )
            row = cur.fetchone()
        return self._row_to_record(row) if row else None

    def cleanup_incomplete_batches(
        self,
        conn: psycopg.Connection,
        source_name: str,
        source_checksum: str,
    ) -> int:
        """Remove prior FAILED/PENDING/RUNNING batch rows for safe retries."""
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM meta.ingestion_batches
                WHERE source_name = %s
                  AND source_checksum = %s
                  AND status IN ('PENDING', 'RUNNING', 'FAILED')
                RETURNING batch_id;
                """,
                (source_name, source_checksum),
            )
            deleted = cur.fetchall()
        return len(deleted)

    def register_batch(
        self,
        conn: psycopg.Connection,
        source_name: str,
        source_filename: str,
        source_checksum: str,
        pipeline_run_id: str | None = None,
        is_incremental: bool = False,
        watermark_from: datetime | None = None,
        watermark_to: datetime | None = None,
        batch_id: str | None = None,
        *,
        data_origin: str = "SYNTHETIC_DEMO",
        source_endpoint: str | None = None,
        rows_fetched: int = 0,
    ) -> BatchRecord:
        """Insert a new batch record in PENDING status."""
        assigned_id = batch_id or self.new_batch_id(source_name)
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO meta.ingestion_batches (
                    batch_id, pipeline_run_id, source_name, source_filename, source_checksum,
                    is_incremental, watermark_from, watermark_to, status,
                    data_origin, source_endpoint, rows_fetched
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'PENDING', %s, %s, %s)
                RETURNING {_BATCH_SELECT_COLS};
                """,
                (
                    assigned_id,
                    pipeline_run_id,
                    source_name,
                    source_filename,
                    source_checksum,
                    is_incremental,
                    watermark_from,
                    watermark_to,
                    data_origin,
                    source_endpoint,
                    rows_fetched,
                ),
            )
            row = cur.fetchone()
        return self._row_to_record(row)

    def mark_running(self, conn: psycopg.Connection, batch_id: str) -> None:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE meta.ingestion_batches SET status = 'RUNNING' WHERE batch_id = %s;",
                (batch_id,),
            )

    def mark_failed(
        self,
        conn: psycopg.Connection,
        batch_id: str,
        error_summary: str,
    ) -> None:
        """Mark batch FAILED without advancing watermarks or source_registry freshness."""
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE meta.ingestion_batches
                SET status = 'FAILED',
                    completed_at = NOW(),
                    error_summary = %s
                WHERE batch_id = %s;
                """,
                (error_summary[:2000], batch_id),
            )

    def _record_source_registry_success(
        self,
        conn: psycopg.Connection,
        batch_id: str,
    ) -> None:
        """Record last successful ingestion timestamp on meta.source_registry if present."""
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('meta.source_registry');")
            reg = cur.fetchone()
            if not reg or reg[0] is None:
                return
            cur.execute(
                """
                UPDATE meta.source_registry sr
                SET last_successful_batch_id = ib.batch_id,
                    last_successful_ingested_at = COALESCE(ib.completed_at, NOW()),
                    updated_at = NOW()
                FROM meta.ingestion_batches ib
                WHERE ib.batch_id = %s
                  AND sr.source_name = ib.source_name
                  AND ib.status IN ('SUCCEEDED', 'PARTIALLY_SUCCEEDED');
                """,
                (batch_id,),
            )

    def update_bronze_counts(
        self,
        conn: psycopg.Connection,
        batch_id: str,
        rows_received: int,
        rows_loaded: int,
        status: str = "RUNNING",
        *,
        rows_fetched: int | None = None,
    ) -> None:
        completed_sql = "NOW()" if status in ("SUCCEEDED", "PARTIALLY_SUCCEEDED") else "NULL"
        effective_fetched = rows_received if rows_fetched is None else rows_fetched
        with conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE meta.ingestion_batches
                SET rows_fetched = GREATEST(rows_fetched, %s),
                    rows_received = %s,
                    rows_loaded = %s,
                    status = %s,
                    completed_at = {completed_sql}
                WHERE batch_id = %s;
                """,
                (effective_fetched, rows_received, rows_loaded, status, batch_id),
            )
        if status in ("SUCCEEDED", "PARTIALLY_SUCCEEDED"):
            self._record_source_registry_success(conn, batch_id)

    def finalize_batch(
        self,
        conn: psycopg.Connection,
        batch_id: str,
        rows_accepted: int,
        rows_rejected: int,
        duplicate_count: int = 0,
        late_arrival_count: int = 0,
        error_summary: str | None = None,
        *,
        rows_fetched: int | None = None,
        rows_inserted: int = 0,
        rows_updated: int = 0,
        rows_unchanged: int = 0,
    ) -> str:
        """Finalize batch lifecycle status and update source_registry freshness."""
        final_status = "SUCCEEDED" if rows_rejected == 0 else "PARTIALLY_SUCCEEDED"
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE meta.ingestion_batches
                SET rows_fetched = COALESCE(%s, rows_fetched),
                    rows_accepted = %s,
                    rows_rejected = %s,
                    duplicate_count = %s,
                    late_arrival_count = %s,
                    rows_inserted = %s,
                    rows_updated = %s,
                    rows_unchanged = %s,
                    status = %s,
                    completed_at = NOW(),
                    error_summary = %s
                WHERE batch_id = %s;
                """,
                (
                    rows_fetched,
                    rows_accepted,
                    rows_rejected,
                    duplicate_count,
                    late_arrival_count,
                    rows_inserted,
                    rows_updated,
                    rows_unchanged,
                    final_status,
                    error_summary,
                    batch_id,
                ),
            )
        self._record_source_registry_success(conn, batch_id)
        return final_status

    def get_watermark(
        self,
        conn: psycopg.Connection,
        source_name: str,
    ) -> tuple[datetime | None, int]:
        """Return (watermark_value, lookback_days) for a source if committed."""
        wm_val, _, lookback = self.get_watermark_state(conn, source_name)
        return wm_val, lookback

    def get_watermark_state(
        self,
        conn: psycopg.Connection,
        source_name: str,
    ) -> tuple[datetime | None, str | None, int]:
        """Return (watermark_value, watermark_cursor, lookback_days) for a source."""
        default_lb = (
            PUBLIC_SOURCE_SCHEMAS[source_name].default_lookback_days
            if source_name in PUBLIC_SOURCE_SCHEMAS
            else 7
        )
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT watermark_value, watermark_cursor, lookback_days
                FROM meta.source_watermarks
                WHERE source_name = %s;
                """,
                (source_name,),
            )
            row = cur.fetchone()
        if not row:
            return None, None, default_lb
        return row[0], row[1], int(row[2])

    def commit_watermark(
        self,
        conn: psycopg.Connection,
        source_name: str,
        watermark_column: str,
        watermark_value: datetime | None,
        batch_id: str,
        lookback_days: int = 7,
        watermark_cursor: str | None = None,
    ) -> None:
        """Advance source watermark and optional cursor ONLY after successful batch completion."""
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO meta.source_watermarks (
                    source_name, watermark_column, watermark_value, watermark_cursor,
                    lookback_days, last_batch_id, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (source_name) DO UPDATE SET
                    watermark_column = EXCLUDED.watermark_column,
                    watermark_cursor = CASE
                        WHEN meta.source_watermarks.watermark_value IS NULL THEN
                            COALESCE(EXCLUDED.watermark_cursor, meta.source_watermarks.watermark_cursor)
                        WHEN EXCLUDED.watermark_value IS NULL THEN
                            COALESCE(EXCLUDED.watermark_cursor, meta.source_watermarks.watermark_cursor)
                        WHEN EXCLUDED.watermark_value > meta.source_watermarks.watermark_value THEN
                            COALESCE(EXCLUDED.watermark_cursor, meta.source_watermarks.watermark_cursor)
                        WHEN EXCLUDED.watermark_value = meta.source_watermarks.watermark_value THEN
                            CASE
                                WHEN EXCLUDED.watermark_cursor IS NULL THEN meta.source_watermarks.watermark_cursor
                                WHEN meta.source_watermarks.watermark_cursor IS NULL THEN EXCLUDED.watermark_cursor
                                ELSE GREATEST(meta.source_watermarks.watermark_cursor, EXCLUDED.watermark_cursor)
                            END
                        ELSE meta.source_watermarks.watermark_cursor
                    END,
                    watermark_value = CASE
                        WHEN EXCLUDED.watermark_value IS NULL THEN meta.source_watermarks.watermark_value
                        WHEN meta.source_watermarks.watermark_value IS NULL THEN EXCLUDED.watermark_value
                        ELSE GREATEST(meta.source_watermarks.watermark_value, EXCLUDED.watermark_value)
                    END,
                    lookback_days = EXCLUDED.lookback_days,
                    last_batch_id = EXCLUDED.last_batch_id,
                    updated_at = NOW();
                """,
                (
                    source_name,
                    watermark_column,
                    watermark_value,
                    watermark_cursor,
                    lookback_days,
                    batch_id,
                ),
            )

    @staticmethod
    def _row_to_record(row: tuple) -> BatchRecord:
        return BatchRecord(
            batch_id=row[0],
            pipeline_run_id=row[1],
            source_name=row[2],
            source_filename=row[3],
            source_checksum=row[4],
            is_incremental=bool(row[5]),
            watermark_from=row[6],
            watermark_to=row[7],
            status=row[8],
            rows_received=int(row[9]),
            rows_loaded=int(row[10]),
            rows_accepted=int(row[11]),
            rows_rejected=int(row[12]),
            duplicate_count=int(row[13]),
            late_arrival_count=int(row[14]),
            error_summary=row[15],
            data_origin=str(row[16]) if len(row) > 16 and row[16] is not None else "SYNTHETIC_DEMO",
            source_endpoint=row[17] if len(row) > 17 else None,
            rows_fetched=int(row[18]) if len(row) > 18 and row[18] is not None else 0,
            rows_inserted=int(row[19]) if len(row) > 19 and row[19] is not None else 0,
            rows_updated=int(row[20]) if len(row) > 20 and row[20] is not None else 0,
            rows_unchanged=int(row[21]) if len(row) > 21 and row[21] is not None else 0,
        )
