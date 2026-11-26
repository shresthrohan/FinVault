"""Repository for /api/pipelines endpoints."""

from __future__ import annotations

from typing import Any

import psycopg


def list_pipeline_runs(
    conn: psycopg.Connection,
    limit: int = 25,
    status: str | None = None,
    data_origin: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = ["TRUE"]
    params: dict[str, Any] = {"limit": limit}
    if status:
        clauses.append("status = %(status)s")
        params["status"] = status
    if data_origin:
        clauses.append("data_origin = %(data_origin)s")
        params["data_origin"] = data_origin
    where_sql = " AND ".join(clauses)

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                run_id, dag_id, data_origin, triggered_by, is_incremental, status,
                started_at, completed_at, duration_seconds,
                rows_received, rows_accepted, rows_rejected,
                rows_inserted, rows_updated, error_summary
            FROM meta.pipeline_runs
            WHERE {where_sql}
            ORDER BY started_at DESC
            LIMIT %(limit)s;
            """,
            params,
        )
        return cur.fetchall()


def get_pipeline_run_detail(conn: psycopg.Connection, run_id: str) -> dict[str, Any] | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                run_id, dag_id, data_origin, triggered_by, is_incremental, status,
                started_at, completed_at, duration_seconds,
                rows_received, rows_accepted, rows_rejected,
                rows_inserted, rows_updated, error_summary
            FROM meta.pipeline_runs
            WHERE run_id = %s;
            """,
            (run_id,),
        )
        run = cur.fetchone()
        if not run:
            return None

        cur.execute(
            """
            SELECT
                task_run_id, task_id, attempt, status, started_at,
                completed_at, duration_seconds, log_output
            FROM meta.pipeline_task_runs
            WHERE run_id = %s
            ORDER BY task_run_id ASC;
            """,
            (run_id,),
        )
        tasks = cur.fetchall()

        cur.execute(
            """
            SELECT
                batch_id, source_name, data_origin, source_filename, source_endpoint, status,
                rows_fetched, rows_received, rows_loaded, rows_accepted, rows_rejected,
                rows_inserted, rows_updated, rows_unchanged,
                duplicate_count, late_arrival_count
            FROM meta.ingestion_batches
            WHERE pipeline_run_id = %s
            ORDER BY started_at ASC;
            """,
            (run_id,),
        )
        batches = cur.fetchall()

    return {"run": run, "tasks": tasks, "batches": batches}
