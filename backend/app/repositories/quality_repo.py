"""Repository for /api/data-quality endpoints."""

from __future__ import annotations

import math
from typing import Any

import psycopg

from ingestion.sources.public_schemas import PUBLIC_SOURCE_SCHEMAS

_ISSUE_SORT_COLUMNS: dict[str, str] = {
    "detected_at": "vi.detected_at",
    "issue_id": "vi.issue_id",
    "source_name": "vi.source_name",
    "severity": "vi.severity",
    "failed_rule_code": "vi.failed_rule_code",
    "review_status": "vi.review_status",
}


def _infer_origin(source_name: str) -> str:
    return "REAL_PUBLIC" if source_name in PUBLIC_SOURCE_SCHEMAS else "SYNTHETIC_DEMO"


def get_quality_summary(conn: psycopg.Connection) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COALESCE(SUM(rows_received), 0) AS total_rows_checked,
                COALESCE(SUM(rows_accepted), 0) AS total_rows_accepted,
                COALESCE(SUM(rows_rejected), 0) AS total_rows_rejected,
                COALESCE(SUM(duplicate_count), 0) AS total_duplicates,
                COALESCE(SUM(null_failure_count), 0) AS total_null_failures,
                COALESCE(SUM(invalid_format_count), 0) AS total_format_failures,
                COALESCE(SUM(invalid_domain_or_range_count), 0) AS total_domain_or_range_failures,
                COALESCE(SUM(referential_failure_count), 0) AS total_referential_failures,
                COALESCE(SUM(late_arrival_count), 0) AS total_late_arrivals
            FROM meta.quality_run_metrics;
            """
        )
        totals = cur.fetchone()

        cur.execute(
            "SELECT severity AS key, COUNT(*) AS count FROM quarantine.validation_issues GROUP BY severity ORDER BY count DESC;"
        )
        by_severity = cur.fetchall()

        cur.execute(
            "SELECT quality_dimension AS key, COUNT(*) AS count FROM quarantine.validation_issues GROUP BY quality_dimension ORDER BY count DESC;"
        )
        by_dimension = cur.fetchall()

        cur.execute(
            "SELECT source_name AS key, COUNT(*) AS count FROM quarantine.validation_issues GROUP BY source_name ORDER BY count DESC;"
        )
        by_source = cur.fetchall()

        cur.execute(
            "SELECT review_status AS key, COUNT(*) AS count FROM quarantine.validation_issues GROUP BY review_status ORDER BY count DESC;"
        )
        by_review_status = cur.fetchall()

        cur.execute(
            """
            SELECT
                COALESCE(sr.data_origin, CASE
                    WHEN vi.source_name IN ('sec_submissions', 'sec_companyfacts', 'fdic_institutions', 'fdic_financials', 'cfpb_complaints')
                    THEN 'REAL_PUBLIC'
                    ELSE 'SYNTHETIC_DEMO'
                END) AS key,
                COUNT(*) AS count
            FROM quarantine.validation_issues vi
            LEFT JOIN meta.source_registry sr ON vi.source_name = sr.source_name
            GROUP BY 1
            ORDER BY count DESC;
            """
        )
        by_origin = cur.fetchall()

    checked = int(totals["total_rows_checked"])
    accepted = int(totals["total_rows_accepted"])
    score = round(100.0 * accepted / checked, 2) if checked > 0 else 100.0

    return {
        **{k: int(v) for k, v in totals.items()},
        "quality_score_pct": score,
        "quality_score_formula": "ROUND(100.0 * rows_accepted / NULLIF(rows_received, 0), 2)",
        "by_severity": by_severity,
        "by_dimension": by_dimension,
        "by_source": by_source,
        "by_review_status": by_review_status,
        "by_origin": by_origin,
    }


def list_quality_issues(
    conn: psycopg.Connection,
    source_name: str | None = None,
    data_origin: str | None = None,
    severity: str | None = None,
    review_status: str | None = None,
    failed_rule_code: str | None = None,
    batch_id: str | None = None,
    search: str | None = None,
    sort_by: str = "detected_at",
    sort_dir: str = "desc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _ISSUE_SORT_COLUMNS:
        raise ValueError(f"Unsupported sort_by field '{sort_by}'.")
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    order_col = _ISSUE_SORT_COLUMNS[sort_by]

    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if source_name:
        clauses.append("vi.source_name = %(source_name)s")
        params["source_name"] = source_name
    if data_origin:
        clauses.append(
            "COALESCE(sr.data_origin, CASE WHEN vi.source_name IN ('sec_submissions', 'sec_companyfacts', 'fdic_institutions', 'fdic_financials', 'cfpb_complaints') THEN 'REAL_PUBLIC' ELSE 'SYNTHETIC_DEMO' END) = %(data_origin)s"
        )
        params["data_origin"] = data_origin
    if severity:
        clauses.append("vi.severity = %(severity)s")
        params["severity"] = severity
    if review_status:
        clauses.append("vi.review_status = %(review_status)s")
        params["review_status"] = review_status
    if failed_rule_code:
        clauses.append("vi.failed_rule_code = %(failed_rule_code)s")
        params["failed_rule_code"] = failed_rule_code
    if batch_id:
        clauses.append("vi.batch_id = %(batch_id)s")
        params["batch_id"] = batch_id
    if search:
        clauses.append(
            "(COALESCE(vi.source_record_id, '') ILIKE %(search)s OR vi.explanation ILIKE %(search)s OR vi.failed_rule_code ILIKE %(search)s)"
        )
        params["search"] = f"%{search}%"

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT COUNT(*) AS total
            FROM quarantine.validation_issues vi
            LEFT JOIN meta.source_registry sr ON vi.source_name = sr.source_name
            WHERE {where_sql};
            """,
            params,
        )
        total = int(cur.fetchone()["total"])

        cur.execute(
            f"""
            SELECT
                vi.issue_id,
                vi.batch_id,
                vi.source_name,
                COALESCE(sr.data_origin, CASE
                    WHEN vi.source_name IN ('sec_submissions', 'sec_companyfacts', 'fdic_institutions', 'fdic_financials', 'cfpb_complaints')
                    THEN 'REAL_PUBLIC'
                    ELSE 'SYNTHETIC_DEMO'
                END) AS data_origin,
                vi.source_row_number,
                vi.source_record_id,
                vi.failed_rule_code,
                vi.failed_rule_name,
                vi.quality_dimension,
                vi.explanation,
                vi.severity,
                vi.detected_at,
                vi.review_status
            FROM quarantine.validation_issues vi
            LEFT JOIN meta.source_registry sr ON vi.source_name = sr.source_name
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, vi.issue_id DESC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()

    return {
        "items": items,
        "pagination": {
            "page": page,
            "page_size": page_size,
            "total_items": total,
            "total_pages": math.ceil(total / page_size) if total > 0 else 0,
        },
    }


def get_quality_issue_detail(conn: psycopg.Connection, issue_id: int) -> dict[str, Any] | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                vi.issue_id,
                vi.batch_id,
                vi.source_name,
                COALESCE(sr.data_origin, CASE
                    WHEN vi.source_name IN ('sec_submissions', 'sec_companyfacts', 'fdic_institutions', 'fdic_financials', 'cfpb_complaints')
                    THEN 'REAL_PUBLIC'
                    ELSE 'SYNTHETIC_DEMO'
                END) AS data_origin,
                vi.source_row_number,
                vi.source_record_id,
                vi.raw_record,
                vi.failed_rule_code,
                vi.failed_rule_name,
                vi.quality_dimension,
                vi.explanation,
                vi.severity,
                vi.detected_at,
                vi.review_status,
                vi.reviewed_at,
                vi.review_note
            FROM quarantine.validation_issues vi
            LEFT JOIN meta.source_registry sr ON vi.source_name = sr.source_name
            WHERE vi.issue_id = %s;
            """,
            (issue_id,),
        )
        return cur.fetchone()


def update_quality_issue_status(
    conn: psycopg.Connection,
    issue_id: int,
    review_status: str,
    review_note: str | None = None,
) -> dict[str, Any] | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE quarantine.validation_issues
            SET review_status = %s,
                review_note = COALESCE(%s, review_note),
                reviewed_at = NOW()
            WHERE issue_id = %s
            RETURNING
                issue_id, batch_id, source_name, source_row_number, source_record_id,
                raw_record, failed_rule_code, failed_rule_name, quality_dimension,
                explanation, severity, detected_at, review_status, reviewed_at, review_note;
            """,
            (review_status, review_note, issue_id),
        )
        row = cur.fetchone()
    conn.commit()
    if row is None:
        return None
    out = dict(row)
    out["data_origin"] = _infer_origin(out["source_name"])
    return out
