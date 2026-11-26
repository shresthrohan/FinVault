"""Analytical Gold-layer queries for dashboard overview and /api/analytics/*."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import math
from typing import Any

import psycopg
from psycopg import sql

from ingestion.fx_rates import get_fx_rate_metadata

RATE_DENOMINATOR_DEF = (
    "success_rate = COMPLETED / (COMPLETED + FAILED); "
    "failure_rate = FAILED / (COMPLETED + FAILED). PENDING and REVERSED are excluded from the denominator."
)
ACTIVE_CUSTOMER_DEF = "Distinct customer with >= 1 COMPLETED transaction in the selected period."


def _table_exists(conn: psycopg.Connection, regclass_name: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS oid;", (regclass_name,))
        row = cur.fetchone()
    return bool(row and row["oid"] is not None)


def _fx_metadata_from_db(conn: psycopg.Connection) -> dict[str, Any]:
    if _table_exists(conn, "gold.fx_rates"):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT rate_version, effective_date, rate_source_note
                FROM gold.fx_rates
                ORDER BY currency
                LIMIT 1;
                """
            )
            row = cur.fetchone()
        if row:
            return {
                "rate_version": row["rate_version"],
                "effective_date": row["effective_date"],
                "rate_source_note": row["rate_source_note"],
            }
    meta = get_fx_rate_metadata()
    eff = date.fromisoformat(meta["effective_date"]) if meta["effective_date"] else None
    return {
        "rate_version": meta["rate_version"],
        "effective_date": eff,
        "rate_source_note": meta["rate_source_note"],
    }


def build_currency_context(
    conn: psycopg.Connection,
    currency: str | None,
    fx_excluded_count: int,
) -> dict[str, Any]:
    if currency:
        return {
            "reporting_mode": "NATIVE_CURRENCY",
            "selected_currency": currency,
            "volume_unit": currency,
            "volume_label": f"Completed Transaction Volume ({currency} Native)",
            "fx_rate_version": None,
            "fx_effective_date": None,
            "fx_disclaimer": None,
            "fx_excluded_count": 0,
        }
    fx_meta = _fx_metadata_from_db(conn)
    return {
        "reporting_mode": "ESTIMATED_USD_STATIC_FX",
        "selected_currency": None,
        "volume_unit": "USD (Est.)",
        "volume_label": "Completed Transaction Volume (Est. USD — Static FX)",
        "fx_rate_version": fx_meta["rate_version"],
        "fx_effective_date": fx_meta["effective_date"],
        "fx_disclaimer": fx_meta["rate_source_note"],
        "fx_excluded_count": int(fx_excluded_count),
    }


def _txn_where_clause(
    date_from: date | None,
    date_to: date | None,
    currency: str | None,
    category: str | None = None,
    payment_method: str | None = None,
    status: str | None = None,
) -> tuple[str, dict[str, Any]]:
    clauses: list[str] = ["TRUE"]
    params: dict[str, Any] = {}
    if date_from is not None:
        clauses.append("dd.full_date >= %(date_from)s")
        params["date_from"] = date_from
    if date_to is not None:
        clauses.append("dd.full_date <= %(date_to)s")
        params["date_to"] = date_to
    if currency is not None:
        clauses.append("ft.currency = %(currency)s")
        params["currency"] = currency
    if category is not None:
        clauses.append("ft.transaction_category = %(category)s")
        params["category"] = category
    if payment_method is not None:
        clauses.append("ft.payment_method = %(payment_method)s")
        params["payment_method"] = payment_method
    if status is not None:
        clauses.append("ft.transaction_status = %(status)s")
        params["status"] = status
    return " AND ".join(clauses), params


def _volume_expressions(currency: str | None) -> tuple[str, str, str]:
    if currency:
        return (
            "COALESCE(SUM(ft.amount) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)",
            "COALESCE(AVG(ft.amount) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)",
            "0",
        )
    return (
        "COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED' AND ft.estimated_amount_usd IS NOT NULL), 0.00)",
        "COALESCE(AVG(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED' AND ft.estimated_amount_usd IS NOT NULL), 0.00)",
        "COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED' AND ft.estimated_amount_usd IS NULL)",
    )


def _safe_table_row_count(conn: psycopg.Connection, qualified_name: str) -> int:
    if not _table_exists(conn, qualified_name):
        return 0
    schema_part, table_part = qualified_name.split(".")
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT COUNT(*) AS cnt FROM {}.{};").format(
                sql.Identifier(schema_part),
                sql.Identifier(table_part),
            )
        )
        return int(cur.fetchone()["cnt"])


def _get_sources_status(conn: psycopg.Connection) -> list[dict[str, Any]]:
    if not _table_exists(conn, "meta.source_registry"):
        return []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                source_name,
                display_name,
                provider,
                data_origin,
                source_type,
                refresh_cadence,
                license_summary,
                bronze_table,
                silver_table,
                gold_model,
                explorer_supported,
                last_successful_batch_id,
                last_successful_ingested_at
            FROM meta.source_registry
            ORDER BY
                CASE WHEN data_origin = 'REAL_PUBLIC' THEN 0 ELSE 1 END,
                source_name ASC;
            """
        )
        rows = cur.fetchall()

    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        item["silver_row_count"] = _safe_table_row_count(conn, item["silver_table"])
        item["gold_row_count"] = _safe_table_row_count(conn, item["gold_model"])
        out.append(item)
    return out


def get_dashboard_overview(
    conn: psycopg.Connection,
    date_from: date | None = None,
    date_to: date | None = None,
    currency: str | None = None,
) -> dict[str, Any]:
    gold_ready = _table_exists(conn, "gold.fact_transactions")
    where_sql, params = _txn_where_clause(date_from=date_from, date_to=date_to, currency=currency)
    vol_expr, _, excl_expr = _volume_expressions(currency)

    if gold_ready:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT
                    ({vol_expr})::numeric(18,2) AS completed_transaction_volume,
                    COUNT(*) AS transaction_count,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_count,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_count,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'PENDING') AS pending_count,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'REVERSED') AS reversed_count,
                    COUNT(DISTINCT ft.customer_id) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS active_customers,
                    ({excl_expr})::integer AS fx_excluded_count
                FROM gold.fact_transactions ft
                INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
                WHERE {where_sql};
                """,
                params,
            )
            agg = cur.fetchone()

            cur.execute(
                f"""
                SELECT
                    dd.full_date AS date,
                    COUNT(*) AS transaction_count,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_count,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_count,
                    ({vol_expr})::numeric(18,2) AS completed_volume,
                    ({excl_expr})::integer AS fx_excluded_count
                FROM gold.fact_transactions ft
                INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
                WHERE {where_sql}
                GROUP BY dd.full_date
                ORDER BY dd.full_date ASC;
                """,
                params,
            )
            daily_trend = cur.fetchall()

            cur.execute(
                f"""
                SELECT
                    ft.transaction_category,
                    COUNT(*) AS transaction_count,
                    ({vol_expr})::numeric(18,2) AS completed_volume
                FROM gold.fact_transactions ft
                INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
                WHERE {where_sql}
                GROUP BY ft.transaction_category
                ORDER BY completed_volume DESC, transaction_count DESC;
                """,
                params,
            )
            categories = cur.fetchall()

            cur.execute(
                f"""
                SELECT
                    ft.currency,
                    COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_count,
                    COALESCE(SUM(ft.amount) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00)::numeric(18,2)
                        AS completed_volume_native,
                    MAX(ft.applied_fx_rate) AS applied_fx_rate,
                    SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED')
                        AS estimated_volume_usd
                FROM gold.fact_transactions ft
                INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
                WHERE {where_sql}
                GROUP BY ft.currency
                ORDER BY completed_volume_native DESC;
                """,
                params,
            )
            currency_breakdown = cur.fetchall()
    else:
        agg = {
            "completed_transaction_volume": Decimal("0.00"),
            "transaction_count": 0,
            "completed_count": 0,
            "failed_count": 0,
            "pending_count": 0,
            "reversed_count": 0,
            "active_customers": 0,
            "fx_excluded_count": 0,
        }
        daily_trend = []
        categories = []
        currency_breakdown = []

    eligible = int(agg["completed_count"]) + int(agg["failed_count"])
    success_rate = round(agg["completed_count"] / eligible, 6) if eligible > 0 else 0.0
    failure_rate = round(agg["failed_count"] / eligible, 6) if eligible > 0 else 0.0

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT run_id, dag_id, data_origin, status, started_at, duration_seconds,
                   rows_received, rows_accepted, rows_rejected, rows_inserted, rows_updated
            FROM meta.pipeline_runs
            ORDER BY started_at DESC
            LIMIT 5;
            """
        )
        recent_runs = cur.fetchall()

        cur.execute(
            """
            SELECT batch_id, source_name, data_origin, status, rows_fetched, rows_received,
                   rows_accepted, rows_rejected, rows_inserted, rows_updated, completed_at
            FROM meta.ingestion_batches
            ORDER BY started_at DESC
            LIMIT 5;
            """
        )
        latest_batches = cur.fetchall()

        cur.execute(
            """
            SELECT
                COALESCE(SUM(rows_received), 0) AS total_rows_checked,
                COALESCE(SUM(rows_accepted), 0) AS total_rows_accepted,
                COALESCE(SUM(rows_rejected), 0) AS total_rows_rejected
            FROM meta.quality_run_metrics;
            """
        )
        q_agg = cur.fetchone()
        cur.execute(
            "SELECT COUNT(*) AS open_count FROM quarantine.validation_issues WHERE review_status = 'OPEN';"
        )
        open_issues = int(cur.fetchone()["open_count"])

    checked = int(q_agg["total_rows_checked"])
    accepted = int(q_agg["total_rows_accepted"])
    q_score = round(100.0 * accepted / checked, 2) if checked > 0 else 100.0

    return {
        "date_from": date_from,
        "date_to": date_to,
        "currency_context": build_currency_context(conn, currency, agg["fx_excluded_count"]),
        "kpis": {
            "completed_transaction_volume": agg["completed_transaction_volume"],
            "transaction_count": int(agg["transaction_count"]),
            "completed_count": int(agg["completed_count"]),
            "failed_count": int(agg["failed_count"]),
            "pending_count": int(agg["pending_count"]),
            "reversed_count": int(agg["reversed_count"]),
            "eligible_settlement_count": eligible,
            "active_customers": int(agg["active_customers"]),
            "success_rate": success_rate,
            "failure_rate": failure_rate,
            "rate_denominator_definition": RATE_DENOMINATOR_DEF,
            "active_customer_definition": ACTIVE_CUSTOMER_DEF,
        },
        "daily_trend": daily_trend,
        "category_distribution": categories,
        "currency_breakdown": currency_breakdown,
        "recent_pipeline_runs": recent_runs,
        "latest_batches": latest_batches,
        "sources_status": _get_sources_status(conn),
        "quality_summary": {
            "total_rows_checked": checked,
            "total_rows_accepted": accepted,
            "total_rows_rejected": int(q_agg["total_rows_rejected"]),
            "open_issue_count": open_issues,
            "quality_score_pct": q_score,
            "quality_score_formula": "ROUND(100.0 * rows_accepted / NULLIF(rows_received, 0), 2)",
        },
    }


def get_transaction_analytics(
    conn: psycopg.Connection,
    granularity: str = "day",
    date_from: date | None = None,
    date_to: date | None = None,
    currency: str | None = None,
    category: str | None = None,
    payment_method: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    trunc_unit = {"day": "day", "week": "week", "month": "month"}[granularity]
    where_sql, params = _txn_where_clause(
        date_from=date_from,
        date_to=date_to,
        currency=currency,
        category=category,
        payment_method=payment_method,
        status=status,
    )
    vol_expr, avg_expr, excl_expr = _volume_expressions(currency)

    if not _table_exists(conn, "gold.fact_transactions"):
        return {
            "granularity": granularity,
            "currency_context": build_currency_context(conn, currency, 0),
            "summary_volume": Decimal("0.00"),
            "summary_transaction_count": 0,
            "summary_avg_value": Decimal("0.00"),
            "summary_success_rate": 0.0,
            "summary_failure_rate": 0.0,
            "rate_denominator_definition": RATE_DENOMINATOR_DEF,
            "series": [],
        }

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                ({vol_expr})::numeric(18,2) AS summary_volume,
                COUNT(*) AS summary_transaction_count,
                ({avg_expr})::numeric(18,2) AS summary_avg_value,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_count,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_count,
                ({excl_expr})::integer AS fx_excluded_count
            FROM gold.fact_transactions ft
            INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
            WHERE {where_sql};
            """,
            params,
        )
        summary = cur.fetchone()

        cur.execute(
            f"""
            SELECT
                DATE_TRUNC('{trunc_unit}', dd.full_date)::date AS period,
                COUNT(*) AS transaction_count,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_count,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_count,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'PENDING') AS pending_count,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'REVERSED') AS reversed_count,
                ({vol_expr})::numeric(18,2) AS completed_volume,
                ({avg_expr})::numeric(18,2) AS avg_completed_value,
                ({excl_expr})::integer AS fx_excluded_count
            FROM gold.fact_transactions ft
            INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
            WHERE {where_sql}
            GROUP BY 1
            ORDER BY 1 ASC;
            """,
            params,
        )
        raw_series = cur.fetchall()

    series: list[dict[str, Any]] = []
    for row in raw_series:
        elig = int(row["completed_count"]) + int(row["failed_count"])
        series.append(
            {
                **row,
                "eligible_settlement_count": elig,
                "success_rate": round(row["completed_count"] / elig, 6) if elig > 0 else 0.0,
                "failure_rate": round(row["failed_count"] / elig, 6) if elig > 0 else 0.0,
            }
        )

    tot_elig = int(summary["completed_count"]) + int(summary["failed_count"])
    return {
        "granularity": granularity,
        "currency_context": build_currency_context(conn, currency, summary["fx_excluded_count"]),
        "summary_volume": summary["summary_volume"],
        "summary_transaction_count": int(summary["summary_transaction_count"]),
        "summary_avg_value": summary["summary_avg_value"],
        "summary_success_rate": round(summary["completed_count"] / tot_elig, 6) if tot_elig > 0 else 0.0,
        "summary_failure_rate": round(summary["failed_count"] / tot_elig, 6) if tot_elig > 0 else 0.0,
        "rate_denominator_definition": RATE_DENOMINATOR_DEF,
        "series": series,
    }


def get_customer_analytics(
    conn: psycopg.Connection,
    date_from: date | None = None,
    date_to: date | None = None,
    currency: str | None = None,
) -> dict[str, Any]:
    if not _table_exists(conn, "gold.dim_customer"):
        return {
            "currency_context": build_currency_context(conn, currency, 0),
            "total_customers": 0,
            "active_customers": 0,
            "new_customers": 0,
            "avg_txns_per_active_customer": 0.0,
            "active_customer_definition": ACTIVE_CUSTOMER_DEF,
            "segments": [],
        }

    where_sql, params = _txn_where_clause(date_from=date_from, date_to=date_to, currency=currency)
    vol_expr, avg_expr, excl_expr = _volume_expressions(currency)
    new_cust_filter = "TRUE"
    if date_from is not None:
        new_cust_filter += " AND dc.customer_creation_date >= %(date_from)s"
    if date_to is not None:
        new_cust_filter += " AND dc.customer_creation_date <= %(date_to)s"

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                COUNT(*) AS total_customers,
                COUNT(*) FILTER (WHERE {new_cust_filter}) AS new_customers
            FROM gold.dim_customer dc
            WHERE dc.is_current = TRUE;
            """,
            params,
        )
        cust_counts = cur.fetchone()

        cur.execute(
            f"""
            WITH filtered_txns AS (
                SELECT ft.*, dd.full_date
                FROM gold.fact_transactions ft
                INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
                WHERE {where_sql}
            )
            SELECT
                dc.customer_segment,
                COUNT(DISTINCT dc.customer_id) AS total_customers,
                COUNT(DISTINCT ft.customer_id) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS active_customers,
                COUNT(ft.transaction_id) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_txns,
                ({vol_expr})::numeric(18,2) AS completed_volume,
                ({avg_expr})::numeric(18,2) AS avg_completed_value,
                ({excl_expr})::integer AS fx_excluded_count
            FROM gold.dim_customer dc
            LEFT JOIN filtered_txns ft ON dc.customer_id = ft.customer_id
            WHERE dc.is_current = TRUE
            GROUP BY dc.customer_segment
            ORDER BY completed_volume DESC;
            """,
            params,
        )
        seg_rows = cur.fetchall()

    total_active = sum(int(r["active_customers"]) for r in seg_rows)
    total_completed_txns = sum(int(r["completed_txns"]) for r in seg_rows)
    total_fx_excl = sum(int(r["fx_excluded_count"]) for r in seg_rows)

    segments = []
    for r in seg_rows:
        act = int(r["active_customers"])
        segments.append(
            {
                "customer_segment": r["customer_segment"],
                "total_customers": int(r["total_customers"]),
                "active_customers": act,
                "avg_completed_value": r["avg_completed_value"],
                "completed_volume": r["completed_volume"],
                "txns_per_active_customer": round(r["completed_txns"] / act, 2) if act > 0 else 0.0,
            }
        )

    return {
        "currency_context": build_currency_context(conn, currency, total_fx_excl),
        "total_customers": int(cust_counts["total_customers"]),
        "active_customers": total_active,
        "new_customers": int(cust_counts["new_customers"]),
        "avg_txns_per_active_customer": round(total_completed_txns / total_active, 2) if total_active > 0 else 0.0,
        "active_customer_definition": ACTIVE_CUSTOMER_DEF,
        "segments": segments,
    }


def get_payment_analytics(
    conn: psycopg.Connection,
    date_from: date | None = None,
    date_to: date | None = None,
    currency: str | None = None,
) -> dict[str, Any]:
    if not _table_exists(conn, "gold.fact_transactions"):
        return {
            "currency_context": build_currency_context(conn, currency, 0),
            "rate_denominator_definition": RATE_DENOMINATOR_DEF,
            "methods": [],
        }

    where_sql, params = _txn_where_clause(date_from=date_from, date_to=date_to, currency=currency)
    vol_expr, _, excl_expr = _volume_expressions(currency)

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                ft.payment_method,
                COUNT(*) AS total_transactions,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS completed_count,
                COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_count,
                ({vol_expr})::numeric(18,2) AS completed_volume,
                ({excl_expr})::integer AS fx_excluded_count
            FROM gold.fact_transactions ft
            INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
            WHERE {where_sql}
            GROUP BY ft.payment_method
            ORDER BY completed_volume DESC;
            """,
            params,
        )
        rows = cur.fetchall()

    methods = []
    total_fx_excl = 0
    for r in rows:
        elig = int(r["completed_count"]) + int(r["failed_count"])
        excl = int(r["fx_excluded_count"])
        total_fx_excl += excl
        methods.append(
            {
                "payment_method": r["payment_method"],
                "total_transactions": int(r["total_transactions"]),
                "completed_count": int(r["completed_count"]),
                "failed_count": int(r["failed_count"]),
                "eligible_settlement_count": elig,
                "failure_rate": round(r["failed_count"] / elig, 6) if elig > 0 else 0.0,
                "completed_volume": r["completed_volume"],
                "fx_excluded_count": excl,
            }
        )

    return {
        "currency_context": build_currency_context(conn, currency, total_fx_excl),
        "rate_denominator_definition": RATE_DENOMINATOR_DEF,
        "methods": methods,
    }


def get_loan_analytics(
    conn: psycopg.Connection,
    date_from: date | None = None,
    date_to: date | None = None,
    loan_status: str | None = None,
) -> dict[str, Any]:
    if not _table_exists(conn, "gold.fact_loans"):
        return {
            "total_loans": 0,
            "total_disbursed_principal": Decimal("0.00"),
            "total_outstanding_amount": Decimal("0.00"),
            "avg_principal_amount": Decimal("0.00"),
            "by_status": [],
            "by_segment": [],
        }

    clauses = ["TRUE"]
    params: dict[str, Any] = {}
    if date_from is not None:
        clauses.append("fl.disbursement_date >= %(date_from)s")
        params["date_from"] = date_from
    if date_to is not None:
        clauses.append("fl.disbursement_date <= %(date_to)s")
        params["date_to"] = date_to
    if loan_status is not None:
        clauses.append("fl.loan_status = %(loan_status)s")
        params["loan_status"] = loan_status
    where_sql = " AND ".join(clauses)

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                COUNT(*) AS total_loans,
                COALESCE(SUM(fl.principal_amount), 0.00)::numeric(18,2) AS total_disbursed_principal,
                COALESCE(SUM(fl.outstanding_amount), 0.00)::numeric(18,2) AS total_outstanding_amount,
                COALESCE(AVG(fl.principal_amount), 0.00)::numeric(18,2) AS avg_principal_amount
            FROM gold.fact_loans fl
            WHERE {where_sql};
            """,
            params,
        )
        totals = cur.fetchone()

        cur.execute(
            f"""
            SELECT
                fl.loan_status,
                COUNT(*) AS loan_count,
                COALESCE(SUM(fl.principal_amount), 0.00)::numeric(18,2) AS total_principal,
                COALESCE(SUM(fl.outstanding_amount), 0.00)::numeric(18,2) AS total_outstanding,
                COALESCE(AVG(fl.principal_amount), 0.00)::numeric(18,2) AS avg_principal,
                COALESCE(AVG(fl.interest_rate), 0.00)::numeric(6,2) AS avg_interest_rate
            FROM gold.fact_loans fl
            WHERE {where_sql}
            GROUP BY fl.loan_status
            ORDER BY total_principal DESC;
            """,
            params,
        )
        by_status = cur.fetchall()

        cur.execute(
            f"""
            SELECT
                dc.customer_segment,
                COUNT(*) AS loan_count,
                COALESCE(SUM(fl.principal_amount), 0.00)::numeric(18,2) AS total_principal,
                COALESCE(SUM(fl.outstanding_amount), 0.00)::numeric(18,2) AS total_outstanding
            FROM gold.fact_loans fl
            INNER JOIN gold.dim_customer dc
                ON fl.customer_id = dc.customer_id
               AND dc.is_current = TRUE
            WHERE {where_sql}
            GROUP BY dc.customer_segment
            ORDER BY total_principal DESC;
            """,
            params,
        )
        by_segment = cur.fetchall()

    return {
        **totals,
        "by_status": by_status,
        "by_segment": by_segment,
    }


def get_public_financial_overview(conn: psycopg.Connection) -> dict[str, Any]:
    """Query SEC EDGAR, FDIC BankFind, and CFPB Consumer Complaints Gold marts for the public financial overview."""
    sec_companies_count = _safe_table_row_count(conn, "gold.dim_sec_company")
    sec_observations_count = _safe_table_row_count(conn, "gold.fact_sec_filing_observations")
    sec_canonical_facts_count = _safe_table_row_count(conn, "gold.fact_sec_canonical_period_facts")
    fdic_institutions_count = _safe_table_row_count(conn, "gold.dim_fdic_institution")
    fdic_financials_count = _safe_table_row_count(conn, "gold.fact_fdic_bank_financials")
    cfpb_complaints_count = _safe_table_row_count(conn, "gold.fact_cfpb_complaints")

    sec_latest_annual: list[dict[str, Any]] = []
    if _table_exists(conn, "gold.sec_company_financial_summary"):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (cik)
                    cik,
                    entity_name,
                    primary_ticker,
                    primary_exchange,
                    sector_classification,
                    is_bank_or_financial,
                    period_type,
                    period_end_date,
                    revenue_usd,
                    revenue_concept,
                    operating_income_usd,
                    noninterest_expense_usd,
                    net_income_usd,
                    total_assets_usd,
                    total_liabilities_usd,
                    liabilities_and_equity_usd,
                    stockholders_equity_usd,
                    operating_cash_flow_usd,
                    latest_accn,
                    latest_filed_date,
                    latest_form,
                    has_restatement_or_comparative,
                    data_origin
                FROM gold.sec_company_financial_summary
                ORDER BY
                    cik,
                    CASE WHEN period_type = 'ANNUAL' THEN 0 WHEN period_type = 'QUARTERLY' THEN 1 ELSE 2 END,
                    period_end_date DESC;
                """
            )
            sec_latest_annual = sorted(
                cur.fetchall(),
                key=lambda r: float(r["revenue_usd"] or r["total_assets_usd"] or 0),
                reverse=True,
            )

    fdic_quarterly_series: list[dict[str, Any]] = []
    fdic_top_institutions: list[dict[str, Any]] = []
    if _table_exists(conn, "gold.fact_fdic_bank_financials"):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    repdte,
                    rep_year,
                    rep_quarter,
                    COUNT(DISTINCT cert)::integer AS reporting_institutions_count,
                    COALESCE(SUM(asset_thousands), 0)::bigint AS total_assets_thousands,
                    COALESCE(SUM(asset_usd), 0)::numeric(24,0) AS total_assets_usd,
                    SUM(dep_thousands)::bigint AS total_deposits_thousands,
                    SUM(dep_usd)::numeric(24,0) AS total_deposits_usd,
                    SUM(eq_thousands)::bigint AS total_bank_equity_eq_thousands,
                    SUM(eq_usd)::numeric(24,0) AS total_bank_equity_eq_usd,
                    SUM(eqtot_thousands)::bigint AS total_equity_eqtot_thousands,
                    SUM(eqtot_usd)::numeric(24,0) AS total_equity_eqtot_usd,
                    SUM(netinc_ytd_thousands)::bigint AS total_netinc_ytd_thousands,
                    SUM(netinc_ytd_usd)::numeric(24,0) AS total_netinc_ytd_usd,
                    SUM(netinc_qtr_thousands)::bigint AS total_netinc_qtr_thousands,
                    SUM(netinc_qtr_usd)::numeric(24,0) AS total_netinc_qtr_usd,
                    COUNT(netinc_qtr_thousands)::integer AS institutions_with_derived_qtr_income,
                    ROUND(AVG(roa_pct), 4) AS avg_roa_pct,
                    ROUND(AVG(roe_pct), 4) AS avg_roe_pct,
                    ROUND(AVG(nim_pct), 4) AS avg_nim_pct,
                    ROUND(AVG(cet1_ratio_pct), 4) AS avg_cet1_ratio_pct,
                    'REAL_PUBLIC'::varchar(24) AS data_origin
                FROM gold.fact_fdic_bank_financials
                GROUP BY repdte, rep_year, rep_quarter
                ORDER BY repdte ASC;
                """
            )
            fdic_quarterly_series = cur.fetchall()

            cur.execute(
                """
                SELECT DISTINCT ON (cert)
                    cert,
                    institution_name,
                    city,
                    state_code,
                    repdte,
                    asset_thousands,
                    asset_usd,
                    dep_thousands,
                    dep_usd,
                    eq_thousands,
                    eq_usd,
                    eqtot_thousands,
                    eqtot_usd,
                    netinc_ytd_thousands,
                    netinc_ytd_usd,
                    netinc_qtr_thousands,
                    netinc_qtr_usd,
                    roa_pct,
                    cet1_ratio_pct,
                    data_origin
                FROM gold.fact_fdic_bank_financials
                ORDER BY cert, repdte DESC;
                """
            )
            fdic_top_institutions = sorted(
                cur.fetchall(),
                key=lambda r: int(r["asset_thousands"] or 0),
                reverse=True,
            )[:15]

    cfpb_timely_rate_pct = 0.0
    cfpb_monthly_trends: list[dict[str, Any]] = []
    cfpb_top_products: list[dict[str, Any]] = []
    cfpb_top_companies: list[dict[str, Any]] = []
    if _table_exists(conn, "gold.fact_cfpb_complaints"):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(
                        ROUND(
                            100.0 * COUNT(*) FILTER (WHERE is_timely IS TRUE)
                            / NULLIF(COUNT(*) FILTER (WHERE is_timely IS NOT NULL), 0),
                            2
                        ),
                        0.0
                    ) AS timely_rate
                FROM gold.fact_cfpb_complaints;
                """
            )
            cfpb_timely_rate_pct = float(cur.fetchone()["timely_rate"] or 0.0)

            cur.execute(
                """
                SELECT
                    DATE_TRUNC('month', received_date)::date AS complaint_month,
                    COUNT(*)::integer AS total_complaints,
                    COUNT(*) FILTER (WHERE is_timely IS TRUE)::integer AS timely_response_count,
                    COUNT(*) FILTER (WHERE is_monetary_relief)::integer AS monetary_relief_count,
                    COUNT(*) FILTER (WHERE is_in_progress)::integer AS in_progress_count,
                    COALESCE(
                        ROUND(
                            100.0 * COUNT(*) FILTER (WHERE is_timely IS TRUE)
                            / NULLIF(COUNT(*) FILTER (WHERE is_timely IS NOT NULL), 0),
                            2
                        ),
                        0.0
                    )::float AS timely_response_rate_pct
                FROM gold.fact_cfpb_complaints
                GROUP BY 1
                ORDER BY 1 ASC;
                """
            )
            cfpb_monthly_trends = cur.fetchall()

            cur.execute(
                """
                SELECT
                    product AS label,
                    COUNT(*)::integer AS total_complaints,
                    COALESCE(
                        ROUND(
                            100.0 * COUNT(*) FILTER (WHERE is_timely IS TRUE)
                            / NULLIF(COUNT(*) FILTER (WHERE is_timely IS NOT NULL), 0),
                            2
                        ),
                        0.0
                    )::float AS timely_response_rate_pct
                FROM gold.fact_cfpb_complaints
                GROUP BY product
                ORDER BY total_complaints DESC, product ASC
                LIMIT 10;
                """
            )
            cfpb_top_products = cur.fetchall()

            cur.execute(
                """
                SELECT
                    company_name AS label,
                    COUNT(*)::integer AS total_complaints,
                    COALESCE(
                        ROUND(
                            100.0 * COUNT(*) FILTER (WHERE is_timely IS TRUE)
                            / NULLIF(COUNT(*) FILTER (WHERE is_timely IS NOT NULL), 0),
                            2
                        ),
                        0.0
                    )::float AS timely_response_rate_pct
                FROM gold.fact_cfpb_complaints
                GROUP BY company_name
                ORDER BY total_complaints DESC, company_name ASC
                LIMIT 10;
                """
            )
            cfpb_top_companies = cur.fetchall()

    return {
        "data_origin": "REAL_PUBLIC",
        "sec_companies_count": sec_companies_count,
        "sec_observations_count": sec_observations_count,
        "sec_canonical_facts_count": sec_canonical_facts_count,
        "fdic_institutions_count": fdic_institutions_count,
        "fdic_financials_count": fdic_financials_count,
        "cfpb_complaints_count": cfpb_complaints_count,
        "cfpb_timely_rate_pct": cfpb_timely_rate_pct,
        "sec_latest_annual_filings": sec_latest_annual,
        "fdic_quarterly_series": fdic_quarterly_series,
        "fdic_top_institutions": fdic_top_institutions,
        "cfpb_monthly_trends": cfpb_monthly_trends,
        "cfpb_top_products": cfpb_top_products,
        "cfpb_top_companies": cfpb_top_companies,
    }

