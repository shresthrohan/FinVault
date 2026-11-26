"""High-throughput Silver loader, quarantine writer, and batch quality metric recorder."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import time

import pandas as pd
import psycopg
from psycopg import sql

from ingestion.batch_manager import BatchManager
from ingestion.readers.csv_reader import WATERMARK_COLUMNS
from ingestion.sources.schemas import SOURCE_SCHEMAS
from ingestion.validators.rules import (
    QUALITY_SCORE_FORMULA,
    ValidationOutcome,
    validate_bronze_dataframe,
)


@dataclass(frozen=True)
class SilverLoadResult:
    """Summary returned after validating a Bronze batch into Silver and Quarantine."""

    source_name: str
    batch_id: str
    rows_received: int
    rows_accepted: int
    rows_rejected: int
    duplicate_count: int
    late_arrival_count: int
    quality_score_pct: float
    status: str
    elapsed_seconds: float


_SILVER_TABLE_COLS: dict[str, tuple[str, ...]] = {
    "customers": (
        "customer_id",
        "customer_name",
        "email",
        "location",
        "customer_segment",
        "customer_creation_date",
        "updated_at",
        "is_late_arrival",
        "batch_id",
        "bronze_row_id",
    ),
    "accounts": (
        "account_id",
        "customer_id",
        "account_type",
        "account_status",
        "opening_date",
        "currency",
        "batch_id",
        "bronze_row_id",
    ),
    "transactions": (
        "transaction_id",
        "customer_id",
        "account_id",
        "transaction_timestamp",
        "amount",
        "currency",
        "transaction_category",
        "payment_method",
        "transaction_status",
        "merchant_ref",
        "is_late_arrival",
        "batch_id",
        "bronze_row_id",
    ),
    "loans": (
        "loan_id",
        "customer_id",
        "principal_amount",
        "outstanding_amount",
        "interest_rate",
        "loan_status",
        "disbursement_date",
        "maturity_date",
        "batch_id",
        "bronze_row_id",
    ),
    "account_snapshots": (
        "account_id",
        "snapshot_date",
        "account_balance",
        "batch_id",
        "bronze_row_id",
    ),
}

_SILVER_UPSERT_SQL: dict[str, str] = {
    "customers": """
        INSERT INTO silver.customers (
            customer_id, customer_name, email, location, customer_segment,
            customer_creation_date, updated_at, is_late_arrival, batch_id, bronze_row_id, cleaned_at
        )
        SELECT
            customer_id, customer_name, email, location, customer_segment,
            customer_creation_date, updated_at, is_late_arrival, batch_id, bronze_row_id, NOW()
        FROM {tmp}
        ON CONFLICT (customer_id, updated_at) DO UPDATE SET
            customer_name = EXCLUDED.customer_name,
            email = EXCLUDED.email,
            location = EXCLUDED.location,
            customer_segment = EXCLUDED.customer_segment,
            customer_creation_date = EXCLUDED.customer_creation_date,
            is_late_arrival = EXCLUDED.is_late_arrival,
            batch_id = EXCLUDED.batch_id,
            bronze_row_id = EXCLUDED.bronze_row_id,
            cleaned_at = NOW();
    """,
    "accounts": """
        INSERT INTO silver.accounts (
            account_id, customer_id, account_type, account_status, opening_date, currency,
            batch_id, bronze_row_id, cleaned_at
        )
        SELECT
            account_id, customer_id, account_type, account_status, opening_date, currency,
            batch_id, bronze_row_id, NOW()
        FROM {tmp}
        ON CONFLICT (account_id) DO UPDATE SET
            customer_id = EXCLUDED.customer_id,
            account_type = EXCLUDED.account_type,
            account_status = EXCLUDED.account_status,
            opening_date = EXCLUDED.opening_date,
            currency = EXCLUDED.currency,
            batch_id = EXCLUDED.batch_id,
            bronze_row_id = EXCLUDED.bronze_row_id,
            cleaned_at = NOW();
    """,
    "transactions": """
        INSERT INTO silver.transactions (
            transaction_id, customer_id, account_id, transaction_timestamp, amount, currency,
            transaction_category, payment_method, transaction_status, merchant_ref,
            is_late_arrival, batch_id, bronze_row_id, cleaned_at
        )
        SELECT
            transaction_id, customer_id, account_id, transaction_timestamp, amount, currency,
            transaction_category, payment_method, transaction_status, merchant_ref,
            is_late_arrival, batch_id, bronze_row_id, NOW()
        FROM {tmp}
        ON CONFLICT (transaction_id) DO UPDATE SET
            customer_id = EXCLUDED.customer_id,
            account_id = EXCLUDED.account_id,
            transaction_timestamp = EXCLUDED.transaction_timestamp,
            amount = EXCLUDED.amount,
            currency = EXCLUDED.currency,
            transaction_category = EXCLUDED.transaction_category,
            payment_method = EXCLUDED.payment_method,
            transaction_status = EXCLUDED.transaction_status,
            merchant_ref = EXCLUDED.merchant_ref,
            is_late_arrival = EXCLUDED.is_late_arrival,
            batch_id = EXCLUDED.batch_id,
            bronze_row_id = EXCLUDED.bronze_row_id,
            cleaned_at = NOW();
    """,
    "loans": """
        INSERT INTO silver.loans (
            loan_id, customer_id, principal_amount, outstanding_amount, interest_rate,
            loan_status, disbursement_date, maturity_date, batch_id, bronze_row_id, cleaned_at
        )
        SELECT
            loan_id, customer_id, principal_amount, outstanding_amount, interest_rate,
            loan_status, disbursement_date, maturity_date, batch_id, bronze_row_id, NOW()
        FROM {tmp}
        ON CONFLICT (loan_id) DO UPDATE SET
            customer_id = EXCLUDED.customer_id,
            principal_amount = EXCLUDED.principal_amount,
            outstanding_amount = EXCLUDED.outstanding_amount,
            interest_rate = EXCLUDED.interest_rate,
            loan_status = EXCLUDED.loan_status,
            disbursement_date = EXCLUDED.disbursement_date,
            maturity_date = EXCLUDED.maturity_date,
            batch_id = EXCLUDED.batch_id,
            bronze_row_id = EXCLUDED.bronze_row_id,
            cleaned_at = NOW();
    """,
    "account_snapshots": """
        INSERT INTO silver.account_snapshots (
            account_id, snapshot_date, account_balance, batch_id, bronze_row_id, cleaned_at
        )
        SELECT
            account_id, snapshot_date, account_balance, batch_id, bronze_row_id, NOW()
        FROM {tmp}
        ON CONFLICT (account_id, snapshot_date) DO UPDATE SET
            account_balance = EXCLUDED.account_balance,
            batch_id = EXCLUDED.batch_id,
            bronze_row_id = EXCLUDED.bronze_row_id,
            cleaned_at = NOW();
    """,
}


def _fetch_bronze_batch_dataframe(
    conn: psycopg.Connection,
    source_name: str,
    batch_id: str,
) -> pd.DataFrame:
    schema = SOURCE_SCHEMAS[source_name]
    cols = ["bronze_row_id", "source_row_number", "raw_payload", *schema.column_names]
    query = sql.SQL(
        "SELECT {cols} FROM {table} WHERE batch_id = %s ORDER BY source_row_number ASC;"
    ).format(
        cols=sql.SQL(", ").join(
            sql.SQL("raw_payload::text AS raw_payload_json") if c == "raw_payload" else sql.Identifier(c)
            for c in cols
        ),
        table=sql.Identifier("bronze", source_name),
    )
    out_cols = ["bronze_row_id", "source_row_number", "raw_payload_json", *schema.column_names]
    with conn.cursor() as cur:
        cur.execute(query, (batch_id,))
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=out_cols)


def _fetch_reference_sets(
    conn: psycopg.Connection,
    source_name: str,
) -> tuple[set[str], dict[str, str]]:
    valid_customers: set[str] = set()
    account_types: dict[str, str] = {}
    with conn.cursor() as cur:
        if source_name in ("accounts", "transactions", "loans"):
            cur.execute("SELECT DISTINCT customer_id FROM silver.customers;")
            valid_customers = {row[0] for row in cur.fetchall()}
        if source_name in ("transactions", "account_snapshots"):
            cur.execute("SELECT account_id, account_type FROM silver.accounts;")
            account_types = {row[0]: row[1] for row in cur.fetchall()}
    return valid_customers, account_types


def _bulk_upsert_silver(
    conn: psycopg.Connection,
    source_name: str,
    accepted_df: pd.DataFrame,
    chunk_size: int = 50_000,
) -> None:
    if accepted_df.empty:
        return

    cols = list(_SILVER_TABLE_COLS[source_name])
    tmp_name = f"tmp_silver_{source_name}"

    with conn.cursor() as cur:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {tmp};").format(tmp=sql.Identifier(tmp_name)))
        cur.execute(
            sql.SQL(
                "CREATE TEMP TABLE {tmp} ON COMMIT DROP AS SELECT {cols} FROM {target} WHERE FALSE;"
            ).format(
                tmp=sql.Identifier(tmp_name),
                cols=sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                target=sql.Identifier("silver", source_name),
            )
        )
        copy_stmt = sql.SQL("COPY {tmp} ({cols}) FROM STDIN").format(
            tmp=sql.Identifier(tmp_name),
            cols=sql.SQL(", ").join(sql.Identifier(c) for c in cols),
        )
        col_lists = [accepted_df[c].tolist() for c in cols]
        total = len(accepted_df)
        for start in range(0, total, chunk_size):
            end = min(total, start + chunk_size)
            with cur.copy(copy_stmt) as copy:
                for i in range(start, end):
                    row = []
                    for lst in col_lists:
                        val = lst[i]
                        if isinstance(val, pd.Timestamp):
                            val = val.to_pydatetime()
                        elif pd.isna(val):
                            val = None
                        row.append(val)
                    copy.write_row(tuple(row))

        upsert_query = sql.SQL(_SILVER_UPSERT_SQL[source_name]).format(tmp=sql.Identifier(tmp_name))
        cur.execute(upsert_query)


def _bulk_insert_quarantine(
    conn: psycopg.Connection,
    issues_df: pd.DataFrame,
    chunk_size: int = 50_000,
) -> None:
    if issues_df.empty:
        return

    cols = [
        "batch_id",
        "source_name",
        "bronze_row_id",
        "source_row_number",
        "source_record_id",
        "raw_record",
        "failed_rule_code",
        "failed_rule_name",
        "quality_dimension",
        "explanation",
        "severity",
    ]
    tmp_name = "tmp_quarantine_issues"
    with conn.cursor() as cur:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {tmp};").format(tmp=sql.Identifier(tmp_name)))
        cur.execute(
            sql.SQL(
                "CREATE TEMP TABLE {tmp} ON COMMIT DROP AS SELECT {cols} FROM quarantine.validation_issues WHERE FALSE;"
            ).format(
                tmp=sql.Identifier(tmp_name),
                cols=sql.SQL(", ").join(sql.Identifier(c) for c in cols),
            )
        )
        copy_stmt = sql.SQL("COPY {tmp} ({cols}) FROM STDIN").format(
            tmp=sql.Identifier(tmp_name),
            cols=sql.SQL(", ").join(sql.Identifier(c) for c in cols),
        )
        col_lists = [issues_df[c].tolist() for c in cols]
        total = len(issues_df)
        for start in range(0, total, chunk_size):
            end = min(total, start + chunk_size)
            with cur.copy(copy_stmt) as copy:
                for i in range(start, end):
                    copy.write_row(tuple(lst[i] for lst in col_lists))

        cur.execute(
            sql.SQL(
                """
                INSERT INTO quarantine.validation_issues (
                    batch_id, source_name, bronze_row_id, source_row_number, source_record_id,
                    raw_record, failed_rule_code, failed_rule_name, quality_dimension,
                    explanation, severity
                )
                SELECT
                    batch_id, source_name, bronze_row_id, source_row_number, source_record_id,
                    raw_record, failed_rule_code, failed_rule_name, quality_dimension,
                    explanation, severity
                FROM {tmp}
                ON CONFLICT (batch_id, source_name, source_row_number, failed_rule_code) DO NOTHING;
                """
            ).format(tmp=sql.Identifier(tmp_name))
        )


def _upsert_quality_metrics(
    conn: psycopg.Connection,
    batch_id: str,
    outcome: ValidationOutcome,
) -> float:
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
                late_arrival_count, quality_score_pct, score_formula, calculated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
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
                score,
                QUALITY_SCORE_FORMULA,
            ),
        )
    return score


def validate_and_load_silver(
    conn: psycopg.Connection,
    source_name: str,
    batch_id: str,
    batch_manager: BatchManager | None = None,
    finalize_batch_status: bool = True,
    commit_watermark: bool = True,
) -> SilverLoadResult:
    """Validate Bronze rows for a batch, load Silver, write Quarantine, and record metrics."""
    started = time.perf_counter()
    mgr = batch_manager or BatchManager()

    existing_wm, saved_lookback = mgr.get_watermark(conn, source_name)
    raw_df = _fetch_bronze_batch_dataframe(conn, source_name, batch_id)
    valid_cust_ids, account_type_map = _fetch_reference_sets(conn, source_name)

    outcome = validate_bronze_dataframe(
        source_name=source_name,
        df=raw_df,
        batch_id=batch_id,
        valid_customer_ids=valid_cust_ids,
        account_type_map=account_type_map,
        watermark_cutoff=existing_wm,
    )

    try:
        _bulk_upsert_silver(conn, source_name, outcome.accepted_df)
        _bulk_insert_quarantine(conn, outcome.issues_df)
        score = _upsert_quality_metrics(conn, batch_id, outcome)

        if finalize_batch_status:
            status = mgr.finalize_batch(
                conn=conn,
                batch_id=batch_id,
                rows_accepted=outcome.rows_accepted,
                rows_rejected=outcome.rows_rejected,
                duplicate_count=outcome.duplicate_count,
                late_arrival_count=outcome.late_arrival_count,
            )
            if commit_watermark and source_name in WATERMARK_COLUMNS:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT watermark_to FROM meta.ingestion_batches WHERE batch_id = %s;",
                        (batch_id,),
                    )
                    wm_row = cur.fetchone()
                if wm_row and wm_row[0] is not None:
                    mgr.commit_watermark(
                        conn=conn,
                        source_name=source_name,
                        watermark_column=WATERMARK_COLUMNS[source_name],
                        watermark_value=wm_row[0],
                        batch_id=batch_id,
                        lookback_days=saved_lookback,
                    )
        else:
            status = "SUCCEEDED" if outcome.rows_rejected == 0 else "PARTIALLY_SUCCEEDED"
        conn.commit()
    except Exception as exc:
        conn.rollback()
        mgr.mark_failed(conn, batch_id, f"Silver/Quarantine load failed: {exc}")
        conn.commit()
        raise

    elapsed = time.perf_counter() - started
    return SilverLoadResult(
        source_name=source_name,
        batch_id=batch_id,
        rows_received=outcome.rows_received,
        rows_accepted=outcome.rows_accepted,
        rows_rejected=outcome.rows_rejected,
        duplicate_count=outcome.duplicate_count,
        late_arrival_count=outcome.late_arrival_count,
        quality_score_pct=score,
        status=status,
        elapsed_seconds=elapsed,
    )
