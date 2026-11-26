"""Repository for /api/explorer/* endpoints (strictly 4 datasets: transactions, customers, accounts, loans)."""

from __future__ import annotations

from datetime import date
import math
from typing import Any

import psycopg

_TXN_SORT_MAP = {
    "transaction_timestamp": "transaction_timestamp",
    "amount": "amount",
    "estimated_amount_usd": "estimated_amount_usd",
    "transaction_id": "transaction_id",
}
_CUST_SORT_MAP = {
    "customer_id": "customer_id",
    "customer_name": "customer_name",
    "customer_creation_date": "customer_creation_date",
    "effective_from": "effective_from",
}
_ACCT_SORT_MAP = {
    "account_id": "account_id",
    "opening_date": "opening_date",
    "account_type": "account_type",
    "account_status": "account_status",
}
_LOAN_SORT_MAP = {
    "loan_id": "loan_id",
    "principal_amount": "principal_amount",
    "outstanding_amount": "outstanding_amount",
    "disbursement_date": "disbursement_date",
    "interest_rate": "interest_rate",
}


def _table_exists(conn: psycopg.Connection, regclass_name: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS oid;", (regclass_name,))
        row = cur.fetchone()
    return bool(row and row["oid"] is not None)


def _paginated_response(items: list[dict[str, Any]], total: int, page: int, page_size: int) -> dict[str, Any]:
    return {
        "items": items,
        "pagination": {
            "page": page,
            "page_size": page_size,
            "total_items": total,
            "total_pages": math.ceil(total / page_size) if total > 0 else 0,
        },
    }


def query_explorer_transactions(
    conn: psycopg.Connection,
    search: str | None = None,
    currency: str | None = None,
    transaction_status: str | None = None,
    transaction_category: str | None = None,
    payment_method: str | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    sort_by: str = "transaction_timestamp",
    sort_dir: str = "desc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _TXN_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    if not _table_exists(conn, "gold.fact_transactions"):
        return _paginated_response([], 0, page, page_size)

    order_col = _TXN_SORT_MAP[sort_by]
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if search:
        clauses.append(
            "(transaction_id ILIKE %(search)s OR customer_id ILIKE %(search)s OR account_id ILIKE %(search)s OR COALESCE(merchant_ref, '') ILIKE %(search)s)"
        )
        params["search"] = f"%{search}%"
    if currency:
        clauses.append("currency = %(currency)s")
        params["currency"] = currency
    if transaction_status:
        clauses.append("transaction_status = %(transaction_status)s")
        params["transaction_status"] = transaction_status
    if transaction_category:
        clauses.append("transaction_category = %(transaction_category)s")
        params["transaction_category"] = transaction_category
    if payment_method:
        clauses.append("payment_method = %(payment_method)s")
        params["payment_method"] = payment_method
    if date_from:
        clauses.append("transaction_timestamp >= %(date_from)s::timestamptz")
        params["date_from"] = date_from
    if date_to:
        clauses.append("transaction_timestamp < (%(date_to)s::date + INTERVAL '1 day')::timestamptz")
        params["date_to"] = date_to

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS total FROM gold.fact_transactions WHERE {where_sql};", params)
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"""
            SELECT
                transaction_id, customer_id, account_id, transaction_timestamp,
                amount, currency, applied_fx_rate, fx_rate_version, estimated_amount_usd,
                transaction_category, payment_method, transaction_status,
                merchant_ref, is_late_arrival, batch_id
            FROM gold.fact_transactions
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, transaction_id ASC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()
    return _paginated_response(items, total, page, page_size)


def query_explorer_customers(
    conn: psycopg.Connection,
    search: str | None = None,
    customer_segment: str | None = None,
    location: str | None = None,
    include_history: bool = False,
    sort_by: str = "customer_id",
    sort_dir: str = "asc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _CUST_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    if not _table_exists(conn, "gold.dim_customer"):
        return _paginated_response([], 0, page, page_size)

    order_col = _CUST_SORT_MAP[sort_by]
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE" if include_history else "is_current = TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if search:
        clauses.append(
            "(customer_id ILIKE %(search)s OR customer_name ILIKE %(search)s OR COALESCE(email, '') ILIKE %(search)s OR location ILIKE %(search)s)"
        )
        params["search"] = f"%{search}%"
    if customer_segment:
        clauses.append("customer_segment = %(customer_segment)s")
        params["customer_segment"] = customer_segment
    if location:
        clauses.append("location ILIKE %(location)s")
        params["location"] = f"%{location}%"

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS total FROM gold.dim_customer WHERE {where_sql};", params)
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"""
            SELECT
                customer_key, customer_id, customer_name, email, location,
                customer_segment, customer_creation_date, effective_from,
                effective_to, is_current, version_number
            FROM gold.dim_customer
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, version_number DESC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()
    return _paginated_response(items, total, page, page_size)


def get_customer_scd2_history(conn: psycopg.Connection, customer_id: str) -> dict[str, Any] | None:
    if not _table_exists(conn, "gold.dim_customer"):
        return None
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                customer_key, customer_id, customer_name, email, location,
                customer_segment, customer_creation_date, effective_from,
                effective_to, is_current, version_number
            FROM gold.dim_customer
            WHERE customer_id = %s
            ORDER BY version_number DESC;
            """,
            (customer_id,),
        )
        history = cur.fetchall()
    if not history:
        return None
    current = next((row for row in history if row["is_current"]), history[0])
    return {"current": current, "history": history}


def query_explorer_accounts(
    conn: psycopg.Connection,
    search: str | None = None,
    account_type: str | None = None,
    account_status: str | None = None,
    currency: str | None = None,
    sort_by: str = "account_id",
    sort_dir: str = "asc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _ACCT_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    if not _table_exists(conn, "gold.dim_account"):
        return _paginated_response([], 0, page, page_size)

    order_col = _ACCT_SORT_MAP[sort_by]
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if search:
        clauses.append("(account_id ILIKE %(search)s OR customer_id ILIKE %(search)s)")
        params["search"] = f"%{search}%"
    if account_type:
        clauses.append("account_type = %(account_type)s")
        params["account_type"] = account_type
    if account_status:
        clauses.append("account_status = %(account_status)s")
        params["account_status"] = account_status
    if currency:
        clauses.append("currency = %(currency)s")
        params["currency"] = currency

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS total FROM gold.dim_account WHERE {where_sql};", params)
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"""
            SELECT
                account_id, customer_id, account_type, account_status,
                opening_date, currency, batch_id
            FROM gold.dim_account
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, account_id ASC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()
    return _paginated_response(items, total, page, page_size)


def query_explorer_loans(
    conn: psycopg.Connection,
    search: str | None = None,
    loan_status: str | None = None,
    sort_by: str = "disbursement_date",
    sort_dir: str = "desc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _LOAN_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    if not _table_exists(conn, "gold.fact_loans"):
        return _paginated_response([], 0, page, page_size)

    order_col = _LOAN_SORT_MAP[sort_by]
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if search:
        clauses.append("(loan_id ILIKE %(search)s OR customer_id ILIKE %(search)s)")
        params["search"] = f"%{search}%"
    if loan_status:
        clauses.append("loan_status = %(loan_status)s")
        params["loan_status"] = loan_status

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS total FROM gold.fact_loans WHERE {where_sql};", params)
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"""
            SELECT
                loan_id, customer_id, principal_amount, outstanding_amount,
                interest_rate, loan_status, disbursement_date, maturity_date, batch_id
            FROM gold.fact_loans
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, loan_id ASC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()
    return _paginated_response(items, total, page, page_size)


# ---------------------------------------------------------------------------
# Stage 6: Public Financial Data Explorer Queries (SEC EDGAR, FDIC, CFPB)
# ---------------------------------------------------------------------------

_SEC_SORT_MAP = {
    "end_date": "end_date",
    "filed_date": "filed_date",
    "val_usd": "val_usd",
    "concept": "concept",
    "cik": "cik",
}
_FDIC_SORT_MAP = {
    "repdte": "repdte",
    "asset_thousands": "asset_thousands",
    "dep_thousands": "dep_thousands",
    "netinc_ytd_thousands": "netinc_ytd_thousands",
    "cert": "cert",
}
_CFPB_SORT_MAP = {
    "date_received": "date_received",
    "received_date": "received_date",
    "company_name": "company_name",
    "product": "product",
    "complaint_id": "complaint_id",
}


def query_explorer_sec_filings(
    conn: psycopg.Connection,
    view_mode: str = "canonical",
    search: str | None = None,
    cik: str | None = None,
    concept: str | None = None,
    form: str | None = None,
    sort_by: str = "end_date",
    sort_dir: str = "desc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _SEC_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    target_table = (
        "gold.fact_sec_filing_observations"
        if view_mode == "observations"
        else "gold.fact_sec_canonical_period_facts"
    )
    if not _table_exists(conn, target_table) or not _table_exists(conn, "gold.dim_sec_company"):
        return {**_paginated_response([], 0, page, page_size), "view_mode": view_mode}

    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if view_mode == "observations":
        filed_col = "f.filed_date"
        form_col = "f.form"
        accn_col = "f.accn"
        obs_key_col = "f.observation_key"
    else:
        filed_col = "f.selected_filed_date"
        form_col = "f.selected_form"
        accn_col = "f.selected_accn"
        obs_key_col = "f.selected_observation_key"

    order_col_map = {
        "end_date": "f.end_date",
        "filed_date": filed_col,
        "val_usd": "f.val_usd",
        "concept": "f.concept",
        "cik": "f.cik",
    }
    order_col = order_col_map[sort_by]

    if search:
        clauses.append(
            f"(f.cik ILIKE %(search)s OR c.entity_name ILIKE %(search)s OR COALESCE(c.primary_ticker, '') ILIKE %(search)s OR f.concept ILIKE %(search)s OR {accn_col} ILIKE %(search)s)"
        )
        params["search"] = f"%{search}%"
    if cik:
        clauses.append("f.cik = %(cik)s")
        params["cik"] = cik.strip().zfill(10)
    if concept:
        clauses.append("f.concept = %(concept)s")
        params["concept"] = concept
    if form:
        clauses.append(f"{form_col} = %(form)s")
        params["form"] = form

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT COUNT(*) AS total
            FROM {target_table} f
            INNER JOIN gold.dim_sec_company c ON f.cik = c.cik
            WHERE {where_sql};
            """,
            params,
        )
        total = int(cur.fetchone()["total"])

        if view_mode == "observations":
            cur.execute(
                f"""
                SELECT
                    f.observation_key,
                    f.cik,
                    c.entity_name,
                    c.primary_ticker,
                    f.taxonomy,
                    f.concept,
                    f.concept_label,
                    f.unit,
                    f.is_instant,
                    f.start_date,
                    f.period_start_date_key,
                    f.end_date,
                    f.period_days,
                    f.val_usd,
                    f.accn,
                    f.filed_date,
                    f.form,
                    f.fy,
                    f.fp,
                    f.frame,
                    EXISTS (
                        SELECT 1
                        FROM gold.fact_sec_canonical_period_facts cf
                        WHERE cf.selected_observation_key = f.observation_key
                    ) AS is_canonical,
                    COUNT(*) OVER (
                        PARTITION BY f.cik, f.taxonomy, f.concept, f.unit, f.period_start_date_key, f.end_date
                    )::integer AS observation_version_count,
                    (f.form IN ('10-K/A', '10-Q/A')) AS has_restatement_or_comparative,
                    f.batch_id,
                    f.data_origin
                FROM gold.fact_sec_filing_observations f
                INNER JOIN gold.dim_sec_company c ON f.cik = c.cik
                WHERE {where_sql}
                ORDER BY {order_col} {direction}, {obs_key_col} ASC
                LIMIT %(limit)s OFFSET %(offset)s;
                """,
                params,
            )
        else:
            cur.execute(
                f"""
                SELECT
                    f.selected_observation_key AS observation_key,
                    f.cik,
                    c.entity_name,
                    c.primary_ticker,
                    f.taxonomy,
                    f.concept,
                    f.concept_label,
                    f.unit,
                    f.is_instant,
                    f.start_date,
                    f.period_start_date_key,
                    f.end_date,
                    f.period_days,
                    f.val_usd,
                    f.selected_accn AS accn,
                    f.selected_filed_date AS filed_date,
                    f.selected_form AS form,
                    f.selected_fy AS fy,
                    f.selected_fp AS fp,
                    f.selected_frame AS frame,
                    TRUE AS is_canonical,
                    f.observation_version_count,
                    f.has_restatement_or_comparative,
                    f.batch_id,
                    f.data_origin
                FROM gold.fact_sec_canonical_period_facts f
                INNER JOIN gold.dim_sec_company c ON f.cik = c.cik
                WHERE {where_sql}
                ORDER BY {order_col} {direction}, {obs_key_col} ASC
                LIMIT %(limit)s OFFSET %(offset)s;
                """,
                params,
            )
        items = cur.fetchall()

    return {
        **_paginated_response(items, total, page, page_size),
        "view_mode": view_mode,
    }


def query_explorer_fdic_financials(
    conn: psycopg.Connection,
    search: str | None = None,
    cert: int | None = None,
    state_code: str | None = None,
    bank_class: str | None = None,
    repdte_from: date | None = None,
    repdte_to: date | None = None,
    sort_by: str = "repdte",
    sort_dir: str = "desc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _FDIC_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    if not _table_exists(conn, "gold.fact_fdic_bank_financials"):
        return _paginated_response([], 0, page, page_size)

    order_col = _FDIC_SORT_MAP[sort_by]
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if search:
        clauses.append(
            "(cert::text ILIKE %(search)s OR institution_name ILIKE %(search)s OR COALESCE(city, '') ILIKE %(search)s OR COALESCE(state_code, '') ILIKE %(search)s)"
        )
        params["search"] = f"%{search}%"
    if cert is not None:
        clauses.append("cert = %(cert)s")
        params["cert"] = int(cert)
    if state_code:
        clauses.append("state_code = %(state_code)s")
        params["state_code"] = state_code.strip().upper()
    if bank_class:
        clauses.append("bank_class = %(bank_class)s")
        params["bank_class"] = bank_class.strip().upper()
    if repdte_from:
        clauses.append("repdte >= %(repdte_from)s")
        params["repdte_from"] = repdte_from
    if repdte_to:
        clauses.append("repdte <= %(repdte_to)s")
        params["repdte_to"] = repdte_to

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT COUNT(*) AS total FROM gold.fact_fdic_bank_financials WHERE {where_sql};",
            params,
        )
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"""
            SELECT
                financial_key,
                cert,
                rssdid,
                institution_name,
                city,
                state_code,
                is_active,
                bank_class,
                repdte,
                rep_year,
                rep_quarter,
                asset_thousands,
                asset_usd,
                dep_thousands,
                dep_usd,
                liab_thousands,
                liab_usd,
                eq_thousands,
                eq_usd,
                eqtot_thousands,
                eqtot_usd,
                lnlsnet_thousands,
                lnlsnet_usd,
                netinc_ytd_thousands,
                netinc_ytd_usd,
                netinc_qtr_thousands,
                netinc_qtr_usd,
                intinc_ytd_thousands,
                intinc_qtr_thousands,
                eintexp_ytd_thousands,
                eintexp_qtr_thousands,
                roa_pct,
                roe_pct,
                nim_pct,
                cet1_ratio_pct,
                tier1_leverage_ratio_pct,
                full_time_employees,
                domestic_offices,
                batch_id,
                data_origin
            FROM gold.fact_fdic_bank_financials
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, cert ASC, repdte DESC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()
    return _paginated_response(items, total, page, page_size)


def query_explorer_cfpb_complaints(
    conn: psycopg.Connection,
    search: str | None = None,
    company: str | None = None,
    product: str | None = None,
    state: str | None = None,
    timely: str | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    sort_by: str = "date_received",
    sort_dir: str = "desc",
    page: int = 1,
    page_size: int = 25,
) -> dict[str, Any]:
    if sort_by not in _CFPB_SORT_MAP:
        raise ValueError(f"Unsupported sort_by '{sort_by}'.")
    if not _table_exists(conn, "gold.fact_cfpb_complaints"):
        return _paginated_response([], 0, page, page_size)

    order_col = _CFPB_SORT_MAP[sort_by]
    direction = "ASC" if sort_dir.lower() == "asc" else "DESC"
    clauses = ["TRUE"]
    params: dict[str, Any] = {"limit": page_size, "offset": (page - 1) * page_size}

    if search:
        clauses.append(
            "(complaint_id ILIKE %(search)s OR company_name ILIKE %(search)s OR product ILIKE %(search)s OR issue ILIKE %(search)s OR COALESCE(company_response, '') ILIKE %(search)s)"
        )
        params["search"] = f"%{search}%"
    if company:
        clauses.append("company_name ILIKE %(company)s")
        params["company"] = f"%{company.strip()}%"
    if product:
        clauses.append("product = %(product)s")
        params["product"] = product
    if state:
        clauses.append("state = %(state)s")
        params["state"] = state.strip().upper()
    if timely:
        clauses.append("timely = %(timely)s")
        params["timely"] = timely
    if date_from:
        clauses.append("received_date >= %(date_from)s")
        params["date_from"] = date_from
    if date_to:
        clauses.append("received_date <= %(date_to)s")
        params["date_to"] = date_to

    where_sql = " AND ".join(clauses)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT COUNT(*) AS total FROM gold.fact_cfpb_complaints WHERE {where_sql};",
            params,
        )
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"""
            SELECT
                complaint_id,
                date_received,
                received_date,
                date_sent_to_company,
                days_to_send_to_company,
                company_name,
                product,
                sub_product,
                issue,
                sub_issue,
                state,
                zip_code,
                tags,
                submitted_via,
                company_response,
                company_public_response,
                timely,
                is_timely,
                consumer_consent_provided,
                consumer_disputed,
                has_narrative,
                is_closed,
                is_monetary_relief,
                is_in_progress,
                is_late_arrival,
                batch_id,
                data_origin
            FROM gold.fact_cfpb_complaints
            WHERE {where_sql}
            ORDER BY {order_col} {direction}, complaint_id DESC
            LIMIT %(limit)s OFFSET %(offset)s;
            """,
            params,
        )
        items = cur.fetchall()
    return _paginated_response(items, total, page, page_size)

