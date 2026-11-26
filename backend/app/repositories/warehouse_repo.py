"""Repository for GET /api/warehouse/schema safe metadata across all 10 registered datasets."""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg import sql

from ingestion.db import MEDALLION_SCHEMAS
from ingestion.fx_rates import load_fx_rates
from ingestion.sources.public_schemas import PUBLIC_DATASET_ORDER, PUBLIC_SOURCE_SCHEMAS
from ingestion.sources.schemas import DATASET_ORDER, SOURCE_SCHEMAS

_GOLD_MAPPING: dict[str, tuple[str, str, bool]] = {
    "customers": (
        "gold.dim_customer",
        "One row per customer version (SCD Type 2 on location & segment)",
        True,
    ),
    "accounts": (
        "gold.dim_account",
        "One row per accepted account",
        True,
    ),
    "transactions": (
        "gold.fact_transactions",
        "One row per accepted, deduplicated transaction",
        True,
    ),
    "loans": (
        "gold.fact_loans",
        "One row per accepted loan origination (date_key = disbursement_date)",
        True,
    ),
    "account_snapshots": (
        "gold.fact_account_snapshots",
        "One row per account per snapshot_date",
        False,
    ),
    "sec_submissions": (
        "gold.dim_sec_company",
        "One row per SEC EDGAR filer (10-digit CIK)",
        False,
    ),
    "sec_companyfacts": (
        "gold.fact_sec_filing_observations",
        "One row per SEC XBRL filing observation (cik, taxonomy, concept, unit, period_start_date_key, end_date, accn)",
        True,
    ),
    "fdic_institutions": (
        "gold.dim_fdic_institution",
        "One row per FDIC-insured institution (FDIC certificate number CERT)",
        False,
    ),
    "fdic_financials": (
        "gold.fact_fdic_bank_financials",
        "One row per FDIC institution per quarterly Call Report date (cert, repdte)",
        True,
    ),
    "cfpb_complaints": (
        "gold.fact_cfpb_complaints",
        "One row per public CFPB consumer complaint (opaque non-empty complaint_id)",
        True,
    ),
}


def _safe_table_count(conn: psycopg.Connection, qualified_name: str) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS oid;", (qualified_name,))
        oid = cur.fetchone()["oid"]
        if oid is None:
            return 0
        schema_part, table_part = qualified_name.split(".")
        cur.execute(
            sql.SQL("SELECT COUNT(*) AS cnt FROM {}.{};").format(
                sql.Identifier(schema_part),
                sql.Identifier(table_part),
            )
        )
        return int(cur.fetchone()["cnt"])


def _fetch_registry_map(conn: psycopg.Connection) -> dict[str, dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('meta.source_registry') AS oid;")
        if cur.fetchone()["oid"] is None:
            return {}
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
            FROM meta.source_registry;
            """
        )
        rows = cur.fetchall()
    return {row["source_name"]: dict(row) for row in rows}


def get_warehouse_metadata(conn: psycopg.Connection) -> dict[str, Any]:
    registry_map = _fetch_registry_map(conn)
    datasets: list[dict[str, Any]] = []

    all_dataset_names: tuple[str, ...] = (*DATASET_ORDER, *PUBLIC_DATASET_ORDER)

    for ds_name in all_dataset_names:
        is_public = ds_name in PUBLIC_SOURCE_SCHEMAS
        schema: Any = PUBLIC_SOURCE_SCHEMAS[ds_name] if is_public else SOURCE_SCHEMAS[ds_name]
        default_gold, grain, default_explorer = _GOLD_MAPPING[ds_name]
        reg = registry_map.get(ds_name, {})

        bronze_table = reg.get("bronze_table") or (schema.bronze_table if is_public else f"bronze.{ds_name}")
        silver_table = reg.get("silver_table") or (schema.silver_table if is_public else f"silver.{ds_name}")
        gold_table = reg.get("gold_model") or default_gold
        explorer_supported = (
            bool(reg["explorer_supported"])
            if "explorer_supported" in reg and reg["explorer_supported"] is not None
            else default_explorer
        )

        datasets.append(
            {
                "dataset_name": ds_name,
                "display_name": reg.get("display_name") or (schema.display_name if is_public else ds_name),
                "provider": reg.get("provider")
                or (schema.provider if is_public else "FinVault Deterministic Synthetic Generator"),
                "data_origin": reg.get("data_origin") or ("REAL_PUBLIC" if is_public else "SYNTHETIC_DEMO"),
                "source_type": reg.get("source_type") or ("PUBLIC_API" if is_public else "SYNTHETIC_CSV"),
                "refresh_cadence": reg.get("refresh_cadence") or "",
                "license_summary": reg.get("license_summary") or "",
                "last_successful_batch_id": reg.get("last_successful_batch_id"),
                "last_successful_ingested_at": reg.get("last_successful_ingested_at"),
                "bronze_table": bronze_table,
                "silver_table": silver_table,
                "gold_model": gold_table,
                "grain": grain,
                "business_key": list(schema.business_key),
                "explorer_supported": explorer_supported,
                "row_counts": {
                    "bronze": _safe_table_count(conn, bronze_table),
                    "silver": _safe_table_count(conn, silver_table),
                    "gold": _safe_table_count(conn, gold_table),
                },
                "columns": [
                    {
                        "name": col.name,
                        "logical_type": col.logical_type,
                        "required": col.required,
                        "description": col.description,
                    }
                    for col in schema.columns
                ],
            }
        )

    fx_entries = load_fx_rates()
    return {
        "medallion_schemas": list(MEDALLION_SCHEMAS),
        "datasets": datasets,
        "fx_rates": [
            {
                "currency": e.currency,
                "usd_rate": e.usd_rate,
                "rate_version": e.rate_version,
                "effective_date": e.effective_date,
                "rate_source_note": e.rate_source_note,
            }
            for e in fx_entries.values()
        ],
    }
