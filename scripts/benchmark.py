"""Reproducible benchmark suite for FinVault ingestion, transformation, query latency, and storage."""

from __future__ import annotations

import argparse
import csv
from dataclasses import asdict
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import platform
import statistics
import sys
import time
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.config import get_settings
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.sources.generator import GenerationConfig, generate_datasets
from orchestration.pipeline_tasks import run_pipeline
from warehouse.dbt_runner import run_dbt

BENCHMARK_QUERIES: list[tuple[str, str, str]] = [
    (
        "Q1_overview_kpis_est_usd",
        "Overview KPIs across all currencies using static USD FX",
        """
        SELECT
            COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00),
            COUNT(*),
            COUNT(DISTINCT ft.customer_id) FILTER (WHERE ft.transaction_status = 'COMPLETED'),
            COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED')
        FROM gold.fact_transactions ft
        INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key;
        """,
    ),
    (
        "Q2_overview_kpis_native_usd",
        "Overview KPIs filtered to native USD transactions",
        """
        SELECT
            COALESCE(SUM(ft.amount) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00),
            COUNT(*),
            COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED')
        FROM gold.fact_transactions ft
        WHERE ft.currency = 'USD';
        """,
    ),
    (
        "Q3_daily_transaction_trend",
        "Daily completed transaction volume and count trend",
        """
        SELECT
            dd.full_date,
            COUNT(*) AS txn_count,
            COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00) AS vol_usd
        FROM gold.fact_transactions ft
        INNER JOIN gold.dim_date dd ON ft.date_key = dd.date_key
        GROUP BY dd.full_date
        ORDER BY dd.full_date;
        """,
    ),
    (
        "Q4_customer_segment_analytics",
        "Active customers and volume by current SCD2 customer segment",
        """
        SELECT
            dc.customer_segment,
            COUNT(DISTINCT dc.customer_id) AS total_customers,
            COUNT(DISTINCT ft.customer_id) FILTER (WHERE ft.transaction_status = 'COMPLETED') AS active_customers,
            COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00) AS vol_usd
        FROM gold.dim_customer dc
        LEFT JOIN gold.fact_transactions ft ON dc.customer_id = ft.customer_id
        WHERE dc.is_current = TRUE
        GROUP BY dc.customer_segment;
        """,
    ),
    (
        "Q5_payment_performance",
        "Payment rail volume and failure rate breakdown",
        """
        SELECT
            ft.payment_method,
            COUNT(*) AS total_txns,
            COUNT(*) FILTER (WHERE ft.transaction_status = 'FAILED') AS failed_txns,
            COALESCE(SUM(ft.estimated_amount_usd) FILTER (WHERE ft.transaction_status = 'COMPLETED'), 0.00) AS vol_usd
        FROM gold.fact_transactions ft
        GROUP BY ft.payment_method;
        """,
    ),
    (
        "Q6_explorer_transactions_page",
        "Paginated filtered Explorer query ordered by transaction_timestamp DESC",
        """
        SELECT
            transaction_id, customer_id, account_id, transaction_timestamp,
            amount, currency, estimated_amount_usd, transaction_status
        FROM gold.fact_transactions
        WHERE currency = 'USD'
          AND transaction_status = 'COMPLETED'
        ORDER BY transaction_timestamp DESC, transaction_id ASC
        LIMIT 25 OFFSET 0;
        """,
    ),
]


def _reset_warehouse_for_benchmark() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.account_snapshots,
                    silver.transactions,
                    silver.loans,
                    silver.accounts,
                    silver.customers,
                    quarantine.validation_issues,
                    meta.quality_run_metrics,
                    meta.pipeline_task_runs,
                    meta.pipeline_runs,
                    meta.source_watermarks,
                    meta.ingestion_batches
                CASCADE;
                """
            )
            cur.execute(
                """
                DROP TABLE IF EXISTS
                    gold.account_balance_snapshots,
                    gold.loan_portfolio,
                    gold.payment_performance,
                    gold.customer_summary,
                    gold.transaction_summary,
                    gold.fact_account_snapshots,
                    gold.fact_loans,
                    gold.fact_transactions,
                    gold.dim_account,
                    gold.dim_customer,
                    gold.dim_payment_method,
                    gold.dim_date,
                    gold.fx_rates
                CASCADE;
                """
            )
        conn.commit()


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    low = int(rank)
    high = min(len(sorted_vals) - 1, low + 1)
    frac = rank - low
    return sorted_vals[low] + frac * (sorted_vals[high] - sorted_vals[low])


def _measure_queries(trials: int) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    with get_connection() as conn:
        with conn.cursor() as cur:
            for query_id, description, sql_text in BENCHMARK_QUERIES:
                # 1 warmup run
                cur.execute(sql_text)
                cur.fetchall()

                latencies_ms: list[float] = []
                row_count = 0
                for _ in range(trials):
                    t0 = time.perf_counter()
                    cur.execute(sql_text)
                    rows = cur.fetchall()
                    latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                    row_count = len(rows)

                sorted_ms = sorted(latencies_ms)
                results.append(
                    {
                        "query_id": query_id,
                        "description": description,
                        "trials": trials,
                        "rows_returned": row_count,
                        "min_ms": round(sorted_ms[0], 2),
                        "median_ms": round(statistics.median(sorted_ms), 2),
                        "p95_ms": round(_percentile(sorted_ms, 95.0), 2),
                        "max_ms": round(sorted_ms[-1], 2),
                        "raw_trials_ms": [round(x, 2) for x in latencies_ms],
                    }
                )
    return results


def _collect_schema_storage() -> dict[str, float]:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    schemaname,
                    ROUND(SUM(pg_total_relation_size(quote_ident(schemaname) || '.' || quote_ident(tablename))) / (1024.0 * 1024.0), 3) AS total_mb
                FROM pg_tables
                WHERE schemaname IN ('meta', 'bronze', 'silver', 'quarantine', 'gold')
                GROUP BY schemaname
                ORDER BY schemaname;
                """
            )
            return {row[0]: float(row[1]) for row in cur.fetchall()}


def _verify_reconciliation() -> dict[str, Any]:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM silver.transactions;")
            silver_txn_cnt, silver_txn_sum = cur.fetchone()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM gold.fact_transactions;")
            gold_txn_cnt, gold_txn_sum = cur.fetchone()

            cur.execute("SELECT COUNT(*) FROM silver.account_snapshots;")
            silver_snap_cnt = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM gold.fact_account_snapshots;")
            gold_snap_cnt = cur.fetchone()[0]

            cur.execute(
                """
                SELECT
                    SUM(rows_received),
                    SUM(rows_accepted),
                    SUM(rows_rejected)
                FROM meta.quality_run_metrics;
                """
            )
            tot_recv, tot_acc, tot_rej = cur.fetchone()

    ok = (
        silver_txn_cnt == gold_txn_cnt
        and silver_txn_sum == gold_txn_sum
        and silver_snap_cnt == gold_snap_cnt
        and int(tot_recv) == int(tot_acc) + int(tot_rej)
    )
    if not ok:
        raise RuntimeError("Warehouse reconciliation check failed during benchmark!")

    return {
        "reconciliation_passed": True,
        "silver_transactions": int(silver_txn_cnt),
        "gold_fact_transactions": int(gold_txn_cnt),
        "silver_account_snapshots": int(silver_snap_cnt),
        "gold_fact_account_snapshots": int(gold_snap_cnt),
        "total_rows_received": int(tot_recv),
        "total_rows_accepted": int(tot_acc),
        "total_rows_rejected": int(tot_rej),
    }


def _collect_environment() -> dict[str, Any]:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SHOW server_version;")
            pg_version = cur.fetchone()[0]
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "python_version": platform.python_version(),
        "postgres_version": pg_version,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run reproducible FinVault benchmarks.")
    parser.add_argument("--profile", default="benchmark", choices=["small", "dev", "benchmark"])
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--trials", type=int, default=5)
    args = parser.parse_args(argv)

    settings = get_settings()
    data_dir = settings.finvault_data_dir / args.profile
    results_dir = PROJECT_ROOT / "benchmarks" / "results"
    results_dir.mkdir(parents=True, exist_ok=True)

    # Ensure deterministic dataset exists on disk
    gen_start = time.perf_counter()
    manifest = generate_datasets(
        GenerationConfig(profile=args.profile, seed=args.seed, clean=False, include_incremental=True),
        data_dir,
    )
    gen_seconds = round(time.perf_counter() - gen_start, 3)

    env_info = _collect_environment()

    # Phase A: Full-refresh baseline WITHOUT Gold analytical indexes
    _reset_warehouse_for_benchmark()
    print("[1/4] Running initial benchmark batch (full-refresh Gold, baseline without indexes)...")
    init_run = run_pipeline(
        input_dir=data_dir,
        incremental=False,
        full_refresh_gold=True,
        dbt_vars={"create_gold_indexes": False},
        triggered_by="benchmark_initial",
        settings=settings,
    )
    if init_run.status not in ("SUCCEEDED", "PARTIALLY_SUCCEEDED"):
        raise RuntimeError(f"Initial benchmark run failed: {init_run.error_summary}")

    print(f"[2/4] Measuring baseline query latencies ({args.trials} trials each)...")
    baseline_queries = _measure_queries(args.trials)

    # Phase B: Incremental batch WITH Gold analytical indexes + equivalent full-refresh comparison
    print("[3/4] Running incremental batch (with Gold indexes)...")
    inc_run = run_pipeline(
        input_dir=data_dir / "incremental",
        incremental=True,
        full_refresh_gold=False,
        dbt_vars={"create_gold_indexes": True},
        triggered_by="benchmark_incremental",
        settings=settings,
    )
    if inc_run.status not in ("SUCCEEDED", "PARTIALLY_SUCCEEDED"):
        raise RuntimeError(f"Incremental benchmark run failed: {inc_run.error_summary}")

    # Measure equivalent-state full-refresh dbt build on combined Silver dataset (with indexes)
    print("[4/4] Measuring equivalent-state dbt full-refresh + indexed query latencies...")
    equiv_full = run_dbt(["run", "--full-refresh", "--vars", '{"create_gold_indexes": true}'])
    if equiv_full.returncode != 0:
        raise RuntimeError(f"Equivalent full-refresh dbt run failed:\n{equiv_full.stdout}\n{equiv_full.stderr}")
    equiv_test = run_dbt(["test"])
    if equiv_test.returncode != 0:
        raise RuntimeError(f"Post-benchmark dbt test failed:\n{equiv_test.stdout}\n{equiv_test.stderr}")

    indexed_queries = _measure_queries(args.trials)
    storage_mb = _collect_schema_storage()
    reconciliation = _verify_reconciliation()

    init_bronze_s = init_run.stage_timings.get("ingest_to_bronze", 0.0)
    init_val_s = (
        init_run.stage_timings.get("validate_and_profile", 0.0)
        + init_run.stage_timings.get("load_valid_silver", 0.0)
        + init_run.stage_timings.get("write_quarantine", 0.0)
    )
    init_rows_per_sec = round(init_run.rows_received / init_bronze_s, 1) if init_bronze_s > 0 else 0.0

    query_comparison = []
    for base_q, idx_q in zip(baseline_queries, indexed_queries):
        speedup = (
            round(((base_q["median_ms"] - idx_q["median_ms"]) / base_q["median_ms"]) * 100.0, 1)
            if base_q["median_ms"] > 0
            else 0.0
        )
        query_comparison.append(
            {
                "query_id": base_q["query_id"],
                "description": base_q["description"],
                "baseline_median_ms": base_q["median_ms"],
                "baseline_p95_ms": base_q["p95_ms"],
                "indexed_median_ms": idx_q["median_ms"],
                "indexed_p95_ms": idx_q["p95_ms"],
                "median_change_pct": speedup,
            }
        )

    report = {
        "environment": env_info,
        "dataset": {
            "profile": args.profile,
            "seed": args.seed,
            "generation_seconds": gen_seconds,
            "initial_total_rows": sum(d["total_rows"] for d in manifest["datasets"].values()),
            "initial_transactions_rows": manifest["datasets"]["transactions"]["total_rows"],
            "initial_injected_issues": manifest["total_injected_issues"],
            "incremental_total_rows": sum(d["total_rows"] for d in manifest["incremental"]["datasets"].values()),
            "incremental_transactions_rows": manifest["incremental"]["datasets"]["transactions"]["total_rows"],
        },
        "initial_full_pipeline": {
            "run_id": init_run.run_id,
            "status": init_run.status,
            "total_duration_seconds": round(init_run.elapsed_seconds, 3),
            "bronze_load_seconds": round(init_bronze_s, 3),
            "bronze_rows_per_second": init_rows_per_sec,
            "validation_and_silver_quarantine_seconds": round(init_val_s, 3),
            "silver_load_seconds": round(init_run.stage_timings.get("load_valid_silver", 0.0), 3),
            "gold_dbt_build_seconds": round(init_run.stage_timings.get("build_gold", 0.0), 3),
            "dbt_test_seconds": round(init_run.stage_timings.get("run_dbt_tests", 0.0), 3),
            "stage_timings_seconds": {k: round(v, 3) for k, v in init_run.stage_timings.items()},
        },
        "incremental_vs_full_refresh_gold": {
            "incremental_pipeline_seconds": round(inc_run.elapsed_seconds, 3),
            "incremental_dbt_build_seconds": round(inc_run.stage_timings.get("build_gold", 0.0), 3),
            "equivalent_full_refresh_dbt_build_seconds": round(equiv_full.elapsed_seconds, 3),
            "equivalent_full_refresh_dbt_test_seconds": round(equiv_test.elapsed_seconds, 3),
        },
        "query_latencies": query_comparison,
        "storage_mb_by_schema": storage_mb,
        "reconciliation": reconciliation,
    }

    (results_dir / "benchmark_results.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    with (results_dir / "query_latencies.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "query_id",
                "description",
                "baseline_median_ms",
                "baseline_p95_ms",
                "indexed_median_ms",
                "indexed_p95_ms",
                "median_change_pct",
            ],
        )
        writer.writeheader()
        writer.writerows(query_comparison)

    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
