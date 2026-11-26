"""Apache Airflow DAG definitions for FinVault public financial data pipelines (SEC EDGAR, FDIC, CFPB)."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from ingestion.adapters import DOMAIN_SPECS, get_domain_adapter
from ingestion.config import get_settings
from orchestration.dags.finvault_pipeline import DAG, DEFAULT_ARGS, PythonOperator
from orchestration.pipeline_tasks import (
    PUBLIC_TASK_CALLABLES,
    PublicPipelineContext,
)


def _build_public_airflow_context(domain: str, **airflow_ctx: Any) -> PublicPipelineContext:
    conf = (airflow_ctx.get("dag_run").conf if airflow_ctx.get("dag_run") else None) or {}
    spec = DOMAIN_SPECS[domain]
    return PublicPipelineContext(
        run_id=airflow_ctx.get("run_id", f"airflow_{domain}_manual"),
        domain=domain,
        dag_id=spec["dag_id"],
        dbt_tag=spec["dbt_tag"],
        sources=tuple(spec["sources"]),
        adapter=get_domain_adapter(domain),
        incremental=bool(conf.get("incremental", True)),
        force=bool(conf.get("force", False)),
        full_refresh_gold=bool(conf.get("full_refresh_gold", False)),
        triggered_by="airflow",
        options=dict(conf.get("options", {})),
        settings=get_settings(),
    )


def _make_public_airflow_callable(domain: str, task_id: str):
    task_fn = PUBLIC_TASK_CALLABLES[task_id]

    def _runner(**airflow_ctx: Any) -> str:
        ctx = _build_public_airflow_context(domain, **airflow_ctx)
        return task_fn(ctx)

    return _runner


def _create_public_domain_dag(domain: str, description: str, schedule: str | None) -> DAG:
    spec = DOMAIN_SPECS[domain]
    dag_id = spec["dag_id"]
    default_args = {
        **DEFAULT_ARGS,
        "retry_delay": timedelta(seconds=30),
    }
    with DAG(
        dag_id=dag_id,
        description=description,
        default_args=default_args,
        start_date=datetime(2025, 1, 1),
        schedule=schedule,
        catchup=False,
        max_active_runs=1,
        tags=["finvault", "public_data", "real_public", domain],
    ) as domain_dag:
        check_source_availability = PythonOperator(
            task_id="check_source_availability",
            python_callable=_make_public_airflow_callable(domain, "check_source_availability"),
        )
        register_batch = PythonOperator(
            task_id="register_batch",
            python_callable=_make_public_airflow_callable(domain, "register_batch"),
        )
        ingest_to_bronze = PythonOperator(
            task_id="ingest_to_bronze",
            python_callable=_make_public_airflow_callable(domain, "ingest_to_bronze"),
        )
        validate_and_profile = PythonOperator(
            task_id="validate_and_profile",
            python_callable=_make_public_airflow_callable(domain, "validate_and_profile"),
        )
        load_valid_silver = PythonOperator(
            task_id="load_valid_silver",
            python_callable=_make_public_airflow_callable(domain, "load_valid_silver"),
        )
        write_quarantine = PythonOperator(
            task_id="write_quarantine",
            python_callable=_make_public_airflow_callable(domain, "write_quarantine"),
        )
        build_gold = PythonOperator(
            task_id="build_gold",
            python_callable=_make_public_airflow_callable(domain, "build_gold"),
        )
        run_dbt_tests = PythonOperator(
            task_id="run_dbt_tests",
            python_callable=_make_public_airflow_callable(domain, "run_dbt_tests"),
        )
        calculate_quality_metrics = PythonOperator(
            task_id="calculate_quality_metrics",
            python_callable=_make_public_airflow_callable(domain, "calculate_quality_metrics"),
        )
        finalize_batch = PythonOperator(
            task_id="finalize_batch",
            python_callable=_make_public_airflow_callable(domain, "finalize_batch"),
        )

        (
            check_source_availability
            >> register_batch
            >> ingest_to_bronze
            >> validate_and_profile
            >> [load_valid_silver, write_quarantine]
            >> build_gold
            >> run_dbt_tests
            >> calculate_quality_metrics
            >> finalize_batch
        )
    return domain_dag


sec_edgar_dag = _create_public_domain_dag(
    domain="sec_edgar",
    description="SEC EDGAR XBRL company submissions and financial facts pipeline (REAL_PUBLIC).",
    schedule="@daily",
)

fdic_dag = _create_public_domain_dag(
    domain="fdic",
    description="FDIC BankFind insured institutions and quarterly Call Report financials pipeline (REAL_PUBLIC).",
    schedule="@weekly",
)

cfpb_dag = _create_public_domain_dag(
    domain="cfpb",
    description="CFPB Consumer Complaint Database incremental search_after pipeline (REAL_PUBLIC).",
    schedule="@daily",
)

PUBLIC_DAGS: dict[str, DAG] = {
    "sec_edgar": sec_edgar_dag,
    "fdic": fdic_dag,
    "cfpb": cfpb_dag,
}
