"""Apache Airflow DAG definition for FinVault end-to-end batch processing."""

from __future__ import annotations

from datetime import datetime, timedelta
import os
from pathlib import Path

from ingestion.config import PROJECT_ROOT
from orchestration.pipeline_tasks import (
    DAG_ID,
    PipelineContext,
    task_build_gold,
    task_calculate_quality_metrics,
    task_check_source_availability,
    task_finalize_batch,
    task_ingest_to_bronze,
    task_load_valid_silver,
    task_register_batch,
    task_run_dbt_tests,
    task_validate_and_profile,
    task_write_quarantine,
)

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    AIRFLOW_AVAILABLE = True
except ImportError:  # Fallback model for cross-platform DAG validation when Airflow is not installed locally.
    AIRFLOW_AVAILABLE = False

    class DAG:  # type: ignore[no-redef]
        def __init__(self, dag_id: str, **kwargs) -> None:
            self.dag_id = dag_id
            self.default_args = kwargs.get("default_args", {})
            self.schedule = kwargs.get("schedule") or kwargs.get("schedule_interval")
            self.tasks: list[PythonOperator] = []
            self.task_dict: dict[str, PythonOperator] = {}

        def __enter__(self) -> DAG:
            _ACTIVE_DAG_STACK.append(self)
            return self

        def __exit__(self, exc_type, exc_val, exc_tb) -> None:
            _ACTIVE_DAG_STACK.pop()

    _ACTIVE_DAG_STACK: list[DAG] = []

    class PythonOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, python_callable, dag: DAG | None = None, **kwargs) -> None:
            self.task_id = task_id
            self.python_callable = python_callable
            self.upstream_task_ids: set[str] = set()
            self.downstream_task_ids: set[str] = set()
            target_dag = dag or (_ACTIVE_DAG_STACK[-1] if _ACTIVE_DAG_STACK else None)
            if target_dag is not None:
                target_dag.tasks.append(self)
                target_dag.task_dict[task_id] = self

        def set_downstream(self, other) -> None:
            targets = other if isinstance(other, (list, tuple)) else [other]
            for item in targets:
                self.downstream_task_ids.add(item.task_id)
                item.upstream_task_ids.add(self.task_id)

        def __rshift__(self, other):
            self.set_downstream(other)
            return other

        def __rrshift__(self, other):
            sources = other if isinstance(other, (list, tuple)) else [other]
            for src in sources:
                src.set_downstream(self)
            return self


DEFAULT_ARGS = {
    "owner": "finvault",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


def _build_airflow_context(**airflow_ctx) -> PipelineContext:
    conf = (airflow_ctx.get("dag_run").conf if airflow_ctx.get("dag_run") else None) or {}
    default_dir = Path(os.environ.get("FINVAULT_DATA_DIR", str(PROJECT_ROOT / "data" / "generated"))) / "dev"
    input_dir = Path(conf.get("input_dir", str(default_dir)))
    return PipelineContext(
        run_id=airflow_ctx.get("run_id", "airflow_manual"),
        input_dir=input_dir,
        incremental=bool(conf.get("incremental", False)),
        full_refresh_gold=bool(conf.get("full_refresh_gold", False)),
        triggered_by="airflow",
    )


def _make_airflow_callable(task_fn):
    def _runner(**airflow_ctx) -> str:
        ctx = _build_airflow_context(**airflow_ctx)
        return task_fn(ctx)

    return _runner


with DAG(
    dag_id=DAG_ID,
    description="End-to-end FinVault batch warehouse DAG (Bronze -> Silver/Quarantine -> dbt Gold -> Quality).",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["finvault", "warehouse", "medallion"],
) as dag:
    check_source_availability = PythonOperator(
        task_id="check_source_availability",
        python_callable=_make_airflow_callable(task_check_source_availability),
    )
    register_batch = PythonOperator(
        task_id="register_batch",
        python_callable=_make_airflow_callable(task_register_batch),
    )
    ingest_to_bronze = PythonOperator(
        task_id="ingest_to_bronze",
        python_callable=_make_airflow_callable(task_ingest_to_bronze),
    )
    validate_and_profile = PythonOperator(
        task_id="validate_and_profile",
        python_callable=_make_airflow_callable(task_validate_and_profile),
    )
    load_valid_silver = PythonOperator(
        task_id="load_valid_silver",
        python_callable=_make_airflow_callable(task_load_valid_silver),
    )
    write_quarantine = PythonOperator(
        task_id="write_quarantine",
        python_callable=_make_airflow_callable(task_write_quarantine),
    )
    build_gold = PythonOperator(
        task_id="build_gold",
        python_callable=_make_airflow_callable(task_build_gold),
    )
    run_dbt_tests = PythonOperator(
        task_id="run_dbt_tests",
        python_callable=_make_airflow_callable(task_run_dbt_tests),
    )
    calculate_quality_metrics = PythonOperator(
        task_id="calculate_quality_metrics",
        python_callable=_make_airflow_callable(task_calculate_quality_metrics),
    )
    finalize_batch = PythonOperator(
        task_id="finalize_batch",
        python_callable=_make_airflow_callable(task_finalize_batch),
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
