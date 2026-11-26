"""Integration tests for Phase 5 pipeline orchestration, Airflow DAG topology, retries, and failures."""

from pathlib import Path

from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.sources.generator import GenerationConfig, generate_datasets
from orchestration.dags.finvault_pipeline import dag
from orchestration.dags.finvault_public_pipelines import PUBLIC_DAGS
from orchestration.pipeline_tasks import (
    PIPELINE_TASK_ORDER,
    PipelineContext,
    PublicPipelineContext,
    run_pipeline,
    run_public_pipeline,
)


def _reset_warehouse() -> None:
    ensure_warehouse_ddl()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    silver.cfpb_complaints,
                    silver.fdic_financials,
                    silver.fdic_institutions,
                    silver.sec_company_facts,
                    silver.sec_companies,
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
        conn.commit()


def test_airflow_dag_structure_and_dependencies() -> None:
    assert dag.dag_id == "finvault_batch_pipeline"
    assert dag.default_args["retries"] >= 2
    assert set(dag.task_dict) == set(PIPELINE_TASK_ORDER)

    assert dag.task_dict["validate_and_profile"].downstream_task_ids == {
        "load_valid_silver",
        "write_quarantine",
    }
    assert dag.task_dict["load_valid_silver"].downstream_task_ids == {"build_gold"}
    assert dag.task_dict["write_quarantine"].downstream_task_ids == {"build_gold"}
    assert dag.task_dict["build_gold"].downstream_task_ids == {"run_dbt_tests"}
    assert dag.task_dict["run_dbt_tests"].downstream_task_ids == {"calculate_quality_metrics"}
    assert dag.task_dict["calculate_quality_metrics"].downstream_task_ids == {"finalize_batch"}


def test_end_to_end_pipeline_partial_success_idempotent_rerun_and_logs(tmp_path: Path) -> None:
    _reset_warehouse()
    data_dir = tmp_path / "small_dirty"
    generate_datasets(GenerationConfig(profile="small", seed=42, clean=False), data_dir)

    summary = run_pipeline(input_dir=data_dir, triggered_by="pytest", full_refresh_gold=True)
    assert summary.status == "PARTIALLY_SUCCEEDED"
    assert summary.rows_received > 0
    assert summary.rows_rejected > 0
    assert summary.rows_accepted + summary.rows_rejected == summary.rows_received

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, rows_received, rows_accepted, rows_rejected FROM meta.pipeline_runs WHERE run_id = %s;",
                (summary.run_id,),
            )
            run_row = cur.fetchone()
            assert run_row[0] == "PARTIALLY_SUCCEEDED"

            cur.execute(
                "SELECT task_id, status FROM meta.pipeline_task_runs WHERE run_id = %s ORDER BY task_run_id;",
                (summary.run_id,),
            )
            task_rows = cur.fetchall()
            assert [r[0] for r in task_rows] == list(PIPELINE_TASK_ORDER)
            assert all(r[1] == "SUCCEEDED" for r in task_rows)

            cur.execute("SELECT COUNT(*) FROM meta.source_watermarks;")
            assert cur.fetchone()[0] == 2  # customers & transactions watermarks committed

            cur.execute("SELECT COUNT(*) FROM gold.fact_transactions;")
            gold_txn_count = cur.fetchone()[0]
            assert gold_txn_count > 0

    # Re-running the exact same input must be idempotent and produce zero duplicate rows.
    rerun = run_pipeline(input_dir=data_dir, triggered_by="pytest")
    assert rerun.status == "SUCCEEDED"  # 0 new rejected rows since batches were duplicate-skipped
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold.fact_transactions;")
            assert cur.fetchone()[0] == gold_txn_count


def test_pipeline_retries_transient_failure_and_fails_on_dbt_test_error(tmp_path: Path) -> None:
    _reset_warehouse()
    data_dir = tmp_path / "small_clean"
    generate_datasets(GenerationConfig(profile="small", seed=42, clean=True), data_dir)

    # 1. Transient failure in ingest_to_bronze succeeds on retry #2
    attempts = {"count": 0}
    from orchestration.pipeline_tasks import task_ingest_to_bronze

    def flaky_bronze(ctx: PipelineContext) -> str:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise ConnectionError("Transient DB blip")
        return task_ingest_to_bronze(ctx)

    recovered = run_pipeline(
        input_dir=data_dir,
        triggered_by="pytest",
        max_retries=2,
        full_refresh_gold=True,
        task_overrides={"ingest_to_bronze": flaky_bronze},
    )
    assert recovered.status == "SUCCEEDED"
    assert attempts["count"] == 2

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT attempt, status
                FROM meta.pipeline_task_runs
                WHERE run_id = %s AND task_id = 'ingest_to_bronze'
                ORDER BY attempt ASC;
                """,
                (recovered.run_id,),
            )
            assert cur.fetchall() == [(1, "FAILED"), (2, "SUCCEEDED")]

    # 2. Critical dbt test failure fails the overall pipeline & does NOT advance watermark
    _reset_warehouse()

    def failing_dbt_tests(ctx: PipelineContext) -> str:
        raise RuntimeError("Critical dbt test failure: assert_single_current_customer_scd2 failed")

    failed_run = run_pipeline(
        input_dir=data_dir,
        triggered_by="pytest",
        max_retries=0,
        full_refresh_gold=True,
        task_overrides={"run_dbt_tests": failing_dbt_tests},
    )
    assert failed_run.status == "FAILED"
    assert "Critical dbt test failure" in (failed_run.error_summary or "")

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM meta.source_watermarks;")
            assert cur.fetchone()[0] == 0
            cur.execute(
                "SELECT status FROM meta.pipeline_task_runs WHERE run_id = %s AND task_id = 'run_dbt_tests';",
                (failed_run.run_id,),
            )
            assert cur.fetchone()[0] == "FAILED"


def test_public_domain_dags_and_run_public_pipeline_watermark_safety() -> None:
    """Verify public Airflow DAGs and that run_public_pipeline commits watermarks ONLY after dbt tests pass."""
    for domain, pub_dag in PUBLIC_DAGS.items():
        assert pub_dag.dag_id == f"finvault_{domain}_pipeline"
        assert set(pub_dag.task_dict) == set(PIPELINE_TASK_ORDER)

    _reset_warehouse()
    import httpx
    from ingestion.clients.cfpb import CfpbApiClient
    from ingestion.http_client import ResilientHttpClient

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "took": 2,
                "timed_out": False,
                "hits": {
                    "total": {"value": 1, "relation": "eq"},
                    "hits": [
                        {
                            "_id": "CMP-ORCH-01",
                            "_source": {
                                "complaint_id": "CMP-ORCH-01",
                                "date_received": "2026-11-20T10:00:00.000Z",
                                "product": "Credit card",
                                "issue": "Billing disputes",
                                "company": "JPMORGAN CHASE & CO.",
                                "timely": "Yes",
                            },
                            "sort": [1795168800000, "CMP-ORCH-01"],
                        }
                    ],
                },
            },
        )

    mock_http = ResilientHttpClient(
        transport=httpx.MockTransport(_mock_handler),
        min_interval_seconds=0.0,
        sleep_fn=lambda _: None,
    )
    mock_client = CfpbApiClient(http_client=mock_http)

    # 1. If run_dbt_tests fails, watermark and source_registry must NOT advance
    def _failing_public_dbt_test(ctx: PublicPipelineContext) -> str:
        raise RuntimeError("Simulated public dbt test failure")

    failed_pub = run_public_pipeline(
        "cfpb",
        client=mock_client,
        max_retries=0,
        task_overrides={"run_dbt_tests": _failing_public_dbt_test},
    )
    assert failed_pub.status == "FAILED"
    assert failed_pub.data_origin == "REAL_PUBLIC"
    assert failed_pub.rows_inserted == 1

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM meta.source_watermarks WHERE source_name = 'cfpb_complaints';")
            assert cur.fetchone()[0] == 0
            cur.execute(
                "SELECT last_successful_batch_id FROM meta.source_registry WHERE source_name = 'cfpb_complaints';"
            )
            assert cur.fetchone()[0] is None

    # 2. Full successful run commits watermark and updates source_registry after dbt tests pass
    #    (Silver row already exists with identical record_hash, so rows_unchanged == 1)
    ok_pub = run_public_pipeline(
        "cfpb",
        client=mock_client,
        force=True,
        full_refresh_gold=True,
    )
    assert ok_pub.status == "SUCCEEDED"
    assert ok_pub.rows_accepted == 1
    assert ok_pub.rows_unchanged == 1

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT watermark_cursor FROM meta.source_watermarks WHERE source_name = 'cfpb_complaints';")
            assert cur.fetchone()[0] == "1795168800000_CMP-ORCH-01"
            cur.execute(
                "SELECT last_successful_batch_id IS NOT NULL FROM meta.source_registry WHERE source_name = 'cfpb_complaints';"
            )
            assert cur.fetchone()[0] is True
            cur.execute("SELECT COUNT(*) FROM gold.fact_cfpb_complaints WHERE complaint_id = 'CMP-ORCH-01';")
            assert cur.fetchone()[0] == 1

