"""Integration tests for Phase 6 FastAPI backend endpoints, FX modes, pagination, and security."""

from decimal import Decimal
import json
from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from backend.app.core.config import BackendSettings, get_backend_settings
from backend.app.main import create_app
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.sources.generator import GenerationConfig, generate_datasets
from orchestration.pipeline_tasks import run_pipeline
from warehouse.dbt_runner import run_dbt


def _reset_and_seed_warehouse(tmp_data_dir: Path) -> str:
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

    small_dir = tmp_data_dir / "small"
    generate_datasets(
        GenerationConfig(profile="small", seed=42, clean=False, include_incremental=True),
        small_dir,
    )
    init_run = run_pipeline(input_dir=small_dir, triggered_by="pytest_api", full_refresh_gold=True)
    assert init_run.status == "PARTIALLY_SUCCEEDED"

    inc_run = run_pipeline(
        input_dir=small_dir / "incremental",
        incremental=True,
        triggered_by="pytest_api",
    )
    assert inc_run.status == "PARTIALLY_SUCCEEDED"
    return inc_run.run_id


@pytest.fixture(scope="module")
def api_context(tmp_path_factory: pytest.TempPathFactory):
    tmp_dir = tmp_path_factory.mktemp("finvault_api_data")
    latest_run_id = _reset_and_seed_warehouse(tmp_dir)

    base_settings = get_backend_settings()
    override_settings = BackendSettings(
        POSTGRES_USER=base_settings.postgres_user,
        POSTGRES_PASSWORD=base_settings.postgres_password,
        POSTGRES_DB=base_settings.postgres_db,
        POSTGRES_HOST=base_settings.postgres_host,
        POSTGRES_PORT=base_settings.postgres_port,
        FINVAULT_DATA_DIR=tmp_dir,
    )
    app = create_app()
    app.dependency_overrides[get_backend_settings] = lambda: override_settings

    with TestClient(app) as client:
        yield client, latest_run_id, tmp_dir


def test_health_and_warehouse_schema(api_context) -> None:
    client, _, _ = api_context

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "database": "connected"}

    schema_resp = client.get("/api/warehouse/schema")
    assert schema_resp.status_code == 200
    schema_data = schema_resp.json()
    assert schema_data["medallion_schemas"] == ["meta", "bronze", "silver", "quarantine", "gold"]
    datasets = {d["dataset_name"]: d for d in schema_data["datasets"]}
    assert set(datasets) == {
        "customers",
        "accounts",
        "transactions",
        "loans",
        "account_snapshots",
        "sec_submissions",
        "sec_companyfacts",
        "fdic_institutions",
        "fdic_financials",
        "cfpb_complaints",
    }
    assert datasets["account_snapshots"]["explorer_supported"] is False
    assert datasets["transactions"]["explorer_supported"] is True
    assert datasets["transactions"]["data_origin"] == "SYNTHETIC_DEMO"
    assert datasets["sec_companyfacts"]["data_origin"] == "REAL_PUBLIC"
    assert datasets["fdic_financials"]["data_origin"] == "REAL_PUBLIC"
    assert datasets["cfpb_complaints"]["data_origin"] == "REAL_PUBLIC"
    assert datasets["transactions"]["row_counts"]["gold"] == datasets["transactions"]["row_counts"]["silver"]
    assert len(schema_data["fx_rates"]) == 6


def test_dashboard_overview_native_vs_estimated_usd_and_unmapped_fx(api_context) -> None:
    client, _, _ = api_context

    # 1. Default Converted Mode (Estimated USD using static FX rates)
    resp = client.get("/api/dashboard/overview")
    assert resp.status_code == 200
    body = resp.json()

    ctx = body["currency_context"]
    assert ctx["reporting_mode"] == "ESTIMATED_USD_STATIC_FX"
    assert ctx["selected_currency"] is None
    assert ctx["fx_rate_version"] == "STATIC_2025_V1"
    assert "not real-time" in ctx["fx_disclaimer"].lower()
    assert ctx["fx_excluded_count"] == 0

    raw_text = json.dumps(body).lower()
    assert '"revenue"' not in raw_text
    assert '"income"' not in raw_text
    assert '"profit"' not in raw_text

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(SUM(estimated_amount_usd) FILTER (WHERE transaction_status = 'COMPLETED'), 0.00),
                    COALESCE(SUM(amount) FILTER (WHERE transaction_status = 'COMPLETED' AND currency = 'EUR'), 0.00),
                    COUNT(*) FILTER (WHERE transaction_status = 'COMPLETED' AND currency = 'SGD')
                FROM gold.fact_transactions;
                """
            )
            expected_usd, expected_eur, sgd_completed_count = cur.fetchone()

    assert Decimal(str(body["kpis"]["completed_transaction_volume"])) == expected_usd
    assert pytest.approx(body["kpis"]["success_rate"] + body["kpis"]["failure_rate"], abs=1e-4) == 1.0
    assert len(body["daily_trend"]) > 0
    assert len(body["category_distribution"]) > 0
    assert len(body["currency_breakdown"]) == 6

    # 2. Native Currency Mode (?currency=EUR)
    eur_resp = client.get("/api/dashboard/overview", params={"currency": "EUR"})
    assert eur_resp.status_code == 200
    eur_body = eur_resp.json()
    assert eur_body["currency_context"]["reporting_mode"] == "NATIVE_CURRENCY"
    assert eur_body["currency_context"]["selected_currency"] == "EUR"
    assert eur_body["currency_context"]["fx_rate_version"] is None
    assert Decimal(str(eur_body["kpis"]["completed_transaction_volume"])) == expected_eur

    # 3. Missing FX rate behavior: removing SGD must increment fx_excluded_count (never assume 1.0)
    if sgd_completed_count > 0:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM gold.fx_rates WHERE currency = 'SGD';")
            conn.commit()
        assert run_dbt(["run", "--full-refresh", "--select", "int_valid_transactions", "fact_transactions", "transaction_summary"]).returncode == 0
        try:
            excl_resp = client.get("/api/dashboard/overview")
            assert excl_resp.status_code == 200
            assert excl_resp.json()["currency_context"]["fx_excluded_count"] == sgd_completed_count

            # Native SGD mode still computes exact native SGD volume!
            sgd_native = client.get("/api/dashboard/overview", params={"currency": "SGD"})
            assert sgd_native.status_code == 200
            assert sgd_native.json()["currency_context"]["reporting_mode"] == "NATIVE_CURRENCY"
            assert Decimal(str(sgd_native.json()["kpis"]["completed_transaction_volume"])) > Decimal("0.00")
        finally:
            assert run_dbt(["seed"]).returncode == 0
            assert run_dbt(["run", "--full-refresh", "--select", "int_valid_transactions", "fact_transactions", "transaction_summary"]).returncode == 0


def test_analytics_endpoints_and_input_validation(api_context) -> None:
    client, _, _ = api_context

    for gran in ("day", "week", "month"):
        r = client.get("/api/analytics/transactions", params={"granularity": gran})
        assert r.status_code == 200
        assert r.json()["granularity"] == gran
        assert len(r.json()["series"]) >= 1

    assert client.get("/api/analytics/customers").status_code == 200
    assert client.get("/api/analytics/payments").status_code == 200
    loans = client.get("/api/analytics/loans")
    assert loans.status_code == 200
    assert loans.json()["total_loans"] > 0

    # Validation checks: invalid currency, inverted date range, excessive page_size, invalid sort
    assert client.get("/api/analytics/transactions", params={"currency": "FAKE"}).status_code == 422
    assert (
        client.get(
            "/api/analytics/transactions",
            params={"date_from": "2026-01-10", "date_to": "2025-01-01"},
        ).status_code
        == 422
    )
    assert client.get("/api/explorer/transactions", params={"page_size": 500}).status_code == 422
    assert client.get("/api/explorer/transactions", params={"sort_by": "amount;DROP TABLE gold.fact_transactions"}).status_code == 422


def test_pipelines_endpoints_logs_and_controlled_trigger(api_context) -> None:
    client, latest_run_id, _ = api_context

    runs_resp = client.get("/api/pipelines")
    assert runs_resp.status_code == 200
    assert len(runs_resp.json()) >= 2

    detail_resp = client.get(f"/api/pipelines/{latest_run_id}")
    assert detail_resp.status_code == 200
    detail = detail_resp.json()
    assert detail["run"]["run_id"] == latest_run_id
    assert len(detail["tasks"]) == 10

    logs_resp = client.get(f"/api/pipelines/{latest_run_id}/logs")
    assert logs_resp.status_code == 200
    assert len(logs_resp.json()["tasks"]) == 10

    assert client.get("/api/pipelines/run_does_not_exist").status_code == 404
    assert (
        client.post("/api/pipelines/arbitrary_shell_dag/run", json={"dataset_profile": "small"}).status_code
        == 404
    )

    # Controlled trigger on pre-generated small dataset (idempotent re-run)
    trig = client.post(
        "/api/pipelines/finvault_batch_pipeline/run",
        json={"dataset_profile": "small", "incremental": False},
    )
    assert trig.status_code == 200
    assert trig.json()["dag_id"] == "finvault_batch_pipeline"
    assert trig.json()["status"] in ("SUCCEEDED", "PARTIALLY_SUCCEEDED")


def test_data_quality_endpoints_and_safe_review_update(api_context) -> None:
    client, _, _ = api_context

    summary_resp = client.get("/api/data-quality/summary")
    assert summary_resp.status_code == 200
    summary = summary_resp.json()
    assert summary["total_rows_rejected"] > 0
    assert 0.0 < summary["quality_score_pct"] <= 100.0

    issues_resp = client.get("/api/data-quality/issues", params={"source_name": "transactions", "page": 1, "page_size": 10})
    assert issues_resp.status_code == 200
    issues_data = issues_resp.json()
    assert len(issues_data["items"]) == 10
    issue_id = issues_data["items"][0]["issue_id"]

    detail_resp = client.get(f"/api/data-quality/issues/{issue_id}")
    assert detail_resp.status_code == 200
    original_raw = detail_resp.json()["raw_record"]
    assert isinstance(original_raw, dict)

    patch_resp = client.patch(
        f"/api/data-quality/issues/{issue_id}",
        json={"review_status": "REVIEWED", "review_note": "Confirmed synthetic test issue"},
    )
    assert patch_resp.status_code == 200
    patched = patch_resp.json()
    assert patched["review_status"] == "REVIEWED"
    assert patched["review_note"] == "Confirmed synthetic test issue"
    # Raw record must remain untouched after review update.
    assert patched["raw_record"] == original_raw


def test_explorer_four_datasets_scd2_history_csv_export_and_no_snapshots_endpoint(api_context) -> None:
    client, _, _ = api_context

    # Strictly 4 Explorer datasets: account_snapshots must NOT be exposed.
    assert client.get("/api/explorer/account_snapshots").status_code == 404

    for endpoint in ("transactions", "customers", "accounts", "loans"):
        resp = client.get(f"/api/explorer/{endpoint}", params={"page": 1, "page_size": 5})
        assert resp.status_code == 200
        assert len(resp.json()["items"]) == 5

    # SQL injection payload in search must remain parameterized and safe
    sqli_resp = client.get("/api/explorer/transactions", params={"search": "' OR 1=1 --"})
    assert sqli_resp.status_code == 200
    assert sqli_resp.json()["pagination"]["total_items"] == 0

    # CSV export
    csv_resp = client.get("/api/explorer/transactions", params={"currency": "USD", "export": "csv"})
    assert csv_resp.status_code == 200
    assert "text/csv" in csv_resp.headers["content-type"]
    assert csv_resp.text.splitlines()[0].startswith("transaction_id,")

    # Find a customer with >1 SCD2 version and inspect /api/explorer/customers/{id}
    hist_resp = client.get("/api/explorer/customers", params={"include_history": True, "page_size": 100})
    assert hist_resp.status_code == 200
    multi_cust = next((c["customer_id"] for c in hist_resp.json()["items"] if c["version_number"] > 1), None)
    assert multi_cust is not None

    cust_detail = client.get(f"/api/explorer/customers/{multi_cust}")
    assert cust_detail.status_code == 200
    detail_json = cust_detail.json()
    assert detail_json["current"]["is_current"] is True
    assert len(detail_json["history"]) >= 2


def test_public_financial_endpoints_overview_explorer_and_origin_labels(api_context) -> None:
    """Verify Stage 6 public financial endpoints (/api/analytics/public-overview, /api/explorer/{sec-filings,fdic-financials,cfpb-complaints})."""
    client, _, _ = api_context

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO silver.sec_companies (
                    cik, entity_name, primary_ticker, primary_exchange, sic, sic_description,
                    is_bank_or_financial, fiscal_year_end, state_of_incorporation,
                    record_hash, batch_id, bronze_row_id
                ) VALUES
                ('0000320193', 'Apple Inc.', 'AAPL', 'Nasdaq', '3571', 'ELECTRONIC COMPUTERS',
                 FALSE, '0928', 'CA', repeat('a', 64), 'b_api_sec', 1)
                ON CONFLICT (cik) DO NOTHING;
                """
            )
            cur.execute(
                """
                INSERT INTO silver.sec_company_facts (
                    fact_id, cik, taxonomy, concept, concept_label, unit, is_instant,
                    start_date, period_start_date_key, end_date, period_days, val_usd,
                    accn, fy, fp, form, filed_date, frame, record_hash, batch_id, bronze_row_id
                ) VALUES
                (md5('api_aapl_rev_orig'), '0000320193', 'us-gaap', 'RevenueFromContractWithCustomerExcludingAssessedTax',
                 'Revenue', 'USD', FALSE, '2023-10-01', '2023-10-01', '2024-09-28', 363, 391035000000.00,
                 '0000320193-24-000106', 2024, 'FY', '10-K', '2024-11-01', 'CY2024', repeat('1', 64), 'b_api_sec', 1),
                (md5('api_aapl_rev_restated'), '0000320193', 'us-gaap', 'RevenueFromContractWithCustomerExcludingAssessedTax',
                 'Revenue', 'USD', FALSE, '2023-10-01', '2023-10-01', '2024-09-28', 363, 392500000000.00,
                 '0000320193-25-000012', 2024, 'FY', '10-K/A', '2025-01-15', 'CY2024', repeat('2', 64), 'b_api_sec', 2)
                ON CONFLICT DO NOTHING;
                """
            )
            cur.execute(
                """
                INSERT INTO silver.fdic_institutions (
                    cert, fed_rssd, institution_name, city, state_code, state_name,
                    is_active, bank_class, primary_regulator, record_hash, batch_id, bronze_row_id
                ) VALUES
                (628, 852218, 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', 'Ohio',
                 TRUE, 'N', 'OCC', repeat('c', 64), 'b_api_fdic', 1)
                ON CONFLICT (cert) DO NOTHING;
                """
            )
            cur.execute(
                """
                INSERT INTO silver.fdic_financials (
                    cert, rssdid, repdte, risdate, institution_name, city, state_code, is_active, bank_class,
                    asset_thousands, liab_thousands, eq_thousands, eqtot_thousands, dep_thousands,
                    netinc_ytd_thousands, roa_pct, cet1_ratio_pct, record_hash, batch_id, bronze_row_id
                ) VALUES
                (628, 852218, '2024-03-31', '2024-03-31', 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', TRUE, 'N',
                 3400000000, 3090000000, 309500000, 310000000, 2400000000,
                 10000, 1.25, 15.10, repeat('d', 64), 'b_api_fdic', 1),
                (628, 852218, '2024-12-31', '2024-12-31', 'JPMorgan Chase Bank, National Association', 'Columbus', 'OH', TRUE, 'N',
                 3500000000, 3180000000, 319500000, 320000000, 2450000000,
                 60000, 1.35, 15.50, repeat('e', 64), 'b_api_fdic', 2)
                ON CONFLICT (cert, repdte) DO NOTHING;
                """
            )
            cur.execute(
                """
                INSERT INTO silver.cfpb_complaints (
                    complaint_id, date_received, received_date, date_sent_to_company,
                    product, sub_product, issue, sub_issue, company, state, zip_code,
                    company_response, timely, is_timely, record_hash, batch_id, bronze_row_id
                ) VALUES
                ('CFPB-API-OPAQUE-1', '2025-05-10T14:00:00Z', '2025-05-10', '2025-05-11T14:00:00Z',
                 'Credit card', 'General-purpose credit card', 'Billing disputes', NULL,
                 'JPMORGAN CHASE & CO.', 'NY', '100XX', 'Closed with monetary relief', 'Yes', TRUE,
                 repeat('7', 64), 'b_api_cfpb', 1)
                ON CONFLICT (complaint_id) DO NOTHING;
                """
            )
        conn.commit()

    assert run_dbt(["run", "--full-refresh", "--select", "tag:public_data"]).returncode == 0

    # 1. Dashboard overview includes sources_status with REAL_PUBLIC and SYNTHETIC_DEMO without polluting overview JSON with revenue/income/profit
    ov = client.get("/api/dashboard/overview")
    assert ov.status_code == 200
    ov_body = ov.json()
    assert len(ov_body["sources_status"]) == 10
    origins = {s["source_name"]: s["data_origin"] for s in ov_body["sources_status"]}
    assert origins["transactions"] == "SYNTHETIC_DEMO"
    assert origins["sec_companyfacts"] == "REAL_PUBLIC"
    assert origins["fdic_financials"] == "REAL_PUBLIC"
    assert origins["cfpb_complaints"] == "REAL_PUBLIC"
    raw_ov = json.dumps(ov_body).lower()
    assert '"revenue"' not in raw_ov
    assert '"income"' not in raw_ov
    assert '"profit"' not in raw_ov

    # 2. Dedicated /api/analytics/public-overview returns SEC, FDIC, and CFPB summaries
    pub_ov = client.get("/api/analytics/public-overview")
    assert pub_ov.status_code == 200
    pub_data = pub_ov.json()
    assert pub_data["data_origin"] == "REAL_PUBLIC"
    assert pub_data["sec_companies_count"] >= 1
    assert pub_data["sec_observations_count"] == 2
    assert pub_data["sec_canonical_facts_count"] == 1
    assert pub_data["fdic_financials_count"] == 2
    assert pub_data["cfpb_complaints_count"] == 1
    assert Decimal(str(pub_data["sec_latest_annual_filings"][0]["revenue_usd"])) == Decimal("392500000000.00")

    # 3. Public Explorer endpoints: SEC canonical vs observations, FDIC $000s vs $, CFPB complaints
    sec_canon = client.get("/api/explorer/sec-filings", params={"view_mode": "canonical"})
    assert sec_canon.status_code == 200
    assert sec_canon.json()["pagination"]["total_items"] == 1
    assert sec_canon.json()["items"][0]["form"] == "10-K/A"

    sec_obs = client.get("/api/explorer/sec-filings", params={"view_mode": "observations"})
    assert sec_obs.status_code == 200
    assert sec_obs.json()["pagination"]["total_items"] == 2

    fdic_exp = client.get("/api/explorer/fdic-financials")
    assert fdic_exp.status_code == 200
    fdic_items = fdic_exp.json()["items"]
    assert len(fdic_items) == 2
    # Latest row is 2024-12-31 (Q4 with Q3 missing -> netinc_qtr_thousands is None)
    assert fdic_items[0]["repdte"] == "2024-12-31"
    assert fdic_items[0]["netinc_qtr_thousands"] is None
    assert fdic_items[0]["eq_thousands"] == 319500000
    assert fdic_items[0]["eqtot_thousands"] == 320000000
    # Prior row is 2024-03-31 (Q1 -> netinc_qtr_thousands == 10000)
    assert fdic_items[1]["repdte"] == "2024-03-31"
    assert fdic_items[1]["netinc_qtr_thousands"] == 10000

    cfpb_exp = client.get("/api/explorer/cfpb-complaints")
    assert cfpb_exp.status_code == 200
    assert cfpb_exp.json()["items"][0]["complaint_id"] == "CFPB-API-OPAQUE-1"
    assert cfpb_exp.json()["items"][0]["data_origin"] == "REAL_PUBLIC"

