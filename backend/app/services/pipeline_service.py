"""Controlled pipeline trigger service enforcing strict allowlisted DAG and profile inputs."""

from __future__ import annotations

from fastapi import HTTPException

from backend.app.core.config import BackendSettings
from backend.app.schemas.pipelines import PipelineRunTriggerRequest
from ingestion.config import Settings
from orchestration.pipeline_tasks import (
    DAG_ID,
    PipelineRunSummary,
    run_pipeline,
    run_public_pipeline,
)

ALLOWED_PROFILES = ("small", "dev", "benchmark")
PUBLIC_DAG_TO_DOMAIN: dict[str, str] = {
    "finvault_sec_edgar_pipeline": "sec_edgar",
    "finvault_fdic_pipeline": "fdic",
    "finvault_cfpb_pipeline": "cfpb",
}


def trigger_controlled_pipeline(
    pipeline_id: str,
    payload: PipelineRunTriggerRequest,
    backend_settings: BackendSettings,
) -> PipelineRunSummary:
    """Validate pipeline ID against allowlist and execute either synthetic batch or public API pipeline."""
    ingestion_settings = Settings(
        POSTGRES_USER=backend_settings.postgres_user,
        POSTGRES_PASSWORD=backend_settings.postgres_password,
        POSTGRES_DB=backend_settings.postgres_db,
        POSTGRES_HOST=backend_settings.postgres_host,
        POSTGRES_PORT=backend_settings.postgres_port,
        FINVAULT_DATA_DIR=backend_settings.finvault_data_dir,
        FINVAULT_SEC_USER_AGENT=backend_settings.sec_user_agent,
        FINVAULT_SEC_CIKS=backend_settings.sec_ciks,
        FINVAULT_FDIC_START_REPDTE=backend_settings.fdic_start_repdte,
        FINVAULT_CFPB_INITIAL_DAYS=backend_settings.cfpb_initial_days,
        FINVAULT_CFPB_MAX_RECORDS=backend_settings.cfpb_max_records,
        FINVAULT_HTTP_TIMEOUT_SECONDS=backend_settings.http_timeout_seconds,
    )

    if pipeline_id in PUBLIC_DAG_TO_DOMAIN:
        domain = PUBLIC_DAG_TO_DOMAIN[pipeline_id]
        return run_public_pipeline(
            domain=domain,
            incremental=payload.incremental,
            full_refresh_gold=payload.full_refresh_gold,
            force=payload.force,
            triggered_by="api",
            settings=ingestion_settings,
            **(payload.options or {}),
        )

    if pipeline_id != DAG_ID:
        allowed = [DAG_ID, *PUBLIC_DAG_TO_DOMAIN.keys()]
        raise HTTPException(
            status_code=404,
            detail=f"Unknown pipeline '{pipeline_id}'. Allowed pipelines: {', '.join(allowed)}.",
        )

    if payload.dataset_profile not in ALLOWED_PROFILES:
        raise HTTPException(status_code=422, detail="Unsupported dataset_profile.")

    base_dir = backend_settings.finvault_data_dir / payload.dataset_profile
    target_dir = base_dir / "incremental" if payload.incremental else base_dir
    if not target_dir.exists() or not target_dir.is_dir():
        raise HTTPException(
            status_code=400,
            detail=(
                f"Dataset directory for profile '{payload.dataset_profile}' "
                f"(incremental={payload.incremental}) does not exist. Generate data first."
            ),
        )

    return run_pipeline(
        input_dir=target_dir,
        incremental=payload.incremental,
        full_refresh_gold=payload.full_refresh_gold,
        force=payload.force,
        triggered_by="api",
        settings=ingestion_settings,
    )
