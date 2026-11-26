"""FastAPI entrypoint for FinVault Warehouse & Business Intelligence API."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from backend.app.api.routes import (
    analytics,
    data_quality,
    dashboard,
    explorer,
    health,
    pipelines,
    warehouse,
)
from backend.app.core.config import get_backend_settings
from backend.app.core.logging import configure_logging
from backend.app.db.pool import create_pool
from ingestion.db import ensure_warehouse_ddl

logger = configure_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_backend_settings()
    ensure_warehouse_ddl()
    pool = create_pool(settings)
    app.state.db_pool = pool
    logger.info("FinVault API started (PostgreSQL pool opened)")
    try:
        yield
    finally:
        pool.close()
        logger.info("FinVault API shutdown (PostgreSQL pool closed)")


def create_app() -> FastAPI:
    settings = get_backend_settings()
    app = FastAPI(
        title="FinVault Financial Data Warehouse API",
        version="1.0.0",
        description="Operational and analytical REST API over PostgreSQL Bronze/Silver/Gold layers.",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PATCH"],
        allow_headers=["*"],
    )

    @app.exception_handler(ValueError)
    async def value_error_handler(_request: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content={"detail": str(exc), "error_code": "BAD_REQUEST"},
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(_request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled API exception: %s", exc)
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error.", "error_code": "INTERNAL_ERROR"},
        )

    app.include_router(health.router)
    app.include_router(dashboard.router)
    app.include_router(analytics.router)
    app.include_router(pipelines.router)
    app.include_router(data_quality.router)
    app.include_router(explorer.router)
    app.include_router(warehouse.router)

    return app


app = create_app()
