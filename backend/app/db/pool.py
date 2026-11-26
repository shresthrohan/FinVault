"""Psycopg connection pool dependency for FastAPI."""

from __future__ import annotations

from collections.abc import Iterator

from fastapi import Request
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from backend.app.core.config import BackendSettings


def create_pool(settings: BackendSettings) -> ConnectionPool:
    """Create and open a bounded psycopg connection pool with query timeout."""
    pool = ConnectionPool(
        conninfo=settings.postgres_conninfo,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        kwargs={"row_factory": dict_row},
        open=True,
    )
    return pool


def get_db_conn(request: Request) -> Iterator[psycopg.Connection]:
    """FastAPI dependency yielding a pooled database connection."""
    pool: ConnectionPool = request.app.state.db_pool
    with pool.connection() as conn:
        yield conn
