"""PostgreSQL connection helpers and schema verification utilities."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psycopg

from ingestion.config import PROJECT_ROOT, Settings, get_settings

MEDALLION_SCHEMAS: tuple[str, ...] = (
    "meta",
    "bronze",
    "silver",
    "quarantine",
    "gold",
)

INIT_SQL_DIR: Path = PROJECT_ROOT / "warehouse" / "sql" / "init"
INIT_SCHEMAS_SQL_PATH: Path = INIT_SQL_DIR / "001_init_schemas.sql"


@contextmanager
def get_connection(
    settings: Settings | None = None,
    autocommit: bool = False,
) -> Iterator[psycopg.Connection]:
    """Yield an open psycopg connection to the configured PostgreSQL database."""
    cfg = settings or get_settings()
    with psycopg.connect(cfg.postgres_conninfo, autocommit=autocommit) as conn:
        yield conn


def check_connection(settings: Settings | None = None) -> bool:
    """Return True if PostgreSQL accepts a connection and executes a trivial query."""
    with get_connection(settings=settings) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            row = cur.fetchone()
            return bool(row and row[0] == 1)


def list_warehouse_schemas(settings: Settings | None = None) -> list[str]:
    """Return the FinVault medallion schemas currently present in PostgreSQL."""
    with get_connection(settings=settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name = ANY(%s)
                ORDER BY schema_name;
                """,
                (list(MEDALLION_SCHEMAS),),
            )
            return [row[0] for row in cur.fetchall()]


def ensure_warehouse_schemas(settings: Settings | None = None) -> list[str]:
    """Idempotently execute warehouse schema initialization SQL and return present schemas."""
    sql_text = INIT_SCHEMAS_SQL_PATH.read_text(encoding="utf-8")
    with get_connection(settings=settings) as conn:
        with conn.cursor() as cur:
            cur.execute(sql_text)
        conn.commit()
    return list_warehouse_schemas(settings=settings)


def ensure_warehouse_ddl(settings: Settings | None = None) -> list[str]:
    """Idempotently execute all ordered warehouse SQL DDL scripts under warehouse/sql/init."""
    sql_files = sorted(INIT_SQL_DIR.glob("*.sql"))
    with get_connection(settings=settings) as conn:
        with conn.cursor() as cur:
            for sql_file in sql_files:
                cur.execute(sql_file.read_text(encoding="utf-8"))
        conn.commit()
    return [f.name for f in sql_files]
