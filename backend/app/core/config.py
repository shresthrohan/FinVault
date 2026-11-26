"""Backend configuration loaded from environment / .env."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent


class BackendSettings(BaseSettings):
    """Runtime settings for the FinVault FastAPI service."""

    postgres_user: str = Field(default="finvault", alias="POSTGRES_USER")
    postgres_password: str = Field(default="", alias="POSTGRES_PASSWORD")
    postgres_db: str = Field(default="finvault", alias="POSTGRES_DB")
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5433, alias="POSTGRES_PORT")
    finvault_data_dir: Path = Field(
        default=PROJECT_ROOT / "data" / "generated",
        alias="FINVAULT_DATA_DIR",
    )
    cors_origins: str = Field(
        default="http://localhost:5173,http://127.0.0.1:5173",
        alias="FINVAULT_CORS_ORIGINS",
    )
    db_pool_min_size: int = Field(default=1, alias="DB_POOL_MIN_SIZE")
    db_pool_max_size: int = Field(default=10, alias="DB_POOL_MAX_SIZE")
    statement_timeout_ms: int = Field(default=15000, alias="DB_STATEMENT_TIMEOUT_MS")

    sec_user_agent: str = Field(
        default="FinVaultWarehouse/1.0 (finvault-opensource@example.org)",
        alias="FINVAULT_SEC_USER_AGENT",
    )
    sec_ciks: str = Field(
        default="0000320193,0000789019,0001018724,0000019617,0000070858,0000886982,0000731766,0001403161",
        alias="FINVAULT_SEC_CIKS",
    )
    fdic_start_repdte: str = Field(
        default="20230331",
        alias="FINVAULT_FDIC_START_REPDTE",
    )
    cfpb_max_records: int = Field(
        default=2000,
        alias="FINVAULT_CFPB_MAX_RECORDS",
    )
    cfpb_initial_days: int = Field(
        default=30,
        alias="FINVAULT_CFPB_INITIAL_DAYS",
    )
    http_timeout_seconds: float = Field(
        default=30.0,
        alias="FINVAULT_HTTP_TIMEOUT_SECONDS",
    )

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    @property
    def postgres_conninfo(self) -> str:
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password} "
            f"options='-c statement_timeout={self.statement_timeout_ms}'"
        )

    @property
    def cors_origin_list(self) -> list[str]:
        return [item.strip() for item in self.cors_origins.split(",") if item.strip()]

    @property
    def sec_cik_list(self) -> list[str]:
        return [item.strip().zfill(10) for item in self.sec_ciks.split(",") if item.strip()]


@lru_cache(maxsize=1)
def get_backend_settings() -> BackendSettings:
    return BackendSettings()
