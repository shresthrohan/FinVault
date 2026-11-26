"""Configuration management for FinVault ingestion and database utilities."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    """Application and warehouse database settings loaded from environment / .env."""

    postgres_user: str = Field(default="finvault", alias="POSTGRES_USER")
    postgres_password: str = Field(default="", alias="POSTGRES_PASSWORD")
    postgres_db: str = Field(default="finvault", alias="POSTGRES_DB")
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5433, alias="POSTGRES_PORT")

    finvault_data_dir: Path = Field(
        default=PROJECT_ROOT / "data" / "generated",
        alias="FINVAULT_DATA_DIR",
    )
    finvault_default_seed: int = Field(default=42, alias="FINVAULT_DEFAULT_SEED")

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
        """Build keyword connection string for psycopg without embedding secrets in logs."""
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @property
    def sec_cik_list(self) -> list[str]:
        """Return normalized 10-digit zero-padded SEC CIK strings."""
        return [item.strip().zfill(10) for item in self.sec_ciks.split(",") if item.strip()]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached settings instance."""
    return Settings()
