"""Subprocess runner for FinVault dbt Core commands."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from ingestion.config import PROJECT_ROOT, Settings, get_settings

DBT_PROJECT_DIR: Path = PROJECT_ROOT / "warehouse" / "dbt_project"


@dataclass(frozen=True)
class DbtRunResult:
    """Result returned from executing a dbt Core CLI command."""

    command: list[str]
    returncode: int
    stdout: str
    stderr: str
    elapsed_seconds: float


def _resolve_dbt_executable() -> str:
    scripts_dir = Path(sys.executable).parent
    for candidate in ("dbt.exe", "dbt"):
        path = scripts_dir / candidate
        if path.exists():
            return str(path)
    found = shutil.which("dbt")
    if found:
        return found
    raise FileNotFoundError("Could not locate 'dbt' executable in current Python environment or PATH.")


def run_dbt(
    subcommand: list[str],
    settings: Settings | None = None,
    project_dir: Path = DBT_PROJECT_DIR,
) -> DbtRunResult:
    """Execute a dbt CLI subcommand with FinVault PostgreSQL environment variables."""
    cfg = settings or get_settings()
    dbt_bin = _resolve_dbt_executable()

    env = os.environ.copy()
    env.update(
        {
            "POSTGRES_HOST": str(cfg.postgres_host),
            "POSTGRES_PORT": str(cfg.postgres_port),
            "POSTGRES_USER": str(cfg.postgres_user),
            "POSTGRES_PASSWORD": str(cfg.postgres_password),
            "POSTGRES_DB": str(cfg.postgres_db),
            "DBT_PROFILES_DIR": str(project_dir),
        }
    )

    cmd = [dbt_bin, *subcommand, "--project-dir", str(project_dir), "--profiles-dir", str(project_dir)]
    started = time.perf_counter()
    proc = subprocess.run(
        cmd,
        cwd=str(project_dir),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    elapsed = time.perf_counter() - started
    return DbtRunResult(
        command=cmd,
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        elapsed_seconds=elapsed,
    )
