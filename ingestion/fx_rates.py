"""Centralized loader and database sync for FinVault static reference FX rates."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from functools import lru_cache
from pathlib import Path

from ingestion.config import PROJECT_ROOT, Settings

FX_RATES_CSV_PATH: Path = (
    PROJECT_ROOT / "warehouse" / "dbt_project" / "seeds" / "fx_rates.csv"
)


@dataclass(frozen=True)
class FxRateEntry:
    """Single static reference FX rate entry."""

    currency: str
    usd_rate: Decimal
    rate_version: str
    effective_date: date
    rate_source_note: str


@lru_cache(maxsize=4)
def load_fx_rates(csv_path: Path = FX_RATES_CSV_PATH) -> dict[str, FxRateEntry]:
    """Load centralized static FX reference rates from warehouse/dbt_project/seeds/fx_rates.csv."""
    entries: dict[str, FxRateEntry] = {}
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            code = row["currency"].strip().upper()
            entries[code] = FxRateEntry(
                currency=code,
                usd_rate=Decimal(row["usd_rate"].strip()),
                rate_version=row["rate_version"].strip(),
                effective_date=date.fromisoformat(row["effective_date"].strip()),
                rate_source_note=row["rate_source_note"].strip(),
            )
    return entries


def get_fx_rate_metadata(csv_path: Path = FX_RATES_CSV_PATH) -> dict[str, str]:
    """Return shared FX rate version, effective date, and disclaimer metadata."""
    entries = load_fx_rates(csv_path)
    if not entries:
        return {
            "rate_version": "UNKNOWN",
            "effective_date": "",
            "rate_source_note": "No static FX rates configured",
        }
    first = next(iter(entries.values()))
    return {
        "rate_version": first.rate_version,
        "effective_date": first.effective_date.isoformat(),
        "rate_source_note": first.rate_source_note,
    }


def sync_fx_rates_to_db(conn, csv_path: Path = FX_RATES_CSV_PATH) -> int:
    """Upsert centralized FX rate configuration into meta.fx_rates."""
    entries = load_fx_rates(csv_path)
    with conn.cursor() as cur:
        for entry in entries.values():
            cur.execute(
                """
                INSERT INTO meta.fx_rates (
                    currency, usd_rate, rate_version, effective_date, rate_source_note, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, NOW())
                ON CONFLICT (currency) DO UPDATE SET
                    usd_rate = EXCLUDED.usd_rate,
                    rate_version = EXCLUDED.rate_version,
                    effective_date = EXCLUDED.effective_date,
                    rate_source_note = EXCLUDED.rate_source_note,
                    updated_at = NOW();
                """,
                (
                    entry.currency,
                    entry.usd_rate,
                    entry.rate_version,
                    entry.effective_date,
                    entry.rate_source_note,
                ),
            )
    return len(entries)
