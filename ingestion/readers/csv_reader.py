"""CSV source reader with strict header validation and raw-string preservation."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd

from ingestion.sources.schemas import SOURCE_SCHEMAS

WATERMARK_COLUMNS: dict[str, str] = {
    "customers": "updated_at",
    "transactions": "transaction_timestamp",
}


class CsvValidationError(ValueError):
    """Raised when a source CSV file violates structural or header expectations."""


@dataclass(frozen=True)
class CsvReadResult:
    """In-memory representation of a validated raw CSV read."""

    source_name: str
    file_path: Path
    filename: str
    sha256: str
    dataframe: pd.DataFrame
    total_file_rows: int
    filtered_rows: int
    watermark_from: datetime | None
    watermark_to: datetime | None


def compute_file_sha256(file_path: Path) -> str:
    """Return lowercase SHA-256 hex digest of a file."""
    hasher = hashlib.sha256()
    with file_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _validate_csv_header(source_name: str, file_path: Path) -> list[str]:
    schema = SOURCE_SCHEMAS[source_name]
    with file_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise CsvValidationError(f"Source file '{file_path.name}' is empty.") from exc

    cleaned = [col.strip() for col in header]
    if any(col == "" for col in cleaned):
        raise CsvValidationError(f"Source file '{file_path.name}' contains an empty column header.")
    if len(cleaned) != len(set(cleaned)):
        raise CsvValidationError(f"Source file '{file_path.name}' contains duplicate header columns.")

    header_set = set(cleaned)
    missing_required = [col for col in schema.required_columns if col not in header_set]
    if missing_required:
        raise CsvValidationError(
            f"Source file '{file_path.name}' for '{source_name}' is missing required columns: "
            f"{', '.join(missing_required)}"
        )

    unexpected = [col for col in cleaned if col not in schema.column_names]
    if unexpected:
        raise CsvValidationError(
            f"Source file '{file_path.name}' for '{source_name}' has unexpected columns: "
            f"{', '.join(unexpected)}"
        )
    return cleaned


def read_source_csv(
    source_name: str,
    file_path: Path | str,
    watermark_value: datetime | None = None,
    lookback_days: int = 7,
    apply_watermark_filter: bool = False,
) -> CsvReadResult:
    """Validate and read a CSV file as raw strings without altering source values."""
    if source_name not in SOURCE_SCHEMAS:
        raise CsvValidationError(f"Unknown source dataset '{source_name}'.")

    path = Path(file_path)
    if not path.exists() or not path.is_file():
        raise CsvValidationError(f"Source file does not exist: {path}")

    schema = SOURCE_SCHEMAS[source_name]
    sha256 = compute_file_sha256(path)
    _validate_csv_header(source_name, path)

    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    for col in schema.column_names:
        if col not in df.columns:
            df[col] = ""
    df = df[list(schema.column_names)].copy()
    df["source_row_number"] = np.arange(1, len(df) + 1, dtype=np.int64)
    total_file_rows = len(df)

    wm_col = WATERMARK_COLUMNS.get(source_name)
    watermark_from: datetime | None = None
    watermark_to: datetime | None = None

    if wm_col is not None and len(df) > 0:
        if watermark_value is not None:
            watermark_from = watermark_value - timedelta(days=lookback_days)
            if apply_watermark_filter:
                parsed = pd.to_datetime(df[wm_col], format="mixed", utc=True, errors="coerce")
                # Keep unparseable timestamps so validation/quarantine catches them.
                keep_mask = parsed.isna() | (parsed >= pd.Timestamp(watermark_from))
                df = df.loc[keep_mask].copy()

        parsed_after = pd.to_datetime(df[wm_col], format="mixed", utc=True, errors="coerce")
        valid_ts = parsed_after.dropna()
        if not valid_ts.empty:
            max_ts = valid_ts.max().to_pydatetime()
            if max_ts.tzinfo is None:
                max_ts = max_ts.replace(tzinfo=timezone.utc)
            watermark_to = max_ts

    return CsvReadResult(
        source_name=source_name,
        file_path=path,
        filename=path.name,
        sha256=sha256,
        dataframe=df,
        total_file_rows=total_file_rows,
        filtered_rows=len(df),
        watermark_from=watermark_from,
        watermark_to=watermark_to,
    )
