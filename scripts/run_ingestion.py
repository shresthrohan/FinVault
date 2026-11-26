"""CLI entrypoint to ingest source CSV datasets into PostgreSQL Bronze."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.batch_manager import BatchManager
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.fx_rates import sync_fx_rates_to_db
from ingestion.loaders.bronze_loader import ingest_csv_to_bronze
from ingestion.sources.schemas import DATASET_ORDER, SOURCE_SCHEMAS


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest FinVault CSV datasets into Bronze.")
    parser.add_argument(
        "--input-dir",
        type=Path,
        required=True,
        help="Directory containing source CSV files (customers.csv, etc.).",
    )
    parser.add_argument(
        "--source",
        choices=list(DATASET_ORDER),
        default=None,
        help="Optional single dataset to ingest; defaults to all 5 datasets.",
    )
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Mark batch as incremental.",
    )
    parser.add_argument(
        "--apply-watermark-filter",
        action="store_true",
        help="Filter cumulative CSV inputs using stored source watermarks and lookback window.",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=7,
        help="Overlap lookback window in days when watermark filtering is enabled (default: 7).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ingest even if a matching completed checksum already exists.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    ensure_warehouse_ddl()
    sources = (args.source,) if args.source else DATASET_ORDER
    mgr = BatchManager()

    with get_connection() as conn:
        sync_fx_rates_to_db(conn)
        conn.commit()
        for src in sources:
            csv_path = args.input_dir / SOURCE_SCHEMAS[src].filename
            res = ingest_csv_to_bronze(
                conn=conn,
                source_name=src,
                file_path=csv_path,
                batch_manager=mgr,
                incremental=args.incremental,
                apply_watermark_filter=args.apply_watermark_filter,
                lookback_days=args.lookback_days,
                force=args.force,
                finalize_bronze_only=True,
            )
            print(
                f"[{res.source_name:18s}] batch={res.batch_id} status={res.status} "
                f"received={res.rows_received:,d} loaded={res.rows_loaded:,d} "
                f"elapsed={res.elapsed_seconds:.2f}s"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
