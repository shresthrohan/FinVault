"""CLI entrypoint to validate ingested Bronze batches into Silver and Quarantine."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.batch_manager import BatchManager
from ingestion.db import ensure_warehouse_ddl, get_connection
from ingestion.loaders.silver_loader import validate_and_load_silver
from ingestion.sources.schemas import DATASET_ORDER


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run FinVault data quality validation and Silver/Quarantine loading.",
    )
    parser.add_argument(
        "--batch-id",
        type=str,
        default=None,
        help="Validate a specific batch_id; otherwise validates the latest unvalidated batch per source.",
    )
    parser.add_argument(
        "--source",
        choices=list(DATASET_ORDER),
        default=None,
        help="Optional single dataset to validate.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    ensure_warehouse_ddl()
    mgr = BatchManager()
    sources = (args.source,) if args.source else DATASET_ORDER

    with get_connection() as conn:
        for src in sources:
            if args.batch_id:
                batch_id = args.batch_id
            else:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT b.batch_id
                        FROM meta.ingestion_batches b
                        LEFT JOIN meta.quality_run_metrics q ON q.batch_id = b.batch_id
                        WHERE b.source_name = %s
                          AND b.rows_loaded > 0
                          AND q.batch_id IS NULL
                        ORDER BY b.started_at DESC
                        LIMIT 1;
                        """,
                        (src,),
                    )
                    row = cur.fetchone()
                if not row:
                    continue
                batch_id = row[0]

            res = validate_and_load_silver(
                conn=conn,
                source_name=src,
                batch_id=batch_id,
                batch_manager=mgr,
            )
            print(
                f"[{res.source_name:18s}] batch={res.batch_id} status={res.status} "
                f"accepted={res.rows_accepted:,d} rejected={res.rows_rejected:,d} "
                f"late={res.late_arrival_count:,d} score={res.quality_score_pct:.2f}% "
                f"elapsed={res.elapsed_seconds:.2f}s"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
