"""CLI script to execute live public financial data ingestion pipelines (SEC EDGAR, FDIC, CFPB) into FinVault."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from orchestration.pipeline_tasks import PipelineRunSummary, run_public_pipeline


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Execute FinVault real public financial data pipelines (SEC EDGAR, FDIC, CFPB)."
    )
    parser.add_argument(
        "--source",
        choices=["sec_edgar", "fdic", "cfpb", "all"],
        default="all",
        help="Public data domain to run (default: all).",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Disable incremental watermark filtering and run a full window sync.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass duplicate batch checksum skip and force re-ingestion.",
    )
    parser.add_argument(
        "--full-refresh-gold",
        action="store_true",
        help="Pass --full-refresh to dbt run when building Gold models.",
    )
    parser.add_argument(
        "--ciks",
        type=str,
        default=None,
        help="Comma-separated SEC CIKs override (e.g. 0000320193,0000019617).",
    )
    parser.add_argument(
        "--certs",
        type=str,
        default=None,
        help="Comma-separated FDIC CERT numbers override (e.g. 628,3510,7213).",
    )
    parser.add_argument(
        "--fdic-start-repdte",
        type=str,
        default=None,
        help="FDIC start report date YYYYMMDD or YYYY-MM-DD override.",
    )
    parser.add_argument(
        "--fdic-max-records",
        type=int,
        default=None,
        help="Maximum FDIC records per endpoint for bounded local runs.",
    )
    parser.add_argument(
        "--cfpb-max-records",
        type=int,
        default=None,
        help="Maximum CFPB complaint records to fetch (default: FINVAULT_CFPB_MAX_RECORDS).",
    )
    parser.add_argument(
        "--cfpb-initial-days",
        type=int,
        default=None,
        help="Initial lookback window in days for CFPB when no watermark exists.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    domains = ["sec_edgar", "fdic", "cfpb"] if args.source == "all" else [args.source]
    incremental = not args.full

    summaries: list[dict[str, Any]] = []
    exit_code = 0

    for domain in domains:
        options: dict[str, Any] = {}
        if domain == "sec_edgar" and args.ciks:
            options["ciks"] = [c.strip().zfill(10) for c in args.ciks.split(",") if c.strip()]
        elif domain == "fdic":
            if args.certs:
                options["certs"] = [int(c.strip()) for c in args.certs.split(",") if c.strip()]
            if args.fdic_start_repdte:
                options["start_repdte"] = args.fdic_start_repdte
            if args.fdic_max_records is not None:
                options["max_records"] = args.fdic_max_records
        elif domain == "cfpb":
            if args.cfpb_max_records is not None:
                options["max_records"] = args.cfpb_max_records
            if args.cfpb_initial_days is not None:
                options["initial_days"] = args.cfpb_initial_days

        summary: PipelineRunSummary = run_public_pipeline(
            domain=domain,
            incremental=incremental,
            force=args.force,
            full_refresh_gold=args.full_refresh_gold,
            triggered_by="cli",
            **options,
        )
        summaries.append(
            {
                "domain": domain,
                "run_id": summary.run_id,
                "dag_id": summary.dag_id,
                "data_origin": summary.data_origin,
                "status": summary.status,
                "elapsed_seconds": round(summary.elapsed_seconds, 3),
                "rows_fetched": summary.rows_fetched,
                "rows_received": summary.rows_received,
                "rows_accepted": summary.rows_accepted,
                "rows_rejected": summary.rows_rejected,
                "rows_inserted": summary.rows_inserted,
                "rows_updated": summary.rows_updated,
                "rows_unchanged": summary.rows_unchanged,
                "error_summary": summary.error_summary,
            }
        )
        if summary.status == "FAILED":
            exit_code = 1

    print(json.dumps({"runs": summaries}, indent=2))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
