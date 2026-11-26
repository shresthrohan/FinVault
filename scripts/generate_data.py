"""CLI entrypoint for deterministic synthetic financial dataset generation."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
import time

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.config import get_settings
from ingestion.sources.generator import (
    PROFILE_DEFAULTS,
    CorruptionConfig,
    GenerationConfig,
    generate_datasets,
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic FinVault financial datasets.",
    )
    parser.add_argument(
        "--profile",
        choices=sorted(PROFILE_DEFAULTS),
        default="dev",
        help="Dataset size profile (default: dev).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=settings.finvault_default_seed,
        help="Deterministic random seed (default from FINVAULT_DEFAULT_SEED or 42).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Directory to write generated CSVs and manifest (default: <FINVAULT_DATA_DIR>/<profile>).",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Generate a 100% clean reference dataset with zero injected anomalies.",
    )
    parser.add_argument(
        "--corruption-scale",
        type=float,
        default=1.0,
        help="Multiplier for default data-quality corruption rates (ignored with --clean).",
    )
    parser.add_argument(
        "--transactions",
        type=int,
        default=None,
        help="Optional override for number of transaction rows.",
    )
    parser.add_argument(
        "--include-incremental",
        action="store_true",
        help="Also generate an incremental batch under <output-dir>/incremental.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    output_dir = args.output_dir or (settings.finvault_data_dir / args.profile)

    cfg = GenerationConfig(
        profile=args.profile,
        seed=args.seed,
        clean=args.clean,
        include_incremental=args.include_incremental,
        transactions=args.transactions,
        corruption=CorruptionConfig(scale=0.0 if args.clean else args.corruption_scale),
    )

    started = time.perf_counter()
    manifest = generate_datasets(cfg, output_dir)
    elapsed = time.perf_counter() - started

    print(
        f"Generated FinVault datasets (profile={cfg.profile}, seed={cfg.seed}, "
        f"clean={cfg.clean}, elapsed={elapsed:.2f}s) -> {output_dir}"
    )
    for name, info in manifest["datasets"].items():
        print(
            f"  - {name:18s} rows={info['total_rows']:>8,d} "
            f"(base={info['base_rows']:>8,d}, issues={info['total_injected_issues']:>5,d}) "
            f"sha256={info['sha256'][:12]}"
        )
    print(f"Total injected issues (initial batch): {manifest['total_injected_issues']:,d}")

    if "incremental" in manifest:
        inc = manifest["incremental"]
        print(
            f"Incremental batch -> {output_dir / 'incremental'} "
            f"(SCD2 updates={inc['scd_type2_customer_updates']}, "
            f"new_customers={inc['new_customers']}, issues={inc['total_injected_issues']:,d})"
        )
        for name, info in inc["datasets"].items():
            print(
                f"  - {name:18s} rows={info['total_rows']:>8,d} "
                f"sha256={info['sha256'][:12]}"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
