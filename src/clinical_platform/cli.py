from __future__ import annotations

import argparse
import os
from pathlib import Path

from .pipeline import PipelineConfig, run_pipeline
from .queries import research_cohort_count
import duckdb


def main() -> None:
    parser = argparse.ArgumentParser(prog="clinical-platform")
    sub = parser.add_subparsers(dest="cmd", required=True)

    run_p = sub.add_parser("run")
    run_p.add_argument("--data-dir", required=True, type=Path)
    run_p.add_argument("--db", default=Path("clinical.duckdb"), type=Path)
    run_p.add_argument("--shift-dates", action="store_true")
    run_p.add_argument("--max-shift-days", default=180, type=int)

    args = parser.parse_args()
    if args.cmd == "run":
        salt = os.environ.get("CLINICAL_PSEUDONYM_SALT", "")
        cfg = PipelineConfig(
            data_dir=args.data_dir,
            db_path=args.db,
            pseudonym_salt=salt,
            shift_dates=args.shift_dates,
            max_shift_days=args.max_shift_days,
        )
        stats = run_pipeline(cfg)
        with duckdb.connect(str(args.db), read_only=True) as con:
            cohort = research_cohort_count(con)
        print("Stats:", stats)
        print("Research cohort count:", cohort)
