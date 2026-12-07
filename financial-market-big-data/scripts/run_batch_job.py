#!/usr/bin/env python3
"""Run the PySpark historical analytics job (reads raw Parquet from MinIO, writes processed Parquet)."""
import argparse
import json
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.processing.batch_job import run_batch


def main() -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", help="override input URI (default s3a://<bucket>/raw/)")
    ap.add_argument("--output", help="override output URI (default s3a://<bucket>/processed)")
    ap.add_argument("--run-id")
    ap.add_argument("--source", default="historical_replay",
                    help="comma-separated event sources to include (synthetic_replay for the offline sample)")
    a = ap.parse_args()
    sources = [x.strip() for x in a.source.split(",") if x.strip()]
    print(json.dumps(run_batch(load_settings(), a.input, a.output, a.run_id, sources=sources), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
