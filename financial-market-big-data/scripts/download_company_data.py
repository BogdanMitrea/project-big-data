#!/usr/bin/env python3
"""Download annual company fundamentals from SEC EDGAR (no account; set SEC_USER_AGENT) and save them locally.

With --to-lake the dataset is also written to MinIO (reference/company_fundamentals/), where the batch job reads it.
If SEC cannot be reached, an existing local copy is kept and used.
"""
import argparse
import json
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.company_loader import fetch_and_cache, load_to_lake


def main() -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--to-lake", action="store_true", help="also write the dataset to MinIO")
    a = ap.parse_args()
    s = load_settings()
    if a.to_lake:
        report = load_to_lake(s)
    else:
        _, report = fetch_and_cache(s)
    print(json.dumps(report, default=str))
    return 0 if report.get("records") else 1


if __name__ == "__main__":
    sys.exit(main())
