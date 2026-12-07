#!/usr/bin/env python3
"""Run the Kafka -> MinIO raw archiver (Parquet). Stops on SIGTERM/SIGINT after flushing."""
import argparse
import json
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.storage.raw_archiver import RawArchiver


def main() -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--idle-exit-seconds", type=float, default=None, help="exit after this long without messages")
    ap.add_argument("--group-id", default="raw-archiver")
    ap.add_argument("--flush-records", type=int, default=5000)
    ap.add_argument("--flush-seconds", type=float, default=5.0)
    a = ap.parse_args()
    arch = RawArchiver(load_settings(), group_id=a.group_id, flush_records=a.flush_records, flush_seconds=a.flush_seconds)
    print(json.dumps(arch.run(idle_exit_seconds=a.idle_exit_seconds)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
