#!/usr/bin/env python3
"""Run the Spark Structured Streaming job (Kafka -> Redis). Resumes from its checkpoint after restart."""
import argparse
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.processing.streaming_job import run


def main() -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--checkpoint-dir")
    ap.add_argument("--starting-offsets", default="earliest", help="only used when no checkpoint exists")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=20000)
    ap.add_argument("--trigger-seconds", type=float, default=1.0)
    a = ap.parse_args()
    run(load_settings(), a.checkpoint_dir, starting_offsets=a.starting_offsets,
        max_offsets_per_trigger=a.max_offsets_per_trigger, trigger_seconds=a.trigger_seconds)
    return 0


if __name__ == "__main__":
    sys.exit(main())
