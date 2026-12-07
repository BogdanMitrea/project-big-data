#!/usr/bin/env python3
"""Create the Kafka topics (idempotent): replay topic, delayed-live topic, and their dead-letter topics."""
import argparse
import sys
import time
from dataclasses import replace

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.kafka_producer import ensure_topics


def main() -> int:
    configure_logging()
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--partitions", type=int, default=s.kafka.market_topic_partitions)
    a = ap.parse_args()
    for attempt in range(10):
        try:
            print(ensure_topics(s.kafka, a.partitions))
            live = replace(s.kafka, market_topic=s.kafka.live_topic, dead_letter_topic=s.kafka.live_topic + "-invalid")
            print(ensure_topics(live, a.partitions))
            return 0
        except Exception as exc:  # broker may still be starting
            print(f"kafka not ready ({exc}); retry {attempt + 1}/10", file=sys.stderr)
            time.sleep(3)
    return 1


if __name__ == "__main__":
    sys.exit(main())
