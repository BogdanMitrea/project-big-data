#!/usr/bin/env python3
"""Replay the saved historical dataset into Kafka at a configurable rate (SIMULATED, not live)."""
import argparse
import json
import sys

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.kafka_producer import MarketEventPublisher
from market_pipeline.sources.historical_source import load_dataset
from market_pipeline.sources.replay_source import SYNTHETIC, ReplaySource


def main() -> int:
    configure_logging()
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dataset", choices=["historical", "sample"], default="historical")
    ap.add_argument("--path", help="override dataset path")
    ap.add_argument("--rate", type=float, default=s.replay.events_per_second,
                    help="events per second; 0 = unthrottled")
    ap.add_argument("--symbols", help="comma-separated subset")
    ap.add_argument("--max-events", type=int, default=s.replay.max_events)
    ap.add_argument("--topic", default=s.kafka.market_topic)
    a = ap.parse_args()

    from pathlib import Path
    path = Path(a.path) if a.path else (s.data.historical_path if a.dataset == "historical" else s.data.sample_path)
    syms = [x.strip() for x in a.symbols.split(",")] if a.symbols else s.data.symbols
    identity = SYNTHETIC if a.dataset == "sample" else {}
    src = ReplaySource(load_dataset(path), symbols=syms, max_events=a.max_events, **identity)
    print(f"replaying {len(src)} events from {path.name} at {a.rate or 'max'} ev/s -> {a.topic}", file=sys.stderr)
    pub = MarketEventPublisher(s.kafka, topic=a.topic)
    try:
        stats = pub.publish_stream(src.events(), a.rate or None)
    finally:
        pub.close()
    print(json.dumps(stats))
    return 0 if stats.get("send_errors", 0) == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
