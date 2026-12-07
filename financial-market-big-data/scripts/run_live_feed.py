#!/usr/bin/env python3
"""Delayed "live" feed: poll Yahoo Finance 1-minute bars (~15 min delayed, no account) and publish
new bars to the live topic. Runs until stopped. Not real-time exchange data."""
import argparse
import sys
from dataclasses import replace

from market_pipeline.common.logging import configure_logging, get_logger
from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.kafka_producer import MarketEventPublisher, ensure_topics
from market_pipeline.sources.live_source import LiveYahooSource

log = get_logger("live_feed")


def main() -> int:
    configure_logging()
    s = load_settings()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--symbols", default=",".join(s.data.symbols))
    ap.add_argument("--poll-seconds", type=float, default=s.live.poll_seconds)
    ap.add_argument("--backfill-bars", type=int, default=s.live.backfill_bars,
                    help="bars per symbol to publish on start-up (0 = only new bars)")
    a = ap.parse_args()
    kcfg = replace(s.kafka, market_topic=s.kafka.live_topic, dead_letter_topic=s.kafka.live_topic + "-invalid")
    ensure_topics(kcfg)
    src = LiveYahooSource([x.strip() for x in a.symbols.split(",")], a.poll_seconds, a.backfill_bars)
    pub = MarketEventPublisher(kcfg)
    try:
        for ev in src.events():
            pub.publish(ev)
            if pub.counters.get("published") % 500 == 0:
                pub.flush()
                log.info("live feed progress", extra=pub.counters.as_dict())
    except KeyboardInterrupt:
        pass
    finally:
        pub.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
