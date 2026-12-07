import json
import time
import uuid

import pytest
from kafka import KafkaConsumer, TopicPartition

from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.kafka_producer import MarketEventPublisher, delete_topic, ensure_topics
from market_pipeline.sources.historical_source import generate_sample, validate
from market_pipeline.sources.replay_source import ReplaySource

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("require_kafka")]


@pytest.fixture()
def cfg():
    s = load_settings().kafka
    suffix = uuid.uuid4().hex[:8]
    from dataclasses import replace
    c = replace(s, market_topic=f"test-market-{suffix}", dead_letter_topic=f"test-dlq-{suffix}")
    ensure_topics(c, partitions=3)
    yield c
    for t in (c.market_topic, c.dead_letter_topic):
        delete_topic(c, t)


def read_all(cfg, topic, expected, timeout=20):
    consumer = KafkaConsumer(bootstrap_servers=cfg.bootstrap_servers, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=1000,
                             value_deserializer=lambda b: json.loads(b))
    parts = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic)]
    consumer.assign(parts)
    out, deadline = [], time.time() + timeout
    while len(out) < expected and time.time() < deadline:
        for rec in consumer:
            out.append(rec)
    consumer.close()
    return out


def dataset(days=10):
    return validate(generate_sample(["AAPL", "MSFT", "SPY"], days=days))[0]


def test_publish_and_consume(cfg):
    src = ReplaySource(dataset())
    pub = MarketEventPublisher(cfg)
    stats = pub.publish_stream(src.events())
    pub.close()
    assert stats["published"] == 30
    recs = read_all(cfg, cfg.market_topic, 30)
    assert len(recs) == 30
    assert all(r.key.decode() == r.value["symbol"] for r in recs)
    # same symbol -> same partition (key partitioning keeps per-symbol order)
    parts = {}
    for r in recs:
        parts.setdefault(r.value["symbol"], set()).add(r.partition)
    assert all(len(p) == 1 for p in parts.values())


def test_invalid_events_go_to_dead_letter_only(cfg):
    evs = list(ReplaySource(dataset(2)).events())
    bad = dict(evs[0], event_id="bad-1", price=-5)
    pub = MarketEventPublisher(cfg)
    pub.publish_stream([bad] + evs)
    pub.close()
    main = read_all(cfg, cfg.market_topic, 6)
    dlq = read_all(cfg, cfg.dead_letter_topic, 1)
    assert len(main) == 6 and all(r.value["event_id"] != "bad-1" for r in main)
    assert len(dlq) == 1 and dlq[0].value["event"]["event_id"] == "bad-1"


def test_event_ids_stable_across_replays(cfg):
    ids = []
    for _ in range(2):
        pub = MarketEventPublisher(cfg, dedupe=False)
        pub.publish_stream(ReplaySource(dataset(3)).events())
        pub.close()
    recs = read_all(cfg, cfg.market_topic, 18)
    ids = sorted(r.value["event_id"] for r in recs)
    assert len(ids) == 18 and len(set(ids)) == 9  # each logical event appears twice with the same id


def test_rate_is_configurable_and_throughput_measured(cfg):
    pub = MarketEventPublisher(cfg)
    t0 = time.monotonic()
    stats = pub.publish_stream(ReplaySource(dataset(10)).events(), events_per_second=30)  # 30 events
    pub.close()
    assert time.monotonic() - t0 >= 0.9  # ~1s at 30 ev/s
    assert 15 <= stats["events_per_second"] <= 35
