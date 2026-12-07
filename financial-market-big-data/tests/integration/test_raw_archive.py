import uuid
from dataclasses import replace

import pytest

from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.kafka_producer import MarketEventPublisher, delete_topic, ensure_topics
from market_pipeline.sources.historical_source import generate_sample, validate
from market_pipeline.sources.replay_source import ReplaySource
from market_pipeline.storage.object_store import ObjectStore
from market_pipeline.storage.raw_archiver import RawArchiver

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("require_kafka", "require_minio")]


def test_raw_archive_write_and_read():
    s = load_settings()
    suffix = uuid.uuid4().hex[:8]
    kcfg = replace(s.kafka, market_topic=f"test-arch-{suffix}", dead_letter_topic=f"test-arch-dlq-{suffix}")
    ensure_topics(kcfg, partitions=2)
    store = ObjectStore.from_settings(s)
    store.ensure_bucket()
    prefix = f"test-raw-{suffix}/"
    try:
        df = validate(generate_sample(["AAPL", "MSFT", "SPY"], days=10))[0]
        pub = MarketEventPublisher(kcfg)
        pub.publish_stream(ReplaySource(df).events())
        pub.close()

        s2 = replace(s, kafka=kcfg)
        arch = RawArchiver(s2, store=store, group_id=f"g-{suffix}", flush_seconds=1, prefix=prefix)
        stats = arch.run(idle_exit_seconds=4)
        assert stats["archived"] == 30 and stats.get("write_errors", 0) == 0

        # Read independently of Kafka; filter to this test's rows by event ids from our dataset
        mine = store.read_parquet_prefix(prefix)
        assert len(mine.drop_duplicates("event_id")) == 30
        assert {"open", "high", "low", "_kafka_offset", "event_date"} <= set(mine.columns)

        # second replay of the same dataset must NOT overwrite earlier raw files
        before = set(store.list_keys(prefix))
        pub = MarketEventPublisher(kcfg, dedupe=False)
        pub.publish_stream(ReplaySource(df).events())
        pub.close()
        RawArchiver(s2, store=store, group_id=f"g-{suffix}", flush_seconds=1, prefix=prefix).run(idle_exit_seconds=4)
        after = set(store.list_keys(prefix))
        assert before < after
    finally:
        store.delete_prefix(prefix)
        delete_topic(kcfg, kcfg.market_topic)
        delete_topic(kcfg, kcfg.dead_letter_topic)
