"""Streaming integration test: real Kafka + real Redis + real Spark Structured Streaming.
Run inside the Spark container: docker compose --profile tools run --rm spark-tests \
    python3 -m pytest tests/integration/test_streaming.py -q"""
import json
import time
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")
from kafka import KafkaProducer  # noqa: E402

from market_pipeline.config.settings import load_settings  # noqa: E402
from market_pipeline.ingestion.kafka_producer import delete_topic, ensure_topics  # noqa: E402
from market_pipeline.processing.stream_logic import StreamConfig, SymbolState, apply_event  # noqa: E402
from market_pipeline.processing.spark_session import get_spark  # noqa: E402
from market_pipeline.processing.streaming_job import STATE_PARTITIONS, build_query  # noqa: E402
from market_pipeline.storage.redis_repository import RedisRepository  # noqa: E402

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("require_kafka", "require_redis")]
SYM = "ZZT1"
START = datetime(2024, 1, 1, 21, tzinfo=timezone.utc)


def bar(i, volume):
    ts = START + timedelta(days=i)
    return ts.timestamp(), {
        "event_id": f"{SYM}-{i}", "symbol": SYM, "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ingestion_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "test", "event_type": "price_bar", "price": 100.0 + i, "volume": volume}


def volume_for(i):
    return 1000.0 if i == 13 else 100.0 + (i % 3)


def wait_for(repo, last_ts_iso, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        m = repo.get_metrics(SYM)
        if m and m["latest_event_timestamp"] == last_ts_iso:
            return m
        time.sleep(0.5)
    pytest.fail(f"timed out waiting for {SYM} metrics at {last_ts_iso}; got {repo.get_metrics(SYM)}")


def expected_state(indices, cfg):
    st, last = SymbolState(), None
    for i in indices:
        ts, ev = bar(i, volume_for(i))
        last = apply_event(st, ts, ev["price"], ev["volume"], cfg) or last
    return last


def test_streaming_end_to_end_with_invalid_duplicates_and_restart(tmp_path):
    s = load_settings()
    topic = f"test-stream-{uuid.uuid4().hex[:8]}"
    kcfg = replace(s.kafka, market_topic=topic, dead_letter_topic=topic + "-dlq")
    ensure_topics(kcfg, partitions=2)
    repo = RedisRepository.from_settings(replace(s.redis, db=15))  # isolated DB: never touch live data
    repo.delete_all()
    ckpt = str(tmp_path / "ckpt")
    a = s.analytics
    cfg = StreamConfig(a.stream_window_seconds, a.anomaly_volume_multiplier, a.anomaly_baseline_events,
                       a.anomaly_min_baseline)
    prod = KafkaProducer(bootstrap_servers=kcfg.bootstrap_servers)

    def send(raw):
        prod.send(topic, key=SYM.encode(), value=raw if isinstance(raw, bytes) else json.dumps(raw).encode())

    spark = get_spark("test-streaming", replace(s, kafka=kcfg), shuffle_partitions=STATE_PARTITIONS, with_s3=False)
    try:
        # ---- run 1: 15 valid bars (+1 anomaly), 1 duplicate, 2 invalid messages
        for i in range(15):
            send(bar(i, volume_for(i))[1])
        send(bar(14, volume_for(14))[1])                                  # duplicate delivery
        send(b"this is not json")                                         # unparseable
        send({**bar(99, 5.0)[1], "price": -3.0})                          # invalid price
        prod.flush()
        q = build_query(spark, replace(s, kafka=kcfg), ckpt, repo_factory=lambda: repo, topic=topic, trigger_seconds=0.5)
        exp1 = expected_state(range(15), cfg)
        m = wait_for(repo, bar(14, 0)[1]["event_timestamp"])
        q.stop()
        assert m["event_count"] == exp1["event_count"] and m["window_volume"] == pytest.approx(exp1["window_volume"])
        assert m["anomaly_detected"] is True == exp1["anomaly_detected"]
        assert [x["symbol"] for x in repo.get_recent_alerts()] == [SYM]       # only the day-13 spike
        assert repo.get_recent_alerts()[0]["volume"] == 1000.0
        assert int(repo.get_health()["invalid_messages"]) == 2                 # counted, not processed
        assert len(repo.get_series(SYM)) == 15                                 # duplicate did not add a point
        before = (m["window_volume"], m["event_count"])

        # ---- restart from the same checkpoint: resend duplicates + 3 genuinely new bars
        send(bar(13, volume_for(13))[1]); send(bar(14, volume_for(14))[1])
        for i in range(15, 18):
            send(bar(i, volume_for(i))[1])
        prod.flush()
        q2 = build_query(spark, replace(s, kafka=kcfg), ckpt, repo_factory=lambda: repo, topic=topic,
                         trigger_seconds=0.5, starting_offsets="latest")      # ignored: checkpoint wins
        exp2 = expected_state(range(18), cfg)
        m2 = wait_for(repo, bar(17, 0)[1]["event_timestamp"])
        q2.stop()
        assert (m2["event_count"], m2["window_volume"]) == (exp2["event_count"], pytest.approx(exp2["window_volume"]))
        assert len(repo.get_series(SYM)) == 18                                  # no missing, no duplicate results
        assert before != (m2["window_volume"], m2["event_count"]) or exp2["window_start_epoch"] != exp1["window_start_epoch"]
    finally:
        spark.stop()
        repo.delete_all()
        delete_topic(kcfg, topic)
        delete_topic(kcfg, topic + "-dlq")
