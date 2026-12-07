"""Kafka publishing of market events with validation, rate control and metrics."""
from __future__ import annotations

import json
import time
from typing import Iterable

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from market_pipeline.common.logging import get_logger
from market_pipeline.common.metrics import Counters, Throughput
from market_pipeline.config.settings import KafkaSettings
from market_pipeline.ingestion.event_validator import DuplicateDetector, validate_event

log = get_logger(__name__)


def ensure_topics(cfg: KafkaSettings, partitions: int | None = None) -> dict[str, str]:
    """Create market + dead-letter topics if missing (idempotent). Returns {topic: created|exists}."""
    admin = KafkaAdminClient(bootstrap_servers=cfg.bootstrap_servers)
    result = {}
    try:
        for name, parts in ((cfg.market_topic, partitions or cfg.market_topic_partitions), (cfg.dead_letter_topic, 1)):
            try:
                admin.create_topics([NewTopic(name=name, num_partitions=parts, replication_factor=1)])
                result[name] = "created"
            except TopicAlreadyExistsError:
                result[name] = "exists"
    finally:
        admin.close()
    return result


def delete_topic(cfg: KafkaSettings, name: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=cfg.bootstrap_servers)
    try:
        admin.delete_topics([name])
    finally:
        admin.close()


class MarketEventPublisher:
    """Publishes valid events (key = symbol) to the market topic; invalid ones go to the dead-letter topic."""

    def __init__(self, cfg: KafkaSettings, topic: str | None = None, dedupe: bool = True):
        self.cfg = cfg
        self.topic = topic or cfg.market_topic
        self.counters = Counters()
        self._dedupe = DuplicateDetector() if dedupe else None
        self._producer = KafkaProducer(
            bootstrap_servers=cfg.bootstrap_servers,
            key_serializer=lambda k: k.encode(),
            value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode(),
            acks="all",
            linger_ms=20,
            batch_size=64 * 1024,
            retries=5,
        )

    def _on_error(self, exc: BaseException) -> None:
        self.counters.incr("send_errors")
        log.error("kafka send failed", extra={"error": str(exc)})

    def publish(self, event: dict) -> bool:
        errs = validate_event(event)
        if errs:
            self.counters.incr("invalid")
            log.warning("invalid event routed to dead-letter topic",
                        extra={"event_id": event.get("event_id"), "errors": errs})
            self._producer.send(self.cfg.dead_letter_topic, key=str(event.get("symbol") or "unknown"),
                                value={"errors": errs, "event": event}).add_errback(self._on_error)
            return False
        if self._dedupe and self._dedupe.is_duplicate(event["event_id"]):
            self.counters.incr("duplicate")
            return False
        self._producer.send(self.topic, key=event["symbol"], value=event).add_errback(self._on_error)
        self.counters.incr("published")
        return True

    def publish_stream(self, events: Iterable[dict], events_per_second: float | None = None) -> dict:
        """Publish at a target rate (None/0 = as fast as possible). Returns run statistics."""
        tp = Throughput()
        start = time.monotonic()
        n = 0
        for ev in events:
            if events_per_second:
                delay = start + n / events_per_second - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            n += 1
            if self.publish(ev):
                tp.add()
        self.flush()
        stats = {**self.counters.as_dict(), "elapsed_seconds": round(tp.elapsed, 3),
                 "events_per_second": round(tp.per_second, 1), "target_rate": events_per_second}
        log.info("publish finished", extra=stats)
        return stats

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        self._producer.flush()
        self._producer.close()
