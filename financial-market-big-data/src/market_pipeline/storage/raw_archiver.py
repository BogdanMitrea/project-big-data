"""Kafka -> MinIO raw archive (Parquet), independent of the streaming job.

Layout:  raw/event_date=YYYY-MM-DD/part-{session}-p{partition}-{first_offset}-{last_offset}.parquet
         (session = archiver start time, so offsets restarting after a topic is recreated never collide)

Delivery semantics (at-least-once):
  * Offsets are committed only AFTER the Parquet object has been written successfully.
  * Within one archiver session, file names derive from (partition, offset range): a retry rewrites the
    same key with identical content (idempotent). A restarted archiver is a new session and writes new
    files, so a crash between write and commit can leave the same events in two files (duplicates).
  * A new replay gets new offsets (and a recreated topic restarts at offset 0 under a new session),
    so ordinary replays never overwrite raw data.
  * Downstream consumers (the batch job) de-duplicate on event_id.
"""
from __future__ import annotations

import json
import signal
import time
from datetime import datetime, timezone

import pyarrow as pa
from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata

from market_pipeline.common.logging import get_logger
from market_pipeline.common.metrics import Counters
from market_pipeline.config.settings import Settings
from market_pipeline.ingestion.event_validator import validate_event
from market_pipeline.storage.object_store import ObjectStore

log = get_logger(__name__)

RAW_PREFIX = "raw/"

RAW_SCHEMA = pa.schema([
    ("event_id", pa.string()), ("symbol", pa.string()),
    ("event_timestamp", pa.timestamp("us", tz="UTC")), ("ingestion_timestamp", pa.timestamp("us", tz="UTC")),
    ("source", pa.string()), ("event_type", pa.string()),
    ("price", pa.float64()), ("volume", pa.float64()),
    ("open", pa.float64()), ("high", pa.float64()), ("low", pa.float64()),
    ("event_date", pa.string()),
    ("_kafka_partition", pa.int32()), ("_kafka_offset", pa.int64()), ("_archived_at", pa.timestamp("us", tz="UTC")),
])


def _ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def build_tables(events: list[tuple[dict, int, int]], archived_at: datetime) -> dict[str, pa.Table]:
    """Group (event, partition, offset) triples by event_date into Arrow tables."""
    rows: dict[str, list[dict]] = {}
    for ev, part, off in events:
        et = _ts(ev["event_timestamp"])
        date = et.strftime("%Y-%m-%d")
        rows.setdefault(date, []).append({
            "event_id": ev["event_id"], "symbol": ev["symbol"], "event_timestamp": et,
            "ingestion_timestamp": _ts(ev["ingestion_timestamp"]), "source": ev["source"],
            "event_type": ev["event_type"], "price": float(ev["price"]), "volume": float(ev["volume"]),
            "open": ev.get("open"), "high": ev.get("high"), "low": ev.get("low"),
            "event_date": date, "_kafka_partition": part, "_kafka_offset": off, "_archived_at": archived_at,
        })
    return {d: pa.Table.from_pylist(r, schema=RAW_SCHEMA) for d, r in rows.items()}


def object_key(date: str, partition: int, first: int, last: int, prefix: str = RAW_PREFIX, session: str = "") -> str:
    tag = f"{session}-" if session else ""
    return f"{prefix}event_date={date}/part-{tag}p{partition}-{first}-{last}.parquet"


class RawArchiver:
    def __init__(self, settings: Settings, store: ObjectStore | None = None, group_id: str = "raw-archiver",
                 topic: str | None = None, flush_records: int = 5000, flush_seconds: float = 5.0,
                 auto_offset_reset: str = "earliest", prefix: str = RAW_PREFIX):
        self.prefix = prefix
        self.session = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.topic = topic or settings.kafka.market_topic
        self.store = store or ObjectStore.from_settings(settings)
        self.store.ensure_bucket()
        self.counters = Counters()
        self.flush_records, self.flush_seconds = flush_records, flush_seconds
        self._stop = False
        self._consumer = KafkaConsumer(
            self.topic, bootstrap_servers=settings.kafka.bootstrap_servers, group_id=group_id,
            enable_auto_commit=False, auto_offset_reset=auto_offset_reset, max_poll_records=2000,
        )

    def stop(self, *_):
        self._stop = True

    def _write_with_retry(self, key: str, table: pa.Table, attempts: int = 5) -> None:
        for i in range(1, attempts + 1):
            try:
                self.store.write_parquet(key, table)
                return
            except Exception as exc:
                self.counters.incr("write_errors")
                log.error("archive write failed", extra={"key": key, "attempt": i, "error": str(exc)})
                if i == attempts:
                    raise
                time.sleep(min(2 ** i, 15))

    def _flush(self, buffers: dict[int, list[tuple[dict, int, int]]]) -> None:
        for part, items in list(buffers.items()):
            if not items:
                continue
            first, last = items[0][2], items[-1][2]
            for date, table in build_tables(items, datetime.now(timezone.utc)).items():
                self._write_with_retry(object_key(date, part, first, last, self.prefix, self.session), table)
            # commit only after every object for this batch is durable
            self._consumer.commit({TopicPartition(self.topic, part): OffsetAndMetadata(last + 1, "")})
            self.counters.incr("archived", len(items))
            self.counters.incr("files_written")
            buffers[part] = []
        log.info("archive flush", extra=self.counters.as_dict())

    def run(self, idle_exit_seconds: float | None = None, max_events: int | None = None) -> dict:
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        buffers: dict[int, list[tuple[dict, int, int]]] = {}
        last_flush = time.monotonic()
        last_msg = last_flush + 10  # grace period for consumer-group join
        while not self._stop:
            batch = self._consumer.poll(timeout_ms=500)
            for tp, records in batch.items():
                for r in records:
                    last_msg = time.monotonic()
                    try:
                        ev = json.loads(r.value)
                    except (ValueError, TypeError):
                        self.counters.incr("undecodable")
                        log.error("undecodable message skipped", extra={"partition": r.partition, "offset": r.offset})
                        ev = None
                    if ev is not None and validate_event(ev):
                        self.counters.incr("invalid")
                        log.warning("invalid message skipped", extra={"partition": r.partition, "offset": r.offset})
                        ev = None
                    if ev is not None:
                        buffers.setdefault(r.partition, []).append((ev, r.partition, r.offset))
            buffered = sum(len(v) for v in buffers.values())
            now = time.monotonic()
            if buffered and (buffered >= self.flush_records or now - last_flush >= self.flush_seconds):
                self._flush(buffers)
                last_flush = now
            if max_events and self.counters.get("archived") >= max_events:
                break
            if idle_exit_seconds is not None and now - last_msg >= idle_exit_seconds and not buffered:
                break
        self._flush(buffers)
        self._consumer.close()
        return self.counters.as_dict()
