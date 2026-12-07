"""Spark Structured Streaming: Kafka -> event-time analytics -> Redis.

Pipeline
  Kafka(market-events) -> from_json + validation -> applyInPandasWithState (per-symbol event-time
  window + volume baseline, state checkpointed by Spark) -> foreachBatch -> Redis repository.

Delivery semantics
  * Kafka offsets and per-symbol state are committed together in the checkpoint, so state is
    exactly-once with respect to the checkpoint.
  * foreachBatch output to Redis is at-least-once: after a crash the last micro-batch is re-run from
    the restored state and produces identical results; Redis writes are idempotent (see
    redis_repository), so re-delivery is harmless. Duplicated/late input events (event time <= the
    symbol's last processed event time) are ignored by the state function.
  * Invalid messages (unparseable JSON, non-positive price, negative volume, empty symbol, bad
    timestamp) never reach the state; they are counted (pipeline:health.invalid_messages) and logged.
"""
from __future__ import annotations

import math
import os
import shutil
import threading
import time
from datetime import datetime, timezone
from typing import Iterator

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from market_pipeline.common.logging import get_logger
from market_pipeline.config.settings import Settings
from market_pipeline.control.jobs import StreamControl
from market_pipeline.processing.spark_session import get_spark
from market_pipeline.processing.stream_logic import STATE_DDL, StreamConfig, SymbolState, apply_event
from market_pipeline.storage.redis_repository import RedisRepository

log = get_logger(__name__)

INVALID_KEY = "__invalid__"
STATE_PARTITIONS = 4  # fixed for the lifetime of a checkpoint (state is partitioned by this)

MESSAGE_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("symbol", StringType()),
    StructField("event_timestamp", StringType()), StructField("ingestion_timestamp", StringType()),
    StructField("price", DoubleType()), StructField("volume", DoubleType()),
])

OUTPUT_DDL = ("symbol string, kind string, event_ts_epoch double, ingestion_ts_epoch double, "
              "window_start_epoch double, window_end_epoch double, latest_price double, "
              "window_price_change_pct double, window_volume double, event_count long, anomaly_detected boolean, "
              "bar_volume double, bar_anomaly boolean, baseline_mean_volume double, invalid_count long")

_OUT_COLS = [f.split()[0] for f in OUTPUT_DDL.split(", ")]


def _make_state_fn(cfg: StreamConfig):
    def fn(key, pdf_iter: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        symbol = key[0]
        pdf = pd.concat(list(pdf_iter), ignore_index=True)
        if symbol == INVALID_KEY:
            yield pd.DataFrame([{"symbol": symbol, "kind": "invalid", "invalid_count": len(pdf)}]).reindex(columns=_OUT_COLS)
            return
        st = SymbolState.from_tuple(state.get) if state.exists else SymbolState()
        rows = []
        for r in pdf.sort_values("ts", kind="mergesort").itertuples(index=False):
            out = apply_event(st, float(r.ts), float(r.price), float(r.volume), cfg)
            if out is not None:
                out.update(symbol=symbol, kind="event", ingestion_ts_epoch=float(r.ing_ts), invalid_count=0)
                rows.append(out)
        state.update(st.to_tuple())
        if rows:
            yield pd.DataFrame(rows).reindex(columns=_OUT_COLS)
    return fn


def parse_and_validate(raw: DataFrame) -> DataFrame:
    """Parse Kafka values; rows failing validation get key __invalid__ so they are counted, not processed."""
    e = F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("e")
    df = raw.select(e).select("e.*")
    ts = F.to_timestamp("event_timestamp")
    ing = F.to_timestamp("ingestion_timestamp")
    valid = (F.col("symbol").isNotNull() & (F.length(F.trim("symbol")) > 0) & ts.isNotNull()
             & F.col("price").isNotNull() & (F.col("price") > 0) & F.col("price").isNotNull()
             & F.col("volume").isNotNull() & (F.col("volume") >= 0)
             & ~F.isnan("price") & ~F.isnan("volume"))
    return df.select(
        F.when(valid, F.col("symbol")).otherwise(F.lit(INVALID_KEY)).alias("symbol"),
        ts.cast("double").alias("ts"),
        F.coalesce(ing, F.current_timestamp()).cast("double").alias("ing_ts"),
        F.coalesce("price", F.lit(0.0)).alias("price"), F.coalesce("volume", F.lit(0.0)).alias("volume"))


def _clean(v):
    return None if isinstance(v, float) and math.isnan(v) else v


def make_batch_writer(repo_factory):
    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        t0 = time.monotonic()
        rows = [r.asDict() for r in batch_df.collect()]
        repo: RedisRepository = repo_factory()
        events = sorted((r for r in rows if r["kind"] == "event"), key=lambda r: r["event_ts_epoch"])
        invalid = sum(int(r["invalid_count"] or 0) for r in rows if r["kind"] == "invalid")
        now = datetime.now(timezone.utc)
        max_latency = None
        for r in events:
            r = {k: _clean(v) for k, v in r.items()}
            repo.write_result(r["symbol"], r, processing_ts=now)
            if r.get("ingestion_ts_epoch") is not None:
                lat = now.timestamp() - r["ingestion_ts_epoch"]
                max_latency = lat if max_latency is None else max(max_latency, lat)
        if events:
            repo.incr_counter("results_written", len(events))  # > unique results after a crash replay
        if invalid:
            repo.incr_health("invalid_messages", invalid)
            log.warning("invalid messages ignored", extra={"batch_id": batch_id, "count": invalid})
        repo.write_health(last_batch_id=batch_id, last_batch_events=len(events),
                          last_event_timestamp=(datetime.fromtimestamp(events[-1]["event_ts_epoch"], tz=timezone.utc).isoformat()
                                                if events else None),
                          last_processing_latency_seconds=round(max_latency, 3) if max_latency is not None else None,
                          last_batch_duration_seconds=round(time.monotonic() - t0, 3))
        if events or invalid:
            log.info("batch written", extra={"batch_id": batch_id, "events": len(events), "invalid": invalid,
                                             "duration_s": round(time.monotonic() - t0, 3)})
    return write_batch


def build_query(spark: SparkSession, settings: Settings, checkpoint_dir: str, repo_factory=None,
                starting_offsets: str = "earliest", max_offsets_per_trigger: int | None = 20000,
                trigger_seconds: float = 1.0, topic: str | None = None):
    a = settings.analytics
    cfg = StreamConfig(a.stream_window_seconds, a.anomaly_volume_multiplier, a.anomaly_baseline_events,
                       a.anomaly_min_baseline)
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", settings.kafka.bootstrap_servers)
              .option("subscribe", topic or settings.kafka.market_topic)
              .option("startingOffsets", starting_offsets)
              .option("failOnDataLoss", "false"))
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    parsed = parse_and_validate(reader.load())
    stateful = parsed.groupBy("symbol").applyInPandasWithState(
        _make_state_fn(cfg), OUTPUT_DDL, STATE_DDL, "Update", GroupStateTimeout.NoTimeout)
    repo_factory = repo_factory or (lambda: RedisRepository.from_settings(settings.redis))
    return (stateful.writeStream.outputMode("update").foreachBatch(make_batch_writer(repo_factory))
            .option("checkpointLocation", checkpoint_dir)
            .trigger(processingTime=f"{trigger_seconds} seconds").start())


def run(settings: Settings, checkpoint_dir: str | None = None, **kw) -> None:
    """Run the query until it fails. A reset request from the dashboard (control:streaming:reset in this
    instance's Redis DB) stops the query, deletes its checkpoint and Redis results, and starts it again from the
    current end of the topic, so the next replay is processed from scratch."""
    checkpoint_dir = checkpoint_dir or os.environ.get("CHECKPOINT_DIR", "/checkpoints/streaming")
    spark = get_spark("streaming-market-metrics", settings, shuffle_partitions=STATE_PARTITIONS, with_s3=False)
    repo_factory = kw.pop("repo_factory", None) or (lambda: RedisRepository.from_settings(settings.redis))
    starting = kw.pop("starting_offsets", "earliest")
    control = StreamControl(repo_factory()._r)
    resetting = False
    while True:
        q = build_query(spark, settings, checkpoint_dir, repo_factory=repo_factory, starting_offsets=starting, **kw)
        log.info("streaming query started", extra={"checkpoint": checkpoint_dir, "query_id": q.id,
                                                   "starting_offsets": starting})
        _start_heartbeat(q, repo_factory)
        if resetting:
            # confirm the reset only once the new query has fixed its starting offsets (first trigger done), so
            # events published right after the confirmation are never skipped
            deadline = time.monotonic() + 60
            while q.isActive and q.lastProgress is None and time.monotonic() < deadline:
                time.sleep(0.5)
            control.clear_reset()
            resetting = False
        while q.isActive and not _reset_requested(control):
            time.sleep(2)
        if not q.isActive:
            q.awaitTermination()  # re-raises the query's failure; the container restarts it
            return
        log.info("reset requested: stopping query, deleting checkpoint and results")
        q.stop()
        shutil.rmtree(checkpoint_dir, ignore_errors=True)
        repo_factory().delete_all()
        resetting = True
        starting = "latest"


def _reset_requested(control: StreamControl) -> bool:
    try:
        return control.reset_pending()
    except Exception:  # Redis hiccup: keep running
        return False


def _start_heartbeat(query, repo_factory, interval: float = 10.0) -> threading.Thread:
    """Spark skips foreachBatch when no data arrives, so liveness is reported from a separate thread."""
    def beat():
        repo = repo_factory()
        while query.isActive:
            try:
                repo.write_health(status="running", query_id=query.id)
            except Exception as exc:  # Redis hiccup must not kill the job
                log.warning("heartbeat failed", extra={"error": str(exc)})
            time.sleep(interval)
    th = threading.Thread(target=beat, daemon=True, name="heartbeat")
    th.start()
    return th
