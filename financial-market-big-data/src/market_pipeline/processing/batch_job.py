"""PySpark batch job: raw Parquet archive -> historical analytics Parquet.

Output layout (never overwrites a previous run):
  processed/dataset=<name>/run_id=<run_id>/part-*.parquet
  processed/_latest.json   <- written LAST, atomically points readers at the newest complete run
A failed run leaves the previous `_latest.json` (and its data) untouched.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from market_pipeline.common.logging import get_logger
from market_pipeline.config.settings import Settings
from market_pipeline.processing.analytics import compute_all, fundamentals_metrics
from market_pipeline.processing.spark_session import get_spark
from market_pipeline.storage.object_store import ObjectStore

log = get_logger(__name__)

PROCESSED_PREFIX = "processed"
LATEST_KEY = f"{PROCESSED_PREFIX}/_latest.json"
DEFAULT_SOURCES = ["historical_replay"]


def _default_fundamentals_uri(settings: Settings, input_uri: str) -> str:
    """The SEC EDGAR dataset in MinIO, if it has been loaded ("" otherwise, e.g. for local test input)."""
    if not input_uri.startswith("s3a://"):
        return ""
    try:
        if ObjectStore.from_settings(settings).exists(settings.company.lake_key):
            return f"s3a://{settings.minio.bucket}/{settings.company.lake_key}"
    except Exception as exc:  # fundamentals are optional: never fail the price analytics because of them
        log.warning("could not check for company fundamentals", extra={"error": str(exc)})
    return ""


def run_batch(settings: Settings, input_uri: str | None = None, output_uri: str | None = None,
              run_id: str | None = None, update_pointer: bool = True,
              sources: list[str] | None = None, fundamentals_uri: str | None = None) -> dict:
    """Run the job. Returns the run manifest (also written next to the outputs)."""
    bucket = settings.minio.bucket
    input_uri = input_uri or f"s3a://{bucket}/raw/"
    output_uri = (output_uri or f"s3a://{bucket}/{PROCESSED_PREFIX}").rstrip("/")
    run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    t0 = time.monotonic()
    spark = get_spark("batch-historical-analytics", settings)
    try:
        events = spark.read.option("recursiveFileLookup", "true").parquet(input_uri)
        sources = sources or DEFAULT_SOURCES
        if "source" in events.columns:  # never mix synthetic and real data in one analysis
            events = events.filter(F.col("source").isin(sources))
        n_in = events.count()
        if n_in == 0:
            raise RuntimeError(f"No input events found under {input_uri}; archive some data first.")
        a = settings.analytics
        results = compute_all(events, a.volatility_window, a.volatility_min_periods)
        fund_uri = fundamentals_uri if fundamentals_uri is not None else _default_fundamentals_uri(settings, input_uri)
        n_fund = 0
        if fund_uri:  # third source (SEC EDGAR), joined with the price history when it has been loaded
            fund = spark.read.parquet(fund_uri)
            n_fund = fund.count()
            if n_fund:
                results["fundamentals"] = fundamentals_metrics(fund, results["daily_metrics"])
        counts = {}
        for name, df in results.items():
            path = f"{output_uri}/dataset={name}/run_id={run_id}"
            df.coalesce(1).write.mode("overwrite").parquet(path)  # overwrite only THIS run's folder
            counts[name] = spark.read.parquet(path).count()
        fingerprint = events.agg(F.count("*").alias("n"), F.countDistinct("event_id").alias("distinct_ids"),
                                 F.sum("price").alias("sum_price")).first()
        manifest = {
            "run_id": run_id, "input": input_uri, "sources": sources, "input_rows": n_in,
            "input_distinct_event_ids": fingerprint["distinct_ids"],
            "input_price_checksum": round(float(fingerprint["sum_price"]), 6),
            "outputs": counts, "company_records": n_fund, "volatility_window": a.volatility_window,
            "volatility_min_periods": a.volatility_min_periods,
            "duration_seconds": round(time.monotonic() - t0, 2),
            "completed_at": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        spark.stop()
    if output_uri.startswith("s3a://") and update_pointer:
        store = ObjectStore.from_settings(settings)
        prefix = output_uri.split(f"s3a://{bucket}/", 1)[1]
        store.put_bytes(f"{prefix}/runs/{run_id}.json", json.dumps(manifest).encode())
        store.put_bytes(f"{prefix}/_latest.json", json.dumps(manifest).encode())
    log.info("batch job complete", extra=manifest)
    return manifest
