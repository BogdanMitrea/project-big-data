"""Dashboard data access (no Streamlit import): live data from Redis, history from processed Parquet in MinIO.

Every function returns plain data or raises ServiceUnavailable with a user-readable message, so the UI
never shows a raw stack trace.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd

from market_pipeline.common.time_utils import to_utc
from market_pipeline.config.settings import ConfigError, Settings
from market_pipeline.storage.object_store import ObjectStore
from market_pipeline.storage.redis_repository import RedisRepository, RedisUnavailable

PROCESSED = "processed"


class ServiceUnavailable(Exception):
    def __init__(self, service: str, detail: str):
        super().__init__(f"{service} is unavailable: {detail}")
        self.service, self.detail = service, detail


def redis_repo(settings: Settings) -> RedisRepository:
    return RedisRepository.from_settings(settings.redis)


@dataclass
class LiveSnapshot:
    metrics: pd.DataFrame
    alerts: pd.DataFrame
    health: dict


def load_live(repo: RedisRepository, alerts_limit: int = 50) -> LiveSnapshot:
    try:
        repo.ping()
        metrics = pd.DataFrame(repo.get_all_metrics())
        alerts = pd.DataFrame(repo.get_recent_alerts(alerts_limit))
        return LiveSnapshot(metrics, alerts, repo.get_health())
    except RedisUnavailable as exc:
        raise ServiceUnavailable("Redis (speed layer)", exc.args[0]) from exc


def load_series(repo: RedisRepository, symbol: str, n: int = 250) -> pd.DataFrame:
    try:
        pts = repo.get_series(symbol, n)
    except RedisUnavailable as exc:
        raise ServiceUnavailable("Redis (speed layer)", exc.args[0]) from exc
    df = pd.DataFrame(pts)
    if df.empty:
        return pd.DataFrame(columns=["time", "price", "volume"])
    out = pd.DataFrame({"time": pd.to_datetime(df["t"], utc=True), "price": df["p"], "volume": df["v"]})
    return latest_segment(out.sort_values("time").reset_index(drop=True))


def latest_segment(series: pd.DataFrame, gap_factor: float = 10.0) -> pd.DataFrame:
    """Keep only the newest contiguous run of points, so a chart never draws a line across a long gap.

    A gap is a step larger than `gap_factor` x the median spacing: for 1-minute bars that is the overnight
    gap between sessions; for daily bars weekends and holidays stay inside the run.
    """
    if len(series) < 3:
        return series
    steps = series["time"].diff()
    median = steps.median()
    breaks = series.index[steps > median * gap_factor]
    return series.loc[breaks[-1]:].reset_index(drop=True) if len(breaks) else series


def freshness(health: dict, now: datetime | None = None) -> dict:
    """Pipeline status: heartbeat age (is the streaming job alive?) and data age (event time lag)."""
    now = now or datetime.now(timezone.utc)
    hb = health.get("heartbeat")
    out = {"alive": False, "heartbeat_age_s": None, "last_event_timestamp": health.get("last_event_timestamp"),
           "latency_s": health.get("last_processing_latency_seconds")}
    if hb:
        age = (now - to_utc(hb)).total_seconds()
        out.update(heartbeat_age_s=age, alive=age < 60)
    return out


def _store(settings: Settings) -> ObjectStore:
    try:
        return ObjectStore.from_settings(settings)
    except ConfigError as exc:
        raise ServiceUnavailable("MinIO (data lake)", str(exc)) from exc


def load_manifest(settings: Settings, store: ObjectStore | None = None) -> dict | None:
    """Manifest of the latest complete batch run (small JSON, cheap to read), or None before the first run."""
    store = store or _store(settings)
    try:
        if not store.exists(f"{PROCESSED}/_latest.json"):
            return None
        return json.loads(store.get_bytes(f"{PROCESSED}/_latest.json"))
    except Exception as exc:  # network / S3 errors
        raise ServiceUnavailable("MinIO (data lake)", str(exc)) from exc


def load_run(settings: Settings, run_id: str, store: ObjectStore | None = None) -> dict:
    """The three result datasets of one batch run (immutable once written, so safe to cache by run_id)."""
    store = store or _store(settings)
    try:
        return {name: store.read_parquet_prefix(f"{PROCESSED}/dataset={name}/run_id={run_id}/")
                for name in ("daily_metrics", "risk_summary", "correlations", "fundamentals")}  # last is optional
    except Exception as exc:
        raise ServiceUnavailable("MinIO (data lake)", str(exc)) from exc


def load_history(settings: Settings, store: ObjectStore | None = None) -> dict:
    """Latest complete batch run: {'manifest', 'daily_metrics', 'risk_summary', 'correlations'}.
    Returns {} if the batch job has not run yet."""
    store = store or _store(settings)
    manifest = load_manifest(settings, store)
    if not manifest:
        return {}
    return {"manifest": manifest, **load_run(settings, manifest["run_id"], store)}


def reachable(address: str, default_port: int) -> bool:
    """TCP check used for the status bar (e.g. Kafka 'kafka:9092')."""
    import socket
    host, _, port = address.split(",")[0].rpartition(":")
    try:
        with socket.create_connection((host or address, int(port or default_port)), timeout=1):
            return True
    except (OSError, ValueError):
        return False


def indexed_performance(daily: pd.DataFrame, symbols: list[str]) -> pd.DataFrame:
    """Close prices rebased to 100 at each symbol's first common date (comparable on one axis)."""
    d = daily[daily["symbol"].isin(symbols)].copy()
    if d.empty:
        return d
    d["trade_date"] = pd.to_datetime(d["trade_date"])
    start = d.groupby("symbol")["trade_date"].min().max()
    d = d[d["trade_date"] >= start].sort_values(["symbol", "trade_date"])
    d["indexed"] = d.groupby("symbol")["close"].transform(lambda s: 100 * s / s.iloc[0])
    return d


def window_label(start: str, end: str) -> str:
    """Dates for multi-day windows, times for windows within one day (e.g. 30-minute windows)."""
    if start[:10] == end[:10] or end[11:16] == "00:00" and (pd.Timestamp(end) - pd.Timestamp(start)).days == 0:
        return f"{start[11:16]} → {end[11:16]}"
    return f"{start[:10]} → {end[:10]}"
