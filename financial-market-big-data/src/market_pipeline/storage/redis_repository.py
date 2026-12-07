"""All Redis access lives here (speed layer). Nothing else imports `redis`.

Key conventions
  market:latest:{symbol}    JSON  latest observation (price, volume, event/ingestion time)      TTL
  market:metrics:{symbol}   JSON  latest processed metrics (schemas/market_metrics.schema.json)  TTL
  market:series:{symbol}    ZSET  recent bars, score = event time (epoch s), member = JSON       capped
  market:alerts:recent      ZSET  recent volume-anomaly alerts, score = event time, JSON member  capped
  market:symbols            SET   symbols seen
  pipeline:health           HASH  streaming-job heartbeat/counters                              short TTL

Idempotency: every write is keyed by the logical result (symbol / event time). Re-writing the same
result yields the same Redis state, and `latest`/`metrics` never move backwards in event time, so
reprocessing a micro-batch after a restart (at-least-once) is harmless.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Iterable

import redis

from market_pipeline.common.time_utils import to_iso
from market_pipeline.config.settings import RedisSettings

SERIES_MAX = 600
ALERTS_MAX = 200
DEFAULT_TTL = 24 * 3600
HEALTH_TTL = 300


def k_latest(sym: str) -> str: return f"market:latest:{sym}"
def k_metrics(sym: str) -> str: return f"market:metrics:{sym}"
def k_series(sym: str) -> str: return f"market:series:{sym}"
ALERTS_KEY = "market:alerts:recent"
SYMBOLS_KEY = "market:symbols"
HEALTH_KEY = "pipeline:health"
COUNTERS_KEY = "pipeline:counters"  # no TTL: cumulative sink counters (results_written, ...)


def _iso(epoch: float) -> str:
    return to_iso(datetime.fromtimestamp(epoch, tz=timezone.utc))


class RedisUnavailable(Exception):
    """Raised for connectivity problems so callers (dashboard) can show a useful message."""


class RedisRepository:
    def __init__(self, client: "redis.Redis", ttl_seconds: int = DEFAULT_TTL):
        self._r = client
        self._ttl = ttl_seconds

    @classmethod
    def from_settings(cls, cfg: RedisSettings, ttl_seconds: int = DEFAULT_TTL) -> "RedisRepository":
        return cls(redis.Redis(host=cfg.host, port=cfg.port, db=cfg.db, decode_responses=True, socket_connect_timeout=2,
                               socket_timeout=2), ttl_seconds)

    # ---- writes ----
    def write_result(self, symbol: str, r: dict[str, Any], processing_ts: datetime | None = None) -> None:
        """Persist one per-event streaming result: series point, latest, metrics, optional alert."""
        processing_ts = processing_ts or datetime.now(timezone.utc)
        ev_epoch = float(r["event_ts_epoch"])
        pipe = self._r.pipeline()
        point = json.dumps({"t": _iso(ev_epoch), "p": r["latest_price"], "v": r["bar_volume"]}, separators=(",", ":"))
        pipe.zadd(k_series(symbol), {point: ev_epoch})
        pipe.zremrangebyrank(k_series(symbol), 0, -(SERIES_MAX + 1))
        pipe.sadd(SYMBOLS_KEY, symbol)
        if r.get("bar_anomaly"):
            alert = {"symbol": symbol, "event_timestamp": _iso(ev_epoch), "volume": r["bar_volume"],
                     "baseline_mean_volume": r.get("baseline_mean_volume"), "price": r["latest_price"],
                     "alert_id": f"{symbol}-{int(ev_epoch)}"}
            pipe.zadd(ALERTS_KEY, {json.dumps(alert, separators=(",", ":"), sort_keys=True): ev_epoch})
            pipe.zremrangebyrank(ALERTS_KEY, 0, -(ALERTS_MAX + 1))
        pipe.execute()

        # latest/metrics only move forward in event time
        prev = self._r.get(k_metrics(symbol))
        if prev and json.loads(prev).get("_event_ts_epoch", -1) > ev_epoch:
            return
        metrics = {
            "symbol": symbol, "window_start": _iso(r["window_start_epoch"]), "window_end": _iso(r["window_end_epoch"]),
            "latest_price": r["latest_price"], "window_price_change_pct": r["window_price_change_pct"],
            "window_volume": r["window_volume"], "event_count": int(r["event_count"]),
            "anomaly_detected": bool(r["anomaly_detected"]), "processing_timestamp": to_iso(processing_ts),
            "latest_event_timestamp": _iso(ev_epoch), "_event_ts_epoch": ev_epoch,
        }
        if r.get("ingestion_ts_epoch") is not None:
            metrics["latest_ingestion_timestamp"] = _iso(r["ingestion_ts_epoch"])
        latest = {"symbol": symbol, "price": r["latest_price"], "volume": r["bar_volume"],
                  "event_timestamp": _iso(ev_epoch), "processing_timestamp": to_iso(processing_ts)}
        pipe = self._r.pipeline()
        pipe.set(k_metrics(symbol), json.dumps(metrics), ex=self._ttl)
        pipe.set(k_latest(symbol), json.dumps(latest), ex=self._ttl)
        pipe.execute()

    def write_health(self, **fields: Any) -> None:
        mapping = {k: str(v) for k, v in fields.items() if v is not None}
        mapping["heartbeat"] = to_iso(datetime.now(timezone.utc))
        pipe = self._r.pipeline()
        pipe.hset(HEALTH_KEY, mapping=mapping)
        pipe.expire(HEALTH_KEY, HEALTH_TTL)
        pipe.execute()

    def incr_health(self, field: str, n: int = 1) -> None:
        self._r.hincrby(HEALTH_KEY, field, n)
        self._r.expire(HEALTH_KEY, HEALTH_TTL)

    def incr_counter(self, name: str, n: int = 1) -> None:
        self._r.hincrby(COUNTERS_KEY, name, n)

    def get_counters(self) -> dict[str, int]:
        return {k: int(v) for k, v in (self._guard(lambda: self._r.hgetall(COUNTERS_KEY)) or {}).items()}

    def delete_all(self) -> int:
        keys = list(self._r.scan_iter("market:*")) + [HEALTH_KEY, COUNTERS_KEY]
        return self._r.delete(*keys) if keys else 0

    # ---- reads (missing values handled: return None / empty) ----
    def _guard(self, fn):
        try:
            return fn()
        except redis.RedisError as exc:
            raise RedisUnavailable(str(exc)) from exc

    def ping(self) -> bool:
        return bool(self._guard(self._r.ping))

    def symbols(self) -> list[str]:
        return sorted(self._guard(lambda: self._r.smembers(SYMBOLS_KEY)))

    def get_metrics(self, symbol: str) -> dict | None:
        raw = self._guard(lambda: self._r.get(k_metrics(symbol)))
        if not raw:
            return None
        d = json.loads(raw)
        d.pop("_event_ts_epoch", None)
        return d

    def get_latest(self, symbol: str) -> dict | None:
        raw = self._guard(lambda: self._r.get(k_latest(symbol)))
        return json.loads(raw) if raw else None

    def get_all_metrics(self, symbols: Iterable[str] | None = None) -> list[dict]:
        out = [self.get_metrics(s) for s in (symbols or self.symbols())]
        return [m for m in out if m]

    def get_series(self, symbol: str, n: int = 250) -> list[dict]:
        raw = self._guard(lambda: self._r.zrange(k_series(symbol), -n, -1))
        return [json.loads(x) for x in raw]

    def get_recent_alerts(self, n: int = 50) -> list[dict]:
        raw = self._guard(lambda: self._r.zrevrange(ALERTS_KEY, 0, n - 1))
        return [json.loads(x) for x in raw]

    def get_health(self) -> dict:
        return self._guard(lambda: self._r.hgetall(HEALTH_KEY)) or {}
