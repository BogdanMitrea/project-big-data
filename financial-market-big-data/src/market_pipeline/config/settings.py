"""Centralized configuration: config/app.yaml defaults, overridden by environment variables.

Secrets (MinIO credentials) have no default. They are only required when requested via
``Settings.minio_credentials()`` so offline components (e.g. unit tests) do not need them.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import yaml


class ConfigError(Exception):
    """Raised when configuration is missing or invalid."""


def project_root() -> Path:
    env = os.environ.get("PROJECT_ROOT")
    if env:
        return Path(env)
    # src/market_pipeline/config/settings.py -> project root is 4 levels up
    return Path(__file__).resolve().parents[3]


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise ConfigError(f"Config file not found: {path}")
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as exc:
        raise ConfigError(f"Invalid YAML in {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Config file {path} must contain a mapping at top level")
    return data


def _env(name: str, default: Any, cast: Callable[[str], Any] = str) -> Any:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return cast(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"Environment variable {name}={raw!r} is invalid: {exc}") from exc


def _csv(raw: str) -> list[str]:
    items = [s.strip().upper() for s in raw.split(",") if s.strip()]
    if not items:
        raise ValueError("expected a comma-separated list with at least one item")
    return items


def _positive_int(raw: str) -> int:
    v = int(raw)
    if v <= 0:
        raise ValueError("must be a positive integer")
    return v


def _positive_float(raw: str) -> float:
    v = float(raw)
    if v <= 0:
        raise ValueError("must be a positive number")
    return v


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    market_topic: str
    market_topic_partitions: int
    dead_letter_topic: str
    live_topic: str = "market-events-live"


@dataclass(frozen=True)
class MinioSettings:
    endpoint: str
    bucket: str


@dataclass(frozen=True)
class RedisSettings:
    host: str
    port: int
    db: int = 0
    live_db: int = 1


@dataclass(frozen=True)
class DataSettings:
    symbols: list[str]
    history_years: int
    historical_path: Path
    sample_path: Path


@dataclass(frozen=True)
class LiveSettings:
    poll_seconds: float = 60.0
    backfill_bars: int = 120


@dataclass(frozen=True)
class CompanySettings:
    # SEC fair-access policy: identify the client with a name and contact. Override with SEC_USER_AGENT.
    user_agent: str = "market-pipeline-student-project admin@example.org"
    fundamentals_path: Path = Path("data/input/company_fundamentals.parquet")
    years: int = 6
    lake_key: str = "reference/company_fundamentals/fundamentals.parquet"


@dataclass(frozen=True)
class ReplaySettings:
    events_per_second: float
    max_events: int | None


@dataclass(frozen=True)
class AnalyticsSettings:
    volatility_window: int
    volatility_min_periods: int
    stream_window_seconds: int
    anomaly_volume_multiplier: float
    anomaly_baseline_events: int
    anomaly_min_baseline: int


@dataclass(frozen=True)
class Settings:
    kafka: KafkaSettings
    minio: MinioSettings
    redis: RedisSettings
    data: DataSettings
    replay: ReplaySettings
    analytics: AnalyticsSettings
    live: LiveSettings = field(default_factory=LiveSettings)
    company: CompanySettings = field(default_factory=CompanySettings)
    root: Path = field(default_factory=project_root)

    def minio_credentials(self) -> tuple[str, str]:
        access = os.environ.get("MINIO_ACCESS_KEY")
        secret = os.environ.get("MINIO_SECRET_KEY")
        missing = [n for n, v in (("MINIO_ACCESS_KEY", access), ("MINIO_SECRET_KEY", secret)) if not v]
        if missing:
            raise ConfigError(
                f"Missing required environment variable(s): {', '.join(missing)}. "
                "Copy .env.example to .env and set them."
            )
        return access, secret  # type: ignore[return-value]


def load_settings(config_path: Path | None = None) -> Settings:
    root = project_root()
    cfg = _load_yaml(config_path or Path(os.environ.get("APP_CONFIG", root / "config" / "app.yaml")))
    try:
        k, m, r, d = cfg["kafka"], cfg["minio"], cfg["redis"], cfg["data"]
        rp, an = cfg["replay"], cfg["analytics"]
    except KeyError as exc:
        raise ConfigError(f"Config is missing required section: {exc.args[0]}") from exc

    def path(name: str, default: str) -> Path:
        p = Path(_env(name, default))
        return p if p.is_absolute() else root / p

    try:
        max_events = _env("REPLAY_MAX_EVENTS", rp.get("max_events"), _positive_int)
        return Settings(
            kafka=KafkaSettings(
                bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", k["bootstrap_servers"]),
                market_topic=_env("MARKET_TOPIC", k["market_topic"]),
                market_topic_partitions=_env("MARKET_TOPIC_PARTITIONS", k["market_topic_partitions"], _positive_int),
                dead_letter_topic=_env("DEAD_LETTER_TOPIC", k["dead_letter_topic"]),
                live_topic=_env("LIVE_MARKET_TOPIC", k.get("live_topic", "market-events-live")),
            ),
            minio=MinioSettings(
                endpoint=_env("MINIO_ENDPOINT", m["endpoint"]),
                bucket=_env("MINIO_BUCKET", m["bucket"]),
            ),
            redis=RedisSettings(
                host=_env("REDIS_HOST", r["host"]),
                port=_env("REDIS_PORT", r["port"], _positive_int),
                db=_env("REDIS_DB", r.get("db", 0), int),
                live_db=_env("LIVE_REDIS_DB", r.get("live_db", 1), int),
            ),
            data=DataSettings(
                symbols=_env("SYMBOLS", d["symbols"], _csv),
                history_years=_env("HISTORY_YEARS", d["history_years"], _positive_int),
                historical_path=path("HISTORICAL_DATA_PATH", d["historical_path"]),
                sample_path=path("SAMPLE_DATA_PATH", d["sample_path"]),
            ),
            replay=ReplaySettings(
                events_per_second=_env("REPLAY_EVENTS_PER_SECOND", rp["events_per_second"], _positive_float),
                max_events=max_events,
            ),
            analytics=AnalyticsSettings(
                volatility_window=_env("VOLATILITY_WINDOW", an["volatility_window"], _positive_int),
                volatility_min_periods=_env("VOLATILITY_MIN_PERIODS", an["volatility_min_periods"], _positive_int),
                stream_window_seconds=_env("STREAM_WINDOW_SECONDS", an["stream_window_seconds"], _positive_int),
                anomaly_volume_multiplier=_env("ANOMALY_VOLUME_MULTIPLIER", an["anomaly_volume_multiplier"], _positive_float),
                anomaly_baseline_events=_env("ANOMALY_BASELINE_EVENTS", an["anomaly_baseline_events"], _positive_int),
                anomaly_min_baseline=_env("ANOMALY_MIN_BASELINE", an["anomaly_min_baseline"], _positive_int),
            ),
            live=LiveSettings(
                poll_seconds=_env("LIVE_POLL_SECONDS", cfg.get("live", {}).get("poll_seconds", 60.0), _positive_float),
                backfill_bars=_env("LIVE_BACKFILL_BARS", cfg.get("live", {}).get("backfill_bars", 120), int),
            ),
            company=CompanySettings(
                user_agent=_env("SEC_USER_AGENT", cfg.get("company", {}).get("user_agent", CompanySettings.user_agent)),
                fundamentals_path=path("COMPANY_DATA_PATH", cfg.get("company", {}).get(
                    "fundamentals_path", "data/input/company_fundamentals.parquet")),
                years=_env("COMPANY_YEARS", cfg.get("company", {}).get("years", 6), _positive_int),
            ),
            root=root,
        )
    except KeyError as exc:
        raise ConfigError(f"Config is missing required key: {exc.args[0]}") from exc
