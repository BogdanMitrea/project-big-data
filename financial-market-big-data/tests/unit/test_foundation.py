import json
import logging

import pytest

from market_pipeline.common.logging import JsonFormatter
from market_pipeline.common.metrics import Counters
from market_pipeline.common.time_utils import to_iso, to_utc
from market_pipeline.config.settings import ConfigError, load_settings
from market_pipeline.ingestion.event_validator import DuplicateDetector, filter_valid, validate_event


def good_event(**kw):
    ev = {
        "event_id": "sample-000001", "symbol": "AAPL",
        "event_timestamp": "2026-10-09T14:30:00Z", "ingestion_timestamp": "2026-10-09T14:30:02Z",
        "source": "historical_replay", "event_type": "price_bar", "price": 245.32, "volume": 125000,
    }
    ev.update(kw)
    return ev


# ---- schema validation / invalid record handling ----
def test_valid_event_passes():
    assert validate_event(good_event()) == []


@pytest.mark.parametrize("override", [
    {"price": 0}, {"price": -1.0}, {"volume": -5}, {"symbol": ""}, {"event_id": ""},
    {"event_timestamp": "2026-10-09 14:30:00"}, {"price": "12"}, {"price": float("nan")},
    {"volume": float("inf")}, {"price": True},
])
def test_invalid_events_rejected(override):
    assert validate_event(good_event(**override)) != []


def test_missing_field_rejected():
    ev = good_event()
    del ev["symbol"]
    assert validate_event(ev) != []


def test_zero_volume_allowed():
    assert validate_event(good_event(volume=0)) == []


def test_filter_valid_counts_invalid_and_duplicates():
    c = Counters()
    evs = [good_event(), good_event(event_id="b", price=-1), good_event(), good_event(event_id="c")]
    out = list(filter_valid(evs, c, DuplicateDetector()))
    assert [e["event_id"] for e in out] == ["sample-000001", "c"]
    assert (c.get("valid"), c.get("invalid"), c.get("duplicate")) == (2, 1, 1)


def test_duplicate_detector_bounded():
    d = DuplicateDetector(max_size=2)
    assert not d.is_duplicate("a") and not d.is_duplicate("b") and not d.is_duplicate("c")
    assert not d.is_duplicate("a")  # evicted, bounded memory
    assert d.is_duplicate("c")


# ---- timestamp normalization ----
def test_timestamp_normalization():
    assert to_iso("2026-10-09T17:30:00+03:00") == "2026-10-09T14:30:00Z"
    assert to_iso("2026-10-09T14:30:00") == "2026-10-09T14:30:00Z"
    assert to_utc("2026-10-09T14:30:00Z").utcoffset().total_seconds() == 0


# ---- config ----
def test_settings_load_defaults():
    s = load_settings()
    assert s.kafka.market_topic == "market-events"
    assert "AAPL" in s.data.symbols


def test_env_override_and_clear_error(monkeypatch):
    monkeypatch.setenv("SYMBOLS", "aapl, msft")
    assert load_settings().data.symbols == ["AAPL", "MSFT"]
    monkeypatch.setenv("REPLAY_EVENTS_PER_SECOND", "-3")
    with pytest.raises(ConfigError, match="REPLAY_EVENTS_PER_SECOND"):
        load_settings()


def test_missing_credentials_reported_clearly(monkeypatch):
    monkeypatch.delenv("MINIO_ACCESS_KEY", raising=False)
    monkeypatch.delenv("MINIO_SECRET_KEY", raising=False)
    with pytest.raises(ConfigError, match="MINIO_ACCESS_KEY"):
        load_settings().minio_credentials()


def test_no_hardcoded_credentials_in_config():
    s = load_settings()
    assert not hasattr(s.minio, "secret_key")


# ---- logging ----
def test_json_log_format():
    rec = logging.LogRecord("x", logging.INFO, "f", 1, "hello %s", ("w",), None)
    rec.event_id = "e1"
    out = json.loads(JsonFormatter().format(rec))
    assert out["msg"] == "hello w" and out["event_id"] == "e1" and out["level"] == "INFO"
