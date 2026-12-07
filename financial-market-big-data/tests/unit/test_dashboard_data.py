from datetime import datetime, timedelta, timezone

import pandas as pd

from market_pipeline.dashboard.data_access import freshness, indexed_performance, latest_segment


def test_freshness_alive_and_stale():
    now = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    ok = freshness({"heartbeat": (now - timedelta(seconds=5)).isoformat()}, now)
    stale = freshness({"heartbeat": (now - timedelta(minutes=10)).isoformat()}, now)
    assert ok["alive"] and not stale["alive"] and ok["heartbeat_age_s"] == 5
    assert freshness({}, now) == {"alive": False, "heartbeat_age_s": None, "last_event_timestamp": None, "latency_s": None}


def test_indexed_performance_rebases_to_100_on_common_start():
    d = pd.DataFrame({"symbol": ["A", "A", "A", "B", "B"],
                      "trade_date": ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-02", "2024-01-03"],
                      "close": [10.0, 20.0, 30.0, 5.0, 10.0]})
    out = indexed_performance(d, ["A", "B"])
    assert out[out.symbol == "A"]["indexed"].tolist() == [100.0, 150.0]   # rebased at 2024-01-02
    assert out[out.symbol == "B"]["indexed"].tolist() == [100.0, 200.0]
    assert indexed_performance(d, ["ZZ"]).empty


def test_latest_segment_drops_older_session_after_long_gap():
    old = pd.date_range("2026-10-13 19:50", periods=10, freq="min", tz="UTC")
    new = pd.date_range("2026-10-29 19:30", periods=20, freq="min", tz="UTC")
    s = pd.DataFrame({"time": old.append(new), "price": 1.0, "volume": 1.0})
    out = latest_segment(s)
    assert len(out) == 20 and out["time"].min() == new[0]


def test_latest_segment_keeps_weekends_in_daily_bars():
    days = pd.bdate_range("2026-01-05", periods=40, tz="UTC")
    s = pd.DataFrame({"time": days, "price": 1.0, "volume": 1.0})
    assert len(latest_segment(s)) == 40


def test_window_label():
    from market_pipeline.dashboard.data_access import window_label
    assert window_label("2026-10-29T19:30:00Z", "2026-10-29T20:00:00Z") == "19:30 → 20:00"
    assert window_label("2026-10-08T00:00:00Z", "2026-10-15T00:00:00Z") == "2026-10-08 → 2026-10-15"
