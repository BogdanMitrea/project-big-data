import fakeredis
import pytest

from market_pipeline.storage.redis_repository import ALERTS_KEY, SERIES_MAX, RedisRepository, k_metrics

DAY = 86400


def result(ts, price=100.0, vol=10.0, anomaly=False, wstart=0, count=1):
    return {"window_start_epoch": wstart, "window_end_epoch": wstart + 7 * DAY, "latest_price": price,
            "window_price_change_pct": 0.01, "window_volume": vol, "event_count": count,
            "anomaly_detected": anomaly, "bar_volume": vol, "bar_anomaly": anomaly,
            "baseline_mean_volume": 5.0 if anomaly else None, "event_ts_epoch": ts, "ingestion_ts_epoch": ts + 5}


@pytest.fixture()
def repo():
    return RedisRepository(fakeredis.FakeRedis(decode_responses=True))


def test_write_then_read_latest_metrics(repo):
    repo.write_result("AAPL", result(1_700_000_000, price=150.5))
    m = repo.get_metrics("AAPL")
    assert m["latest_price"] == 150.5 and m["symbol"] == "AAPL" and m["event_count"] == 1
    assert m["window_start"].endswith("Z") and "_event_ts_epoch" not in m
    assert repo.get_latest("AAPL")["price"] == 150.5
    assert repo.symbols() == ["AAPL"]


def test_missing_values_handled_cleanly(repo):
    assert repo.get_metrics("NOPE") is None and repo.get_latest("NOPE") is None
    assert repo.get_series("NOPE") == [] and repo.get_recent_alerts() == [] and repo.get_health() == {}
    assert repo.get_all_metrics() == []


def test_writes_are_idempotent(repo):
    for _ in range(3):
        repo.write_result("AAPL", result(1_700_000_000, anomaly=True))
    assert len(repo.get_series("AAPL")) == 1
    assert len(repo.get_recent_alerts()) == 1
    assert repo._r.zcard(ALERTS_KEY) == 1


def test_latest_never_moves_backwards(repo):
    repo.write_result("AAPL", result(2_000_000_000, price=200.0))
    repo.write_result("AAPL", result(1_000_000_000, price=100.0))   # older event reprocessed
    assert repo.get_metrics("AAPL")["latest_price"] == 200.0
    assert [p["p"] for p in repo.get_series("AAPL")] == [100.0, 200.0]  # series still ordered by event time


def test_series_capped_and_alerts_ordered(repo):
    for i in range(SERIES_MAX + 20):
        repo.write_result("X", result(1_000_000 + i, price=1 + i))
    assert len(repo.get_series("X", n=10_000)) == SERIES_MAX
    repo.write_result("X", result(5_000_000, anomaly=True))
    repo.write_result("X", result(6_000_000, anomaly=True))
    assert [a["alert_id"] for a in repo.get_recent_alerts()] == ["X-6000000", "X-5000000"]


def test_ttl_applied_and_health_roundtrip():
    r = fakeredis.FakeRedis(decode_responses=True)
    repo = RedisRepository(r, ttl_seconds=100)
    repo.write_result("A", result(1))
    assert 0 < r.ttl(k_metrics("A")) <= 100
    repo.write_health(batches=3, last_event="x", ignored=None)
    repo.incr_health("batches")
    h = repo.get_health()
    assert h["batches"] == "4" and "heartbeat" in h and "ignored" not in h
    assert 0 < r.ttl("pipeline:health") <= 300


def test_delete_all(repo):
    repo.write_result("A", result(1))
    assert repo.delete_all() > 0 and repo.get_metrics("A") is None
