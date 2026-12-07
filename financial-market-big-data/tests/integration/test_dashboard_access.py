import pytest

from market_pipeline.config.settings import load_settings
from market_pipeline.dashboard import data_access as da

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("require_redis", "require_minio")]


def test_live_and_history_access_against_real_services():
    s = load_settings()
    snap = da.load_live(da.redis_repo(s))          # real Redis (live data written by the streaming job)
    assert snap.metrics.empty or {"symbol", "latest_price", "window_start"} <= set(snap.metrics.columns)
    h = da.load_history(s)                          # real MinIO (latest batch run)
    assert h == {} or (not h["daily_metrics"].empty and not h["risk_summary"].empty)


def test_unavailable_redis_gives_service_error():
    import redis
    from dataclasses import replace
    from market_pipeline.storage.redis_repository import RedisRepository
    bad = RedisRepository(redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2, decode_responses=True))
    with pytest.raises(da.ServiceUnavailable, match="Redis"):
        da.load_live(bad)
