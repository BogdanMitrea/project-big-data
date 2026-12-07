from dataclasses import replace

import pytest

from market_pipeline.config.settings import load_settings
from market_pipeline.storage.redis_repository import RedisRepository

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("require_redis")]


def test_redis_write_and_read():
    repo = RedisRepository.from_settings(replace(load_settings().redis, db=14))   # isolated DB
    repo.delete_all()
    r = {"window_start_epoch": 0, "window_end_epoch": 604800, "latest_price": 12.5, "window_price_change_pct": 0.1,
         "window_volume": 99.0, "event_count": 3, "anomaly_detected": False, "bar_volume": 33.0,
         "bar_anomaly": False, "baseline_mean_volume": None, "event_ts_epoch": 86400.0}
    repo.write_result("TEST", r)
    repo.write_result("TEST", r)  # idempotent
    assert repo.get_metrics("TEST")["latest_price"] == 12.5 and len(repo.get_series("TEST")) == 1
    repo.delete_all()
