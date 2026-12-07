"""End-to-end acceptance test (plan section 9.3). Starts a CLEAN, isolated Compose project
(`market-acc`, own volumes), runs the whole pipeline on the deterministic sample dataset, tears it down.

Requires the main stack to be stopped first (shared host ports):  python dev.py down
Run:  python dev.py acceptance   (or: make acceptance)
"""
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import pytest

from market_pipeline.config.settings import load_settings
from market_pipeline.dashboard import data_access as da
from market_pipeline.sources.historical_source import load_dataset
from market_pipeline.sources.replay_source import SYNTHETIC, ReplaySource
from market_pipeline.storage.object_store import ObjectStore
from market_pipeline.storage.redis_repository import RedisRepository

ROOT = Path(__file__).resolve().parents[2]
PROJECT = ["docker", "compose", "-p", "market-acc"]
pytestmark = pytest.mark.acceptance


def sh(cmd, **kw):
    return subprocess.run(cmd, cwd=ROOT, check=True, capture_output=True, text=True, **kw)


def wait(fn, what, timeout=240, every=2):
    end, last = time.time() + timeout, None
    while time.time() < end:
        try:
            last = fn()
            if last:
                return last
        except Exception as exc:  # services still starting
            last = exc
        time.sleep(every)
    pytest.fail(f"timed out waiting for: {what} (last={last!r})")


@pytest.fixture(scope="module")
def stack():
    for port in (9094, 9000, 6379, 8501):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                pytest.fail(f"port {port} is in use - stop the main stack first (python dev.py down)")
    sh([sys.executable, "dev.py", "images"])  # build once; per-service --build races on the shared image tag
    # autopilot off: this test drives the pipeline itself and checks exact counts
    sh(PROJECT + ["--profile", "app", "up", "-d"], env={**os.environ, "AUTOPILOT": "0"})
    yield
    sh(PROJECT + ["--profile", "app", "--profile", "tools", "down", "-v"])


def test_full_pipeline(stack):
    s = load_settings()
    # 1. known dataset
    df = load_dataset(s.data.sample_path)
    events = list(ReplaySource(df, **SYNTHETIC).events())
    ids = {e["event_id"] for e in events}
    last_ts = max(e["event_timestamp"] for e in events)
    assert len(events) == 2600

    # 2. services started (compose waited for health of kafka/minio/redis; check dashboard + redis)
    repo = RedisRepository.from_settings(s.redis)
    wait(repo.ping, "redis")
    wait(lambda: da.freshness(repo.get_health())["alive"], "streaming job heartbeat", timeout=180)

    # 3. publish market events to Kafka
    out = sh(PROJECT + ["--profile", "tools", "run", "--rm", "replay", "python",
                        "scripts/replay_market_data.py", "--dataset", "sample", "--rate", "0"])
    assert json.loads(out.stdout.strip().splitlines()[-1])["published"] == 2600

    # 4. raw events archived in MinIO
    store = ObjectStore.from_settings(s)
    def archived():
        raw = store.read_parquet_prefix("raw/")
        return len(raw) > 0 and ids <= set(raw["event_id"])
    wait(archived, "all events archived in MinIO raw/")
    raw = store.read_parquet_prefix("raw/")
    assert {"open", "high", "low"} <= set(raw.columns)

    # 5+6. Spark Structured Streaming processed events -> Redis has latest metrics for every symbol
    def redis_ready():
        m = repo.get_all_metrics()
        return len(m) == 10 and all(x["latest_event_timestamp"] == last_ts for x in m) and m
    metrics = wait(redis_ready, "latest metrics for 10 symbols in Redis")
    assert all(x["processing_timestamp"] for x in metrics)

    # 7. batch job
    sh(PROJECT + ["--profile", "tools", "run", "--rm", "batch-job", "python3", "scripts/run_batch_job.py",
                  "--source", "synthetic_replay"])

    # 8. historical analytics saved; verify one against pandas
    h = da.load_history(s)
    assert len(h["risk_summary"]) == 10 and len(h["correlations"]) == 45
    a = df[df.symbol == "AAPL"].sort_values("timestamp").close.reset_index(drop=True)
    expected_dd = (a / a.cummax() - 1).min()
    got = float(h["risk_summary"].set_index("symbol").loc["AAPL", "max_drawdown"])
    assert got == pytest.approx(expected_dd, rel=1e-9)

    # 9+10. dashboard is up and shows BOTH live and historical data
    import urllib.request
    assert urllib.request.urlopen("http://localhost:8501/_stcore/health", timeout=5).status == 200
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(str(ROOT / "src/market_pipeline/dashboard/app.py"), default_timeout=90).run()
    assert not at.exception
    assert not at.error
    assert len(at.dataframe) >= 2          # live overview table + historical risk table
    infos = " ".join(i.value for i in at.info)
    assert "No batch results" not in infos and "no metrics yet" not in infos
