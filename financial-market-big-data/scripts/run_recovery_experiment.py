#!/usr/bin/env python3
"""Recovery experiment: SIGKILL the streaming job mid-stream, restart it, measure the outcome.

Runs on the HOST against an isolated Compose project (`market-exp`, own volumes, torn down afterwards).
The main stack must be stopped first (shared host ports):  python dev.py down  (or: make down)
Measures: restart_duration (start -> heartbeat), recovery_duration (start -> all results visible),
missing_results, duplicate_results (sink writes beyond unique results) and result correctness.
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
    if "=" in line and not line.startswith("#"):
        k, v = line.split("=", 1)
        os.environ.setdefault(k, v)

from market_pipeline.common.logging import configure_logging  # noqa: E402
from market_pipeline.config.settings import load_settings  # noqa: E402
from market_pipeline.dashboard.data_access import freshness  # noqa: E402
from market_pipeline.ingestion.kafka_producer import MarketEventPublisher  # noqa: E402
from market_pipeline.processing.stream_logic import StreamConfig, SymbolState, apply_event  # noqa: E402
from market_pipeline.sources.historical_source import load_dataset  # noqa: E402
from market_pipeline.sources.replay_source import ReplaySource  # noqa: E402
from market_pipeline.storage.redis_repository import RedisRepository, k_series  # noqa: E402

C = ["docker", "compose", "-p", "market-exp"]
SERVICES = ["kafka", "redis", "minio", "topics-init", "streaming-job"]


def sh(args, check=True):
    return subprocess.run(args, cwd=ROOT, check=check, capture_output=True, text=True)


def wait(fn, what, timeout=300, every=0.25):
    end = time.time() + timeout
    while time.time() < end:
        try:
            v = fn()
            if v:
                return v
        except Exception:
            pass
        time.sleep(every)
    raise TimeoutError(what)


def one_run(n_events, rate, kill_fraction, repeat):
    s = load_settings()
    sh(C + ["--profile", "app", "down", "-v"], check=False)
    sh([sys.executable, "dev.py", "images"])
    sh(C + ["--profile", "app", "up", "-d"] + SERVICES)
    repo = RedisRepository.from_settings(s.redis)
    wait(lambda: repo.ping() and freshness(repo.get_health())["alive"], "streaming job alive", 240)
    repo.delete_all()

    src = ReplaySource(load_dataset(s.data.historical_path), max_events=n_events)
    a = s.analytics
    cfg = StreamConfig(a.stream_window_seconds, a.anomaly_volume_multiplier, a.anomaly_baseline_events, a.anomaly_min_baseline)
    exp = {}
    for ev in ReplaySource(load_dataset(s.data.historical_path), max_events=n_events).events():
        st = exp.setdefault(ev["symbol"], SymbolState())
        import pandas as pd
        apply_event(st, pd.Timestamp(ev["event_timestamp"]).timestamp(), ev["price"], ev["volume"], cfg)

    pub = MarketEventPublisher(s.kafka, dedupe=False)
    prod = threading.Thread(target=lambda: pub.publish_stream(src.events(), rate))
    t_prod = time.time()
    prod.start()
    wait(lambda: repo.get_counters().get("results_written", 0) >= kill_fraction * n_events, "kill threshold", 120, 0.05)
    written_at_kill = repo.get_counters().get("results_written", 0)
    t_kill = time.time()
    sh(["docker", "kill", "-s", "KILL", "market-exp-streaming-job-1"])
    prod.join()
    pub.close()
    t_prod_end = time.time()
    # let downtime last until production is finished (so the backlog is non-trivial)
    t_restart = time.time()
    sh(C + ["start", "streaming-job"])
    hb_before = repo.get_health().get("heartbeat")
    wait(lambda: repo.get_health().get("heartbeat") not in (None, hb_before), "heartbeat after restart", 240, 0.1)
    t_alive = time.time()

    def complete():
        return sum(repo._r.zcard(k_series(sym)) for sym in exp) >= n_events
    wait(complete, "all results visible", 300, 0.1)
    t_done = time.time()
    time.sleep(3)  # allow any in-flight duplicate re-writes to land before counting

    unique = sum(repo._r.zcard(k_series(sym)) for sym in exp)
    written = repo.get_counters().get("results_written", 0)
    correct = all(
        (m := repo.get_metrics(sym)) and m["event_count"] == st.event_count and
        abs(m["window_volume"] - st.window_volume) < 1e-6 for sym, st in exp.items())
    res = {
        "repeat": repeat, "events": n_events, "events_per_second": rate, "kill_signal": "SIGKILL",
        "results_written_at_kill": written_at_kill, "downtime_seconds": round(t_restart - t_kill, 2),
        "restart_duration_seconds": round(t_alive - t_restart, 2),
        "recovery_duration_seconds": round(t_done - t_restart, 2),
        "unique_results": unique, "missing_results": n_events - unique,
        "sink_writes_total": written, "duplicate_results": max(0, written - unique),
        "final_state_matches_uninterrupted_computation": bool(correct),
    }
    print(json.dumps(res))
    return res


def main():
    configure_logging("WARNING")
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--events", type=int, default=5000, help="<= 600 per symbol so the capped Redis series stays complete")
    ap.add_argument("--rate", type=float, default=1000)
    ap.add_argument("--kill-fraction", type=float, default=0.4)
    a = ap.parse_args()
    started = time.time()
    results = []
    try:
        for i in range(a.repeats):
            results.append(one_run(a.events, a.rate, a.kill_fraction, i))
    finally:
        sh(C + ["--profile", "app", "down", "-v"], check=False)
    exp_id = f"recovery-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    ds = load_settings().data.historical_path
    import hashlib
    doc = {"experiment_id": exp_id, "timestamp": datetime.now(timezone.utc).isoformat(),
           "dataset_version": hashlib.sha256(ds.read_bytes()).hexdigest()[:12], "event_rate": a.rate,
           "event_count": a.events, "kafka_partition_count": 3, "variable": "restart_streaming_processor",
           "spark_configuration": {"master": "local[*]", "state_partitions": 4, "trigger_seconds": 1.0,
                                   "max_offsets_per_trigger": 20000, "checkpoint": "docker volume spark-checkpoints"},
           "execution_duration_seconds": round(time.time() - started, 1), "results_file": f"{exp_id}.json",
           "results": results}
    out = ROOT / "reports" / "experiments" / f"{exp_id}.json"
    out.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    print("saved", out)


if __name__ == "__main__":
    main()
