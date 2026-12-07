#!/usr/bin/env python3
"""Performance experiments (run inside the Spark container: `make experiments`).

Every result is MEASURED on this machine with the recorded workload/config; nothing is assumed.
Experiments: throughput_latency (event rate sweep), partitioning (Kafka partitions), batch_scaling.
Recovery is measured separately by scripts/run_recovery_experiment.py (needs to kill a container).
"""
import argparse
import hashlib
import json
import os
import shutil
import statistics
import tempfile
import threading
import time
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import load_settings
from market_pipeline.ingestion.kafka_producer import MarketEventPublisher, delete_topic, ensure_topics
from market_pipeline.processing.batch_job import run_batch
from market_pipeline.processing.spark_session import get_spark
from market_pipeline.processing.streaming_job import STATE_PARTITIONS, build_query
from market_pipeline.sources.historical_source import generate_sample, load_dataset, validate
from market_pipeline.sources.replay_source import ReplaySource
from market_pipeline.storage.redis_repository import RedisRepository

OUT = Path(os.environ.get("REPORT_DIR", "/app/reports/experiments"))


class Recorder:
    """Wraps the real Redis repository (isolated DB) and records when each result became visible."""
    def __init__(self, repo):
        self._repo, self.writes, self.latencies_ms = repo, [], []

    def write_result(self, symbol, r, processing_ts=None):
        self._repo.write_result(symbol, r, processing_ts)
        now = time.time()
        self.writes.append(now)
        if r.get("ingestion_ts_epoch") is not None:
            self.latencies_ms.append((now - r["ingestion_ts_epoch"]) * 1000)

    def __getattr__(self, name):
        return getattr(self._repo, name)


def dataset_version(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()[:12]


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))] if xs else None


def _wait_topic_ready(kcfg, topic, partitions, timeout=60):
    """Block until every partition has a leader (avoids a metadata stall in the first Spark trigger)."""
    from kafka import KafkaConsumer
    c = KafkaConsumer(bootstrap_servers=kcfg.bootstrap_servers)
    end = time.time() + timeout
    try:
        while time.time() < end:
            parts = c.partitions_for_topic(topic)
            if parts and len(parts) == partitions and all(c._client.cluster.leader_for_partition(
                    __import__("kafka").TopicPartition(topic, p)) is not None for p in parts):
                return
            c._client.cluster.request_update()
            time.sleep(0.5)
        raise RuntimeError(f"topic {topic} not ready after {timeout}s")
    finally:
        c.close()


def stream_run(settings, spark, df, partitions, rate, n_events, tag, timeout=240):
    topic = f"exp-{tag}-{uuid.uuid4().hex[:6]}"
    kcfg = replace(settings.kafka, market_topic=topic, dead_letter_topic=topic + "-dlq")
    ensure_topics(kcfg, partitions=partitions)
    _wait_topic_ready(kcfg, topic, partitions)
    s2 = replace(settings, kafka=kcfg)
    repo = RedisRepository.from_settings(replace(settings.redis, db=13))
    repo.delete_all()
    rec = Recorder(repo)
    ckpt = tempfile.mkdtemp(prefix="ckpt-")
    q = build_query(spark, s2, ckpt, repo_factory=lambda: rec, topic=topic, trigger_seconds=0.5)
    time.sleep(3)  # let the query reach its first (empty) trigger so we measure steady state, not JVM warm-up
    pub = MarketEventPublisher(kcfg, topic=topic, dedupe=False)
    src = ReplaySource(df, max_events=n_events)
    res = {}
    t0 = time.time()

    def produce():
        res["stats"] = pub.publish_stream(src.events(), rate or None)
        res["t_prod_end"] = time.time()
    th = threading.Thread(target=produce)
    th.start()
    lag = []
    while time.time() - t0 < timeout and len(rec.writes) < len(src):
        lag.append(max(0, pub.counters.get("published") - len(rec.writes)))
        time.sleep(0.25)
    th.join()
    q.stop()
    pub.close()
    done = len(rec.writes)
    ok = done >= len(src)
    out = {
        "events_expected": len(src), "events_processed": done, "completed": ok,
        "target_rate": rate or "unthrottled", "partitions": partitions,
        "events_published_per_second": res["stats"]["events_per_second"],
        "events_processed_per_second": round(done / (rec.writes[-1] - rec.writes[0]), 1) if done > 1 else None,
        "end_to_end_seconds": round(rec.writes[-1] - t0, 2) if rec.writes else None,
        "max_lag_events": max(lag) if lag else 0, "final_lag_events": lag[-1] if lag else 0,
        "latency_ms_p50": round(pct(rec.latencies_ms, .5), 1) if rec.latencies_ms else None,
        "latency_ms_p95": round(pct(rec.latencies_ms, .95), 1) if rec.latencies_ms else None,
        "latency_ms_max": round(max(rec.latencies_ms), 1) if rec.latencies_ms else None,
    }
    repo.delete_all()
    shutil.rmtree(ckpt, ignore_errors=True)
    delete_topic(kcfg, topic)
    delete_topic(kcfg, topic + "-dlq")
    return out


def save(name, settings, ds_path, meta_extra, results, started):
    exp_id = f"{name}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    path = OUT / f"{exp_id}.json"
    doc = {"experiment_id": exp_id, "timestamp": datetime.now(timezone.utc).isoformat(),
           "dataset_version": dataset_version(ds_path), **meta_extra,
           "spark_configuration": {"master": os.environ.get("SPARK_MASTER", "local[*]"),
                                   "state_partitions": STATE_PARTITIONS, "trigger_seconds": 0.5,
                                   "max_offsets_per_trigger": 20000, "shuffle_partitions_batch": 8},
           "execution_duration_seconds": round(time.time() - started, 1), "results_file": str(path.name),
           "results": results}
    OUT.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    print(f"saved {path}")


def exp_stream(settings, spark, kind, repeats, n_events):
    ds = settings.data.historical_path
    df = load_dataset(ds)
    started = time.time()
    results = []
    stream_run(settings, spark, df, 3, 0, 3000, "warmup")  # discarded: JIT/JVM/python-worker warm-up
    if kind == "throughput_latency":
        for rate in (500, 2000, 8000, 0):
            for rep in range(repeats):
                r = stream_run(settings, spark, df, 3, rate, n_events, "rate")
                r["repeat"] = rep
                results.append(r); print(r)
        meta = {"event_rate": "sweep: 500,2000,8000,unthrottled", "kafka_partition_count": 3}
    else:
        for parts in (1, 3, 6):
            for rep in range(repeats):
                r = stream_run(settings, spark, df, parts, 0, n_events, "part")
                r["repeat"] = rep
                results.append(r); print(r)
        meta = {"event_rate": "unthrottled", "kafka_partition_count": "sweep: 1,3,6"}
    save(kind, settings, ds, {**meta, "event_count": n_events, "repeats": repeats, "variable":
          "event_production_rate" if kind == "throughput_latency" else "kafka_partition_count"}, results, started)


class JvmSampler(threading.Thread):
    """Samples Java processes in /proc: cumulative CPU seconds and peak RSS (MB) of the Spark JVM."""
    def __init__(self):
        super().__init__(daemon=True)
        self.stop_flag, self.cpu, self.rss = False, {}, 0.0
        self.tick = os.sysconf("SC_CLK_TCK")

    def run(self):
        while not self.stop_flag:
            for pid in filter(str.isdigit, os.listdir("/proc")):
                try:
                    if b"java" not in open(f"/proc/{pid}/cmdline", "rb").read(200):
                        continue
                    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
                    self.cpu[pid] = max(self.cpu.get(pid, 0), (int(f[11]) + int(f[12])) / self.tick)
                    for line in open(f"/proc/{pid}/status"):
                        if line.startswith("VmHWM:"):
                            self.rss = max(self.rss, int(line.split()[1]) / 1024)
                except (OSError, IndexError, ValueError):
                    pass
            time.sleep(0.2)


def batch_one(settings, nsym, days, rep):
    """One measurement in a FRESH process/JVM so CPU and RSS are not cumulative across runs."""
    base = Path(tempfile.mkdtemp(prefix="batch-exp-"))
    syms = [f"S{i:03d}" for i in range(nsym)]
    d = validate(generate_sample(syms, days=days, seed=7))[0]
    raw = pd.DataFrame({"event_id": d.symbol + "-" + d.timestamp.dt.strftime("%Y%m%d%H%M%S"),
                        "symbol": d.symbol, "event_timestamp": d.timestamp, "price": d.close, "volume": d.volume})
    raw.to_parquet(base / "part.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    inp = base / "in"
    inp.mkdir()
    (base / "part.parquet").rename(inp / "part.parquet")
    sampler = JvmSampler()
    sampler.start()
    t0 = time.monotonic()
    m = run_batch(settings, f"file://{inp}", f"file://{base}/out", run_id="x", update_pointer=False)
    wall = time.monotonic() - t0
    sampler.stop_flag = True
    cpu = sum(sampler.cpu.values())
    rec = {"input_rows": len(raw), "symbols": nsym, "days_per_symbol": days, "repeat": rep,
           "execution_seconds": round(wall, 2), "cpu_seconds": round(cpu, 1),
           "cpu_cores_avg": round(cpu / wall, 2), "max_rss_mb_children": round(sampler.rss, 0), "outputs": m["outputs"]}
    shutil.rmtree(base, ignore_errors=True)
    print("RESULT " + json.dumps(rec))


def exp_batch(settings, repeats):
    import subprocess
    import sys
    started, results = time.time(), []
    for nsym, days in ((10, 260), (10, 1300), (10, 6500), (10, 26000), (50, 26000)):
        for rep in range(repeats):
            out = subprocess.run([sys.executable, __file__, "_batch_one", "--nsym", str(nsym), "--days", str(days),
                                  "--rep", str(rep)], capture_output=True, text=True)
            line = next((x for x in out.stdout.splitlines() if x.startswith("RESULT ")), None)
            if not line:
                raise RuntimeError(out.stderr[-2000:])
            results.append(json.loads(line[7:])); print(results[-1])
    save("batch_scaling", settings, settings.data.historical_path,
         {"event_rate": None, "event_count": "sweep: 2,600..1,300,000 rows", "kafka_partition_count": None,
          "variable": "historical_dataset_size", "repeats": repeats,
          "note": "Synthetic data (seed 7), local file I/O; each measurement runs in a fresh process, wall time includes Spark startup; "
                  "CPU and peak RSS are sampled from /proc for the Spark JVM. The last row uses 50 symbols so pairwise correlation "
                  "(O(symbols^2) pairs) grows too"},
         results, started)


def main():
    configure_logging("WARNING")
    ap = argparse.ArgumentParser()
    ap.add_argument("which", choices=["throughput_latency", "partitioning", "batch_scaling", "all", "_batch_one"])
    ap.add_argument("--nsym", type=int); ap.add_argument("--days", type=int); ap.add_argument("--rep", type=int, default=0)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--events", type=int, default=12540)
    a = ap.parse_args()
    s = load_settings()
    if a.which == "_batch_one":
        return batch_one(s, a.nsym, a.days, a.rep)
    if a.which in ("throughput_latency", "partitioning", "all"):
        spark = get_spark("experiments", s, shuffle_partitions=STATE_PARTITIONS, with_s3=False)
        for k in (["throughput_latency", "partitioning"] if a.which == "all" else [a.which]):
            if k in ("throughput_latency", "partitioning"):
                exp_stream(s, spark, k, a.repeats, a.events)
        spark.stop()
    if a.which in ("batch_scaling", "all"):
        exp_batch(s, max(1, a.repeats - 1))


if __name__ == "__main__":
    main()
