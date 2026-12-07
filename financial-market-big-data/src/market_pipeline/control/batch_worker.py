"""Batch worker (Spark image): runs the PySpark batch job when the dashboard asks for it.

    python3 -m market_pipeline.control.batch_worker

Spark starts only while a job runs (run_batch stops its session afterwards), so the idle worker costs almost nothing.
"""
from __future__ import annotations

import threading
import time

from market_pipeline.common.logging import configure_logging, get_logger
from market_pipeline.config.settings import load_settings
from market_pipeline.control.jobs import JobBoard

log = get_logger("batch_worker")
WORKER = "batch"
SOURCES = {"historical": "historical_replay", "sample": "synthetic_replay"}


def handle(board: JobBoard, settings, params: dict, run_batch=None) -> None:
    if run_batch is None:
        from market_pipeline.processing.batch_job import run_batch
    dataset = params.get("dataset", "historical")
    board.start("batch", "Spark is reading the raw archive in MinIO and computing analytics…")
    try:
        mf = run_batch(settings, sources=[SOURCES.get(dataset, "historical_replay")])
    except Exception as exc:
        msg = str(exc).splitlines()[0][:300]
        if "No input events" in msg:
            msg = "The raw archive has no events for this dataset yet. Replay data first, wait a few seconds, then run again."
        board.finish("batch", "failed", msg)
        return
    board.finish("batch", "succeeded", f"Run {mf['run_id']}: {mf['input_distinct_event_ids']:,} events → "
                                       f"{mf['outputs'].get('risk_summary', 0)} symbols in {mf['duration_seconds']:.0f} s.")


def main() -> None:
    configure_logging()
    settings = load_settings()
    board = JobBoard.from_settings(settings.redis)
    board.recover(WORKER)

    def beat():  # separate thread: a batch run takes longer than the heartbeat TTL
        while True:
            try:
                board.heartbeat(WORKER)
            except Exception:
                pass
            time.sleep(10)
    threading.Thread(target=beat, daemon=True, name="heartbeat").start()
    log.info("batch worker ready")
    while True:
        try:
            req = board.next_job(WORKER, timeout=5)
            if req and req[0] == "batch":
                handle(board, settings, req[1])
        except Exception as exc:
            log.warning("batch worker loop error", extra={"error": str(exc)})
            time.sleep(2)


if __name__ == "__main__":
    main()
