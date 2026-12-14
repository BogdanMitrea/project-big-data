"""Ops worker (app image): runs replays, the daily top-up, company-data loads and the delayed Yahoo feed,
and the autopilot that starts them automatically (see control/autopilot.py).

    python -m market_pipeline.control.ops_worker

A replay and the live feed run in their own threads, so both can be active at once; the main loop takes new
requests, keeps the worker heartbeat fresh and starts/stops the live feed to match control:live:desired.
"""
from __future__ import annotations

import threading
import time
from dataclasses import replace

from market_pipeline.common.logging import configure_logging, get_logger
from market_pipeline.config.settings import Settings, load_settings
from market_pipeline.control import autopilot
from market_pipeline.control.jobs import JobBoard, StreamControl

log = get_logger("ops_worker")
WORKER = "ops"
DATASETS = {"historical": "Real daily bars (Yahoo, 5 years)", "sample": "Synthetic sample (offline)"}


def run_replay(board: JobBoard, settings: Settings, params: dict) -> None:
    from market_pipeline.ingestion.kafka_producer import MarketEventPublisher
    from market_pipeline.sources.historical_source import load_dataset
    from market_pipeline.sources.replay_source import SYNTHETIC, ReplaySource

    dataset = params.get("dataset", "historical")
    rate = float(params.get("rate") or 0) or None
    path = settings.data.historical_path if dataset == "historical" else settings.data.sample_path
    if not path.exists():
        board.finish("replay", "failed", f"{DATASETS[dataset]} not found ({path.name}). Download it with "
                                         "`python dev.py data`, or replay the synthetic sample.")
        return
    src = ReplaySource(load_dataset(path), symbols=settings.data.symbols, max_events=settings.replay.max_events,
                       **(SYNTHETIC if dataset == "sample" else {}))
    total = len(src)
    if params.get("reset"):  # replaying the same data again only counts if the stream forgets what it has seen
        board.start("replay", "Clearing previous live results…", total)
        if not _reset_stream(settings):
            board.finish("replay", "failed", "The streaming job did not confirm the reset. Is it running?")
            return
    board.start("replay", f"Publishing {DATASETS[dataset].lower()} to Kafka…", total)
    pub = MarketEventPublisher(settings.kafka)
    sent = 0
    cancelled = False

    def tracked():
        nonlocal sent, cancelled
        for ev in src.events():
            if sent % 100 == 0:
                if board.cancel_requested("replay"):
                    cancelled = True
                    return
                board.progress("replay", sent)
            sent += 1
            yield ev

    try:
        stats = pub.publish_stream(tracked(), rate)
    finally:
        pub.close()
    board.progress("replay", sent)
    if cancelled:
        board.finish("replay", "cancelled", f"Stopped after {sent:,} of {total:,} events.")
    elif stats.get("send_errors"):
        board.finish("replay", "failed", f"{stats['send_errors']} events could not be sent to Kafka.")
    else:
        board.finish("replay", "succeeded", f"Published {stats.get('published', 0):,} events "
                                            f"({stats.get('duplicate', 0):,} duplicates skipped) in "
                                            f"{stats['elapsed_seconds']:.0f} s.")


def _reset_stream(settings: Settings, timeout: float = 120.0) -> bool:
    """Ask the replay streaming job to reset and wait until it has restarted (it clears the request then)."""
    ctl = StreamControl(JobBoard.from_settings(settings.redis, settings.redis.db)._r)
    ctl.request_reset()
    end = time.monotonic() + timeout
    while ctl.reset_pending():
        if time.monotonic() > end:
            ctl.clear_reset()
            return False
        time.sleep(1)
    return True


def run_company(board: JobBoard, settings: Settings, params: dict) -> None:
    from market_pipeline.ingestion.company_loader import load_to_lake

    board.start("company", "Downloading annual 10-K figures from SEC EDGAR…")
    r = load_to_lake(settings)
    origin = {"sec_api": "from SEC EDGAR", "local_cache": "from the local copy (SEC unreachable)"}.get(r["origin"], "")
    skipped = f" Skipped {', '.join(r['skipped'])} (no company filings)." if r.get("skipped") else ""
    board.finish("company", "succeeded", f"Loaded {r['records']} fiscal years for {r.get('companies') or 'all'} "
                                         f"companies {origin}.{skipped}")


def run_topup(board: JobBoard, settings: Settings, params: dict) -> None:
    """Append the trading days that closed since the real daily history was saved, and stream only those."""
    import pandas as pd

    from market_pipeline.ingestion.kafka_producer import MarketEventPublisher
    from market_pipeline.sources.historical_source import fetch_daily, load_dataset, save_dataset, top_up
    from market_pipeline.sources.replay_source import ReplaySource

    path = settings.data.historical_path
    if not path.exists():
        board.finish("topup", "failed", f"{DATASETS['historical']} not found ({path.name}). "
                                        "Download it once with `python dev.py data`.")
        return
    board.start("topup", "Checking Yahoo for new daily bars…")
    r = top_up(load_dataset(path), settings.data.symbols, fetch_daily, pd.Timestamp.now(tz="UTC"),
               settings.data.history_years)
    last_day = r.data["timestamp"].max().date().isoformat() if not r.data.empty else "none"
    if r.publish.empty:
        board.finish("topup", "succeeded", f"Up to date: last trading day {last_day}.")
        return
    # publish first, save second: if publishing fails, the next top-up simply tries the same days again
    src = ReplaySource(r.publish)
    pub = MarketEventPublisher(settings.kafka)
    try:
        stats = pub.publish_stream(src.events(), None)
    finally:
        pub.close()
    if stats.get("send_errors"):
        board.finish("topup", "failed", f"{stats['send_errors']} events could not be sent to Kafka.")
        return
    save_dataset(r.data, path)
    board.progress("topup", len(src))  # > 0 marks new data for the autopilot's batch decision
    days = sorted({t.date().isoformat() for t in r.publish["timestamp"]})
    msg = f"Added {r.new_rows:,} bars, up to {last_day}." if r.new_rows else "No new trading days."
    if r.restated:
        msg += f" Prices restated after a split or dividend: {', '.join(r.restated)}."
    log.info("daily top-up", extra={"new_rows": r.new_rows, "published": len(src), "days": days[-5:],
                                    "restated": r.restated})
    board.finish("topup", "succeeded", msg)


class LiveFeed(threading.Thread):
    """Polls Yahoo 1-minute bars (delayed ~15 min) into the live topic until stopped."""

    def __init__(self, board: JobBoard, settings: Settings):
        super().__init__(daemon=True, name="live-feed")
        self.board, self.settings = board, settings
        self.stop_event = threading.Event()

    def run(self) -> None:
        from market_pipeline.ingestion.kafka_producer import MarketEventPublisher, ensure_topics
        from market_pipeline.sources.live_source import LiveYahooSource

        s = self.settings
        kcfg = replace(s.kafka, market_topic=s.kafka.live_topic, dead_letter_topic=s.kafka.live_topic + "-invalid")
        self.board.start("live", "Fetching the latest Yahoo 1-minute bars…")
        try:
            ensure_topics(kcfg)
            src = LiveYahooSource(s.data.symbols, s.live.poll_seconds, s.live.backfill_bars)
            pub = MarketEventPublisher(kcfg)
        except Exception as exc:
            self.board.finish("live", "failed", f"Could not start: {exc}")
            return
        published = 0
        try:
            while not self.stop_event.is_set():
                started = time.monotonic()
                batch = src.poll_once()
                for ev in batch:
                    published += pub.publish(ev)
                pub.flush()
                note = (f"{len(batch)} new bars in the last poll" if batch else
                        "No new bars (market closed or Yahoo throttling); next poll in "
                        f"{s.live.poll_seconds:.0f} s")
                self.board.progress("live", published, note)
                self.stop_event.wait(max(0.0, s.live.poll_seconds - (time.monotonic() - started)))
        except Exception as exc:  # keep the worker alive; report the problem in the UI
            log.exception("live feed failed")
            self.board.finish("live", "failed", f"Stopped by an error: {exc}")
            return
        finally:
            pub.close()
        self.board.finish("live", "stopped", f"Stopped. {published:,} bars published.")


def main() -> None:
    configure_logging()
    settings = load_settings()
    board = JobBoard.from_settings(settings.redis)
    board.recover(WORKER)
    if board.get("live").get("status") == "running":
        board.finish("live", "stopped", "Worker restarted.")
    live: LiveFeed | None = None
    running: dict[str, threading.Thread] = {}
    pilot = autopilot.Autopilot(board, settings) if autopilot.enabled() else None
    next_tick = 0.0
    log.info("ops worker ready", extra={"autopilot": pilot is not None})
    while True:
        try:
            board.heartbeat(WORKER)
            if pilot is not None and time.monotonic() >= next_tick:
                next_tick = time.monotonic() + 5
                try:
                    pilot.tick()
                except Exception as exc:  # e.g. MinIO still starting: try again next tick
                    log.warning("autopilot tick failed", extra={"error": str(exc)})
            want_live = board.live_desired()
            if want_live and (live is None or not live.is_alive()):
                if live is None or board.get("live").get("status") != "failed":
                    live = LiveFeed(board, settings)
                    live.start()
            elif not want_live and live is not None and live.is_alive():
                live.stop_event.set()
            req = board.next_job(WORKER, timeout=2)
            if req and req[0] in HANDLERS:
                job, params = req
                if job in running and running[job].is_alive():
                    continue  # submit() refuses duplicates; ignore a stale request
                running[job] = threading.Thread(target=_safe, args=(job, board, settings, params), daemon=True)
                running[job].start()
        except Exception as exc:  # Redis hiccup: retry instead of crashing
            log.warning("ops worker loop error", extra={"error": str(exc)})
            time.sleep(2)


def _safe(job: str, board: JobBoard, settings: Settings, params: dict) -> None:
    try:
        HANDLERS[job](board, settings, params)
    except Exception as exc:
        log.exception("job failed", extra={"job": job})
        board.finish(job, "failed", f"Failed: {str(exc)[:300]}")


HANDLERS = {"replay": run_replay, "company": run_company, "topup": run_topup}


if __name__ == "__main__":
    main()
