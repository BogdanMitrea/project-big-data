"""Autopilot: keeps the pipeline up to date without anyone pressing buttons (runs inside the ops worker).

Every few seconds it checks the system and submits the same jobs the dashboard's manual controls submit:
  1. company financials (SEC EDGAR) are not in the data lake      -> load them
  2. the replay stream has no live results (fresh start, or Redis
     expired them after 24 h) and its streaming job is running    -> reset the stream and replay the saved history
  3. new data arrived (a replay or a company load finished since
     the last batch run), or there are no batch results at all    -> run the batch job
Only the Yahoo 1-minute feed is left to the user (a toggle), because it calls an outside service continuously.
Failed attempts are retried at most every RETRY_SECONDS. Disable with AUTOPILOT=0 (tests and experiments do).
"""
from __future__ import annotations

import os
import time
from datetime import datetime

from market_pipeline.common.logging import get_logger
from market_pipeline.control.jobs import ACTIVE, JobBoard

log = get_logger(__name__)

AUTO_RATE = 1000          # events/s for automatic replays (12,540 bars take ~13 s)
RETRY_SECONDS = 600       # minimum gap between automatic attempts of the same job
SETTLE_SECONDS = 10       # wait after a replay so the raw archiver has flushed before the batch job reads
BATCH_FOR_KEY = "control:auto:batch_for"   # data version the last automatic batch run was started for
LATEST_MANIFEST = "processed/_latest.json"


def enabled() -> bool:
    return os.environ.get("AUTOPILOT", "1").lower() not in ("0", "false", "no", "off")


def _epoch(iso: str | None) -> float | None:
    try:
        return datetime.fromisoformat(iso).timestamp() if iso else None
    except ValueError:
        return None


class Autopilot:
    def __init__(self, board: JobBoard, settings, repo=None, store=None, clock=time.time):
        self.board, self.settings, self.clock = board, settings, clock
        self._repo, self._store = repo, store
        self._last_try: dict[str, float] = {}
        self._company_loaded = False

    # lazily created so the worker starts even while MinIO/Redis are still coming up
    @property
    def repo(self):
        if self._repo is None:
            from market_pipeline.storage.redis_repository import RedisRepository
            self._repo = RedisRepository.from_settings(self.settings.redis)
        return self._repo

    @property
    def store(self):
        if self._store is None:
            from market_pipeline.storage.object_store import ObjectStore
            self._store = ObjectStore.from_settings(self.settings)
        return self._store

    def _dataset(self) -> str:
        """Real prices whenever they were downloaded; the synthetic sample only as an offline fallback (a manual
        sample replay for a demo must not switch the History tab to synthetic data)."""
        return "historical" if self.settings.data.historical_path.exists() else "sample"

    def _may_try(self, job: str, now: float) -> bool:
        last = self._last_try.get(job)
        return last is None or now - last >= RETRY_SECONDS

    def _submit(self, job: str, now: float, params: dict | None = None, why: str = "") -> None:
        if self.board.submit(job, params):
            self._last_try[job] = now
            log.info("autopilot submitted job", extra={"job": job, "reason": why, "params": params})

    def tick(self) -> None:
        from market_pipeline.dashboard.data_access import freshness

        now = self.clock()
        company, replay, batch = (self.board.get(j) for j in ("company", "replay", "batch"))

        # 1. company financials in the lake
        if not self._company_loaded:
            self._company_loaded = self.store.exists(self.settings.company.lake_key)
        if not self._company_loaded and company.get("status") not in ACTIVE and self._may_try("company", now):
            self._submit("company", now, why="no company financials in the data lake")

        # 2. live results for the replay stream
        has_live = bool(self.repo.symbols())
        stream_alive = freshness(self.repo.get_health())["alive"]
        if (not has_live and stream_alive and replay.get("status") not in ACTIVE
                and self._may_try("replay", now)):
            self._submit("replay", now, {"dataset": self._dataset(), "rate": AUTO_RATE, "reset": True, "auto": True},
                         why="no live results")
            return  # the batch decision waits for this replay

        # 3. batch analytics up to date
        if batch.get("status") in ACTIVE or replay.get("status") in ACTIVE or company.get("status") in ACTIVE:
            return
        versions = [j.get("finished_at") for j in (replay, company) if j.get("status") == "succeeded"]
        version = max(versions) if versions else None
        if version and version != self.board._r.get(BATCH_FOR_KEY):
            done = _epoch(version)
            if done is not None and now - done < SETTLE_SECONDS:
                return
            self.board._r.set(BATCH_FOR_KEY, version)
            self._submit("batch", now, {"dataset": self._dataset()}, why="new data since the last batch run")
        elif has_live and self._may_try("batch", now) and not self.store.exists(LATEST_MANIFEST):
            self._submit("batch", now, {"dataset": self._dataset()}, why="no batch results yet")
