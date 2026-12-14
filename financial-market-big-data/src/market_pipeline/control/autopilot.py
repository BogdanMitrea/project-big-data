"""Autopilot: keeps the pipeline up to date without anyone pressing buttons (runs inside the ops worker).

Every few seconds it checks the system and submits the same jobs the dashboard's manual controls submit:
  1. company financials (SEC EDGAR) are not in the data lake      -> load them
  2. the replay stream has no live results (fresh start, or Redis
     expired them after 24 h) and its streaming job is running    -> reset the stream and replay the saved history
  3. the real daily history is saved and was not checked for
     new trading days in the last TOPUP_SECONDS                  -> top it up from Yahoo (new days only)
  4. new data arrived (a replay, a top-up with new bars or a
     company load finished since the last batch run), or there
     are no batch results at all                                  -> run the batch job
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
TOPUP_SECONDS = 6 * 3600  # how often to check Yahoo for new daily bars (cheap: one small request per symbol)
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
        return self._due(job, now, RETRY_SECONDS)

    def _due(self, job: str, now: float, every: float) -> bool:
        last = self._last_try.get(job)
        return last is None or now - last >= every

    def _submit(self, job: str, now: float, params: dict | None = None, why: str = "") -> None:
        if self.board.submit(job, params):
            self._last_try[job] = now
            log.info("autopilot submitted job", extra={"job": job, "reason": why, "params": params})

    def tick(self) -> None:
        from market_pipeline.dashboard.data_access import freshness

        now = self.clock()
        company, replay, topup, batch = (self.board.get(j) for j in ("company", "replay", "topup", "batch"))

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

        # 3. real daily history extended with the trading days that closed since it was saved
        if (self.settings.data.historical_path.exists() and replay.get("status") not in ACTIVE
                and topup.get("status") not in ACTIVE
                and self._due("topup", now, RETRY_SECONDS if topup.get("status") == "failed" else TOPUP_SECONDS)):
            self._submit("topup", now, why="check Yahoo for new daily bars")
            return  # the batch decision waits for the top-up

        # 4. batch analytics up to date
        if any(j.get("status") in ACTIVE for j in (batch, replay, topup, company)):
            return
        sources = [replay, company] + ([topup] if topup.get("progress", 0) > 0 else [])  # top-ups that added bars
        versions = [j.get("finished_at") for j in sources if j.get("status") == "succeeded"]
        version = max(versions) if versions else None
        done_for = self.board._r.get(BATCH_FOR_KEY)
        if version and (not done_for or version > done_for):  # ISO UTC strings: later sorts higher
            done = _epoch(version)
            if done is not None and now - done < SETTLE_SECONDS:
                return
            self.board._r.set(BATCH_FOR_KEY, version)
            self._submit("batch", now, {"dataset": self._dataset()}, why="new data since the last batch run")
        elif has_live and self._may_try("batch", now) and not self.store.exists(LATEST_MANIFEST):
            self._submit("batch", now, {"dataset": self._dataset()}, why="no batch results yet")
