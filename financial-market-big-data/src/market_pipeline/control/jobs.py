"""Job board in Redis (DB 0): the dashboard submits jobs, worker services run them and report progress.

Keys
  control:queue:<worker>        LIST  pending job requests (JSON {"job", "params"}), BLPOP by the worker
  control:job:<job>             HASH  status, message, progress, total, params, started_at, finished_at, updated_at
  control:cancel:<job>          STR   set to ask a running job to stop
  control:worker:<worker>       STR   worker heartbeat (TTL), so the UI can tell when a worker is down
  control:live:desired          STR   "on" / "off": desired state of the delayed Yahoo feed
  control:streaming:reset       STR   (in the streaming instance's own Redis DB) request to reset that instance

Jobs: "replay", "topup" (new daily bars from Yahoo), "company" (SEC EDGAR fundamentals) and "live" run in the
ops worker (app image); "batch" runs in the batch worker (Spark image).
Only one instance of each job can be queued or running at a time.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone

JOB_WORKER = {"replay": "ops", "topup": "ops", "company": "ops", "batch": "batch"}
ACTIVE = ("queued", "running")
WORKER_TTL = 30
RESET_KEY = "control:streaming:reset"
LIVE_DESIRED_KEY = "control:live:desired"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def k_queue(worker: str) -> str: return f"control:queue:{worker}"
def k_job(job: str) -> str: return f"control:job:{job}"
def k_cancel(job: str) -> str: return f"control:cancel:{job}"
def k_worker(worker: str) -> str: return f"control:worker:{worker}"


class JobBoard:
    def __init__(self, client):
        self._r = client  # redis.Redis with decode_responses=True

    @classmethod
    def from_settings(cls, redis_cfg, db: int = 0) -> "JobBoard":
        import redis
        return cls(redis.Redis(host=redis_cfg.host, port=redis_cfg.port, db=db, decode_responses=True,
                               socket_timeout=10, socket_connect_timeout=3))

    # ---- dashboard side -------------------------------------------------------------------------------
    def submit(self, job: str, params: dict | None = None) -> bool:
        """Queue a job. Returns False (and changes nothing) if the same job is already queued or running."""
        if self.get(job).get("status") in ACTIVE:
            return False
        params = params or {}
        self._r.delete(k_cancel(job))
        self._r.hset(k_job(job), mapping={"status": "queued", "message": "Waiting for the worker…",
                                          "progress": 0, "total": 0, "params": json.dumps(params),
                                          "started_at": "", "finished_at": "", "updated_at": _now()})
        self._r.rpush(k_queue(JOB_WORKER[job]), json.dumps({"job": job, "params": params}))
        return True

    def cancel(self, job: str) -> None:
        self._r.set(k_cancel(job), "1", ex=3600)

    def get(self, job: str) -> dict:
        h = self._r.hgetall(k_job(job)) or {}
        for f in ("progress", "total"):
            if f in h:
                h[f] = int(float(h[f] or 0))
        if h.get("params"):
            h["params"] = json.loads(h["params"])
        return h

    def worker_alive(self, worker: str) -> bool:
        return bool(self._r.exists(k_worker(worker)))

    def set_live(self, on: bool) -> None:
        self._r.set(LIVE_DESIRED_KEY, "on" if on else "off")
        if on and self.get("live").get("status") not in ("running",):
            # a fresh request clears an earlier failure, so the worker tries again
            self._r.hset(k_job("live"), mapping={"status": "starting", "message": "Starting the feed…",
                                                 "updated_at": _now()})

    def live_desired(self) -> bool:
        return self._r.get(LIVE_DESIRED_KEY) == "on"

    # ---- worker side ----------------------------------------------------------------------------------
    def next_job(self, worker: str, timeout: int = 2) -> tuple[str, dict] | None:
        item = self._r.blpop(k_queue(worker), timeout=timeout)
        if not item:
            return None
        req = json.loads(item[1])
        return req["job"], req.get("params") or {}

    def start(self, job: str, message: str, total: int = 0) -> None:
        self._r.hset(k_job(job), mapping={"status": "running", "message": message, "progress": 0, "total": total,
                                          "started_at": _now(), "finished_at": "", "updated_at": _now()})

    def progress(self, job: str, progress: int, message: str | None = None) -> None:
        m = {"progress": progress, "updated_at": _now()}
        if message:
            m["message"] = message
        self._r.hset(k_job(job), mapping=m)

    def finish(self, job: str, status: str, message: str) -> None:
        self._r.hset(k_job(job), mapping={"status": status, "message": message, "finished_at": _now(),
                                          "updated_at": _now()})
        self._r.delete(k_cancel(job))

    def cancel_requested(self, job: str) -> bool:
        return bool(self._r.exists(k_cancel(job)))

    def heartbeat(self, worker: str) -> None:
        self._r.set(k_worker(worker), _now(), ex=WORKER_TTL)

    def recover(self, worker: str) -> None:
        """At worker start-up: a job left 'running' by a crashed worker is marked failed, not stuck forever."""
        for job, w in JOB_WORKER.items():
            if w == worker and self.get(job).get("status") == "running":
                self.finish(job, "failed", "Interrupted: the worker restarted. Run it again.")


class StreamControl:
    """Reset requests for one streaming instance (lives in that instance's Redis DB)."""

    def __init__(self, client):
        self._r = client

    def request_reset(self) -> None:
        self._r.set(RESET_KEY, str(time.time()))

    def reset_pending(self) -> bool:
        return bool(self._r.exists(RESET_KEY))

    def clear_reset(self) -> None:
        self._r.delete(RESET_KEY)
