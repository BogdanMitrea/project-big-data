"""Autopilot decisions: what it submits on a fresh start, after new data, and what it never repeats."""
from dataclasses import replace
from datetime import datetime, timezone

import fakeredis
import pytest

from market_pipeline.config.settings import load_settings
from market_pipeline.control import autopilot
from market_pipeline.control.autopilot import BATCH_FOR_KEY, LATEST_MANIFEST, Autopilot
from market_pipeline.control.jobs import JobBoard


class Repo:
    def __init__(self, symbols=(), alive=True):
        self._symbols, self.alive = list(symbols), alive

    def symbols(self):
        return self._symbols

    def get_health(self):
        return {"heartbeat": datetime.now(timezone.utc).isoformat()} if self.alive else {}


class Store:
    def __init__(self, keys=()):
        self.keys = set(keys)

    def exists(self, key):
        return key in self.keys


@pytest.fixture
def env(tmp_path):
    s = load_settings()
    s = replace(s, data=replace(s.data, historical_path=tmp_path / "missing.parquet"))
    board = JobBoard(fakeredis.FakeRedis(decode_responses=True))
    clock = {"t": 1_000_000.0}
    return s, board, clock


def make(env, repo, store):
    s, board, clock = env
    return Autopilot(board, s, repo=repo, store=store, clock=lambda: clock["t"])


def queued(board, worker):
    return [board.next_job(worker, timeout=1) for _ in range(board._r.llen(f"control:queue:{worker}"))]


def test_fresh_start_loads_company_and_replays_with_reset(env):
    s, board, _ = env
    make(env, Repo(), Store()).tick()
    jobs = dict(queued(board, "ops"))
    assert "company" in jobs
    assert jobs["replay"]["reset"] and jobs["replay"]["dataset"] == "sample"  # real data missing -> offline sample
    assert queued(board, "batch") == []  # batch waits for the replay


def test_nothing_to_do_when_up_to_date(env):
    s, board, _ = env
    make(env, Repo(symbols=["AAPL"]), Store({s.company.lake_key, LATEST_MANIFEST})).tick()
    assert queued(board, "ops") == [] and queued(board, "batch") == []


def test_no_replay_while_stream_is_down(env):
    s, board, _ = env
    make(env, Repo(alive=False), Store({s.company.lake_key})).tick()
    assert queued(board, "ops") == []


def test_batch_after_new_data_once_settled_and_only_once(env):
    s, board, clock = env
    pilot = make(env, Repo(symbols=["AAPL"]), Store({s.company.lake_key, LATEST_MANIFEST}))
    board.submit("replay", {"dataset": "historical"})  # real data missing in this env -> batch on the sample
    queued(board, "ops")
    board.start("replay", "x")
    board.finish("replay", "succeeded", "done")
    finished = datetime.fromisoformat(board.get("replay")["finished_at"]).timestamp()
    clock["t"] = finished + 2
    pilot.tick()
    assert queued(board, "batch") == []  # archiver still settling
    clock["t"] = finished + autopilot.SETTLE_SECONDS + 1
    pilot.tick()
    assert queued(board, "batch") == [("batch", {"dataset": "sample"})]
    assert board._r.get(BATCH_FOR_KEY) == board.get("replay")["finished_at"]
    board.start("batch", "x")
    board.finish("batch", "succeeded", "done")
    pilot.tick()
    assert queued(board, "batch") == []  # same data version: no second run


def test_failed_company_load_is_not_retried_immediately(env):
    s, board, clock = env
    pilot = make(env, Repo(symbols=["AAPL"]), Store({LATEST_MANIFEST}))
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"company"}
    board.start("company", "x")
    board.finish("company", "failed", "SEC down")
    clock["t"] += 60
    pilot.tick()
    assert queued(board, "ops") == []
    clock["t"] += autopilot.RETRY_SECONDS
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"company"}


def test_disabled_by_env(monkeypatch):
    monkeypatch.setenv("AUTOPILOT", "0")
    assert not autopilot.enabled()
    monkeypatch.setenv("AUTOPILOT", "1")
    assert autopilot.enabled()


def test_batch_uses_real_data_when_downloaded_even_after_a_sample_replay(env, tmp_path):
    s, board, clock = env
    real = tmp_path / "real.parquet"
    real.write_bytes(b"x")
    pilot = Autopilot(board, replace(s, data=replace(s.data, historical_path=real)), repo=Repo(symbols=["AAPL"]),
                      store=Store({s.company.lake_key, LATEST_MANIFEST}), clock=lambda: clock["t"])
    board.submit("replay", {"dataset": "sample"})
    queued(board, "ops")
    board.start("replay", "x")
    board.finish("replay", "succeeded", "done")
    clock["t"] = datetime.fromisoformat(board.get("replay")["finished_at"]).timestamp() + autopilot.SETTLE_SECONDS + 1
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"topup"}  # real data saved: check for new days first
    finish(board, "topup", added=0)
    pilot.tick()
    assert queued(board, "batch") == [("batch", {"dataset": "historical"})]


def finish(board, job, added=0):
    board.start(job, "x")
    board.progress(job, added)
    board.finish(job, "succeeded", "done")


@pytest.fixture
def real_env(env, tmp_path):
    s, board, clock = env
    real = tmp_path / "real.parquet"
    real.write_bytes(b"x")
    s = replace(s, data=replace(s.data, historical_path=real))
    clock["t"] = datetime.now(timezone.utc).timestamp()  # job timestamps are real, so the clock must be too
    pilot = Autopilot(board, s, repo=Repo(symbols=["AAPL"]), store=Store({s.company.lake_key, LATEST_MANIFEST}),
                      clock=lambda: clock["t"])
    return pilot, board, clock


def test_topup_checks_again_only_after_the_interval(real_env):
    pilot, board, clock = real_env
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"topup"}
    finish(board, "topup", added=0)
    clock["t"] += autopilot.TOPUP_SECONDS - 60
    pilot.tick()
    assert queued(board, "ops") == []
    clock["t"] += 120
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"topup"}


def test_topup_waits_for_a_running_replay(real_env):
    pilot, board, clock = real_env
    board.submit("replay", {"dataset": "historical"})
    queued(board, "ops")
    pilot.tick()
    assert queued(board, "ops") == []


def test_batch_runs_after_a_topup_with_new_bars_but_not_after_an_empty_one(real_env):
    pilot, board, clock = real_env
    pilot.tick()
    queued(board, "ops")
    finish(board, "topup", added=10)
    clock["t"] = datetime.fromisoformat(board.get("topup")["finished_at"]).timestamp() + autopilot.SETTLE_SECONDS + 1
    pilot.tick()
    assert queued(board, "batch") == [("batch", {"dataset": "historical"})]
    finish(board, "batch")
    clock["t"] += autopilot.TOPUP_SECONDS
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"topup"}
    finish(board, "topup", added=0)  # nothing new: the previous data version must not trigger another run
    clock["t"] += 60
    pilot.tick()
    assert queued(board, "batch") == []


def test_failed_topup_is_retried_after_the_retry_gap_not_the_topup_interval(real_env):
    pilot, board, clock = real_env
    pilot.tick()
    queued(board, "ops")
    board.start("topup", "x")
    board.finish("topup", "failed", "Yahoo glitch")
    clock["t"] += autopilot.RETRY_SECONDS + 1
    pilot.tick()
    assert dict(queued(board, "ops")).keys() == {"topup"}
