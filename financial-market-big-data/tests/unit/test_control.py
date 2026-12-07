"""Control plane (dashboard -> Redis -> workers): job lifecycle, duplicate protection, recovery, batch handler."""
import fakeredis
import pytest

from market_pipeline.control import batch_worker
from market_pipeline.control.jobs import JobBoard, StreamControl, k_queue


@pytest.fixture
def board():
    return JobBoard(fakeredis.FakeRedis(decode_responses=True))


def test_submit_queues_job_and_refuses_duplicates(board):
    assert board.submit("replay", {"dataset": "sample", "rate": 300})
    assert board.get("replay")["status"] == "queued"
    assert not board.submit("replay", {"dataset": "historical"})  # already queued
    assert board._r.llen(k_queue("ops")) == 1
    assert board.next_job("ops", timeout=1) == ("replay", {"dataset": "sample", "rate": 300})
    assert board.next_job("ops", timeout=1) is None


def test_lifecycle_progress_and_finish(board):
    board.submit("batch")
    board.start("batch", "running", total=10)
    board.progress("batch", 4)
    j = board.get("batch")
    assert (j["status"], j["progress"], j["total"]) == ("running", 4, 10)
    assert not board.submit("batch")  # running
    board.finish("batch", "succeeded", "done")
    assert board.get("batch")["status"] == "succeeded" and board.get("batch")["finished_at"]
    assert board.submit("batch")  # allowed again once finished


def test_cancel_flag_is_cleared_by_finish_and_resubmit(board):
    board.submit("replay")
    board.cancel("replay")
    assert board.cancel_requested("replay")
    board.finish("replay", "cancelled", "stopped")
    assert not board.cancel_requested("replay")
    board.cancel("replay")
    board.submit("replay")  # a new run must not inherit an old cancel
    assert not board.cancel_requested("replay")


def test_recover_marks_interrupted_job_failed(board):
    board.submit("replay")
    board.start("replay", "running")
    board.recover("ops")
    assert board.get("replay")["status"] == "failed"
    board.submit("batch")
    board.start("batch", "running")
    board.recover("ops")  # other worker's job untouched
    assert board.get("batch")["status"] == "running"


def test_worker_heartbeat_and_live_switch(board):
    assert not board.worker_alive("ops")
    board.heartbeat("ops")
    assert board.worker_alive("ops")
    assert not board.live_desired()
    board.finish("live", "failed", "boom")
    board.set_live(True)
    assert board.live_desired() and board.get("live")["status"] == "starting"  # failure cleared for a retry
    board.set_live(False)
    assert not board.live_desired()


def test_stream_reset_request():
    ctl = StreamControl(fakeredis.FakeRedis(decode_responses=True))
    assert not ctl.reset_pending()
    ctl.request_reset()
    assert ctl.reset_pending()
    ctl.clear_reset()
    assert not ctl.reset_pending()


def test_batch_handler_success_uses_dataset_source(board):
    seen = {}

    def fake_run(settings, sources):
        seen["sources"] = sources
        return {"run_id": "R1", "input_distinct_event_ids": 2600, "outputs": {"risk_summary": 10},
                "duration_seconds": 5.2}
    batch_worker.handle(board, None, {"dataset": "sample"}, run_batch=fake_run)
    assert seen["sources"] == ["synthetic_replay"]
    j = board.get("batch")
    assert j["status"] == "succeeded" and "R1" in j["message"]


def test_batch_handler_failure_gives_readable_message(board):
    def fail(settings, sources):
        raise RuntimeError("No input events found under s3a://x/raw/; archive some data first.")
    batch_worker.handle(board, None, {}, run_batch=fail)
    j = board.get("batch")
    assert j["status"] == "failed" and "Replay data first" in j["message"]
