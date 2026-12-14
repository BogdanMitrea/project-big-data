"""Pipeline panel (sidebar). The pipeline runs itself (control/autopilot.py); this panel shows what it is doing, holds the
one thing the user decides (the delayed Yahoo feed) and keeps manual controls in a collapsed section for demos.

The dashboard only writes requests to Redis (control.jobs); the ops worker and the batch worker run them and report
progress back, which this panel shows (refreshed every 2 s).
"""
from __future__ import annotations

from datetime import datetime, timezone

import streamlit as st

from market_pipeline.control.jobs import ACTIVE, JobBoard
from market_pipeline.dashboard.theme import STATE_COLOR

DATASETS = {"Real · 5 years": "historical", "Synthetic sample": "sample"}
SPEEDS = [50, 100, 300, 1000, 3000, "Max"]
STATUS_STATE = {"queued": "warn", "running": "ok", "starting": "warn", "succeeded": "ok", "failed": "bad",
                "cancelled": "idle", "stopped": "idle"}
ACTIVITY = (("company", "Company financials", "Waiting to load from SEC EDGAR"),
            ("replay", "Market stream", "Waiting to stream the saved history"),
            ("topup", "New trading days", "Checks Yahoo for new daily bars every 6 hours"),
            ("batch", "Historical analytics", "Waiting for data"))


@st.cache_resource
def board(_settings) -> JobBoard:
    return JobBoard.from_settings(_settings.redis)


def _status(text: str, state: str) -> None:
    st.markdown(f'<div class="mi-status"><span class="mi-dot" style="background:{STATE_COLOR[state]}"></span> '
                f"{text}</div>", unsafe_allow_html=True)


def _elapsed(iso: str | None) -> str:
    try:
        s = (datetime.now(timezone.utc) - datetime.fromisoformat(iso)).total_seconds()
    except (TypeError, ValueError):
        return ""
    if s < 90:
        return f"{s:.0f} s"
    return f"{s / 60:.0f} min" if s < 5400 else f"{s / 3600:.0f} h"


def render(settings) -> None:
    b = board(settings)
    try:
        b._r.ping()
    except Exception:
        _status("Redis is not reachable. Start the stack first.", "bad")
        return
    st.markdown('<div class="mi-title" style="font-size:1.1rem">Pipeline</div>'
                '<div class="mi-note">Runs by itself: loads company financials, streams the saved market history, '
                "adds each new trading day and recomputes the analytics whenever new data arrives.</div>",
                unsafe_allow_html=True)
    _activity(b)
    st.divider()
    _live(b)
    st.divider()
    _manual(b)


def _activity(b: JobBoard) -> None:
    ops = b.worker_alive("ops")
    workers = {"company": ops, "replay": ops, "topup": ops, "batch": b.worker_alive("batch")}
    for job, label, waiting in ACTIVITY:
        j = b.get(job)
        status = j.get("status")
        st.markdown(f'<div class="mi-title" style="font-size:0.9rem;margin-top:0.5rem">{label}</div>',
                    unsafe_allow_html=True)
        if not workers[job]:
            _status("Worker not running", "bad")
        elif status == "running" and job == "replay" and j.get("total"):
            done, total = j.get("progress", 0), j["total"]
            st.progress(min(done / total, 1.0), text=f"Streaming {done:,} of {total:,} events")
        elif status in ACTIVE:
            _status(f"{j.get('message', 'Working…')} {_elapsed(j.get('started_at'))}".strip(), "warn")
        elif status:
            ago = _elapsed(j.get("finished_at"))
            _status(f"{j.get('message', '')}" + (f" · {ago} ago" if ago else ""), STATUS_STATE.get(status, "idle"))
        else:
            _status(waiting, "idle")
    # when a new batch run finishes, refresh the whole page so History and Company financials switch to it at once
    bj = b.get("batch")
    fin = bj.get("finished_at") if bj.get("status") == "succeeded" else None
    if "batch_seen" not in st.session_state:
        st.session_state.batch_seen = fin
    elif fin and st.session_state.batch_seen != fin:
        st.session_state.batch_seen = fin
        st.rerun(scope="app")


def _live(b: JobBoard) -> None:
    st.markdown('<div class="mi-title">Delayed real market data</div>'
                '<div class="mi-note">Yahoo Finance 1-minute bars, about 15 minutes delayed; new bars only during US '
                "trading hours. Shown on the Live tab under “Yahoo · 1-minute”.</div>", unsafe_allow_html=True)
    if "live_on" not in st.session_state:
        st.session_state.live_on = b.live_desired()
    st.toggle("Yahoo 1-minute feed", key="live_on", on_change=lambda: b.set_live(st.session_state.live_on))
    job = b.get("live")
    status = job.get("status")
    if status == "running":
        _status(f"Running · {job.get('progress', 0):,} bars · {job.get('message', '')}", "ok")
    elif status and st.session_state.live_on:
        _status(job.get("message", ""), STATUS_STATE.get(status, "idle"))


def _manual(b: JobBoard) -> None:
    with st.expander("Manual controls"):
        st.markdown('<div class="mi-note">Not needed in normal use. Handy for a demo: replay at a chosen speed, or '
                    "recompute on demand.</div>", unsafe_allow_html=True)
        replay = b.get("replay")
        busy = replay.get("status") in ACTIVE
        st.radio("Dataset", list(DATASETS), key="ds", horizontal=True, disabled=busy)
        st.select_slider("Speed (events per second)", SPEEDS, value=300, key="speed", disabled=busy)
        dataset = DATASETS[st.session_state.get("ds", next(iter(DATASETS)))]
        if busy:
            if st.button("Stop replay", icon=":material/stop:", use_container_width=True, key="stop_replay"):
                b.cancel("replay")
                st.rerun(scope="fragment")
        elif st.button("Replay from scratch", icon=":material/replay:", use_container_width=True, key="replay",
                       help="Clears the live results, then streams the dataset again. Analytics update afterwards."):
            speed = st.session_state.get("speed", 300)
            b.submit("replay", {"dataset": dataset, "rate": 0 if speed == "Max" else speed, "reset": True})
            st.rerun(scope="fragment")
        c1, c2 = st.columns(2)
        if c1.button("Recompute", icon=":material/calculate:", use_container_width=True, key="batch",
                     disabled=b.get("batch").get("status") in ACTIVE, help="Run the Spark batch job now."):
            b.submit("batch", {"dataset": dataset})
            st.rerun(scope="fragment")
        if c2.button("Reload SEC", icon=":material/account_balance:", use_container_width=True, key="company",
                     disabled=b.get("company").get("status") in ACTIVE,
                     help="Download the company financials from SEC EDGAR again."):
            b.submit("company")
            st.rerun(scope="fragment")
