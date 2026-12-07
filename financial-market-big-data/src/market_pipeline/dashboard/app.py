"""Streamlit entry point: streamlit run src/market_pipeline/dashboard/app.py"""
from dataclasses import replace

import streamlit as st

from market_pipeline.common.logging import configure_logging
from market_pipeline.config.settings import ConfigError, load_settings
from market_pipeline.dashboard import controls, historical_view, live_view, theme
from market_pipeline.dashboard import data_access as da

st.set_page_config(page_title="Market Intelligence", page_icon=":material/monitoring:", layout="wide",
                   initial_sidebar_state="expanded")
configure_logging()
theme.apply()

try:
    settings = load_settings()
except ConfigError as exc:
    st.error(f"Configuration error: {exc}")
    st.stop()

SOURCES = {"Replay · daily bars": "replay", "Yahoo · 1-minute (delayed)": "live"}


@st.cache_resource
def _repo(_settings, source: str):
    if source == "live":
        return da.redis_repo(replace(_settings, redis=replace(_settings.redis, db=_settings.redis.live_db)))
    return da.redis_repo(_settings)


@st.fragment(run_every=5)
def status_bar() -> None:
    """One line that says which parts of the pipeline are up."""
    chips = [theme.chip("Kafka", "ok" if da.reachable(settings.kafka.bootstrap_servers, 9092) else "bad")]
    try:
        _repo(settings, "replay").ping()
        redis_ok = True
    except Exception:
        redis_ok = False
    chips.append(theme.chip("Redis", "ok" if redis_ok else "bad"))
    try:
        da.load_manifest(settings)
        chips.append(theme.chip("MinIO", "ok"))
    except da.ServiceUnavailable:
        chips.append(theme.chip("MinIO", "bad"))
    if redis_ok:
        for label, src in (("Stream · replay", "replay"), ("Stream · Yahoo", "live")):
            alive = da.freshness(_repo(settings, src).get_health())["alive"]
            chips.append(theme.chip(label, "ok" if alive else "bad"))
        b = controls.board(settings)
        for label, w in (("Ops worker", "ops"), ("Batch worker", "batch")):
            chips.append(theme.chip(label, "ok" if b.worker_alive(w) else "bad"))
    st.markdown(f'<div class="mi-chips">{"".join(chips)}</div>', unsafe_allow_html=True)


@st.fragment(run_every=2)
def control_panel() -> None:
    controls.render(settings)


st.title("Market Intelligence")
st.markdown('<div class="mi-sub">Real-time and historical analytics for 10 US stocks and ETFs, '
            "built on Kafka, Spark, MinIO and Redis.</div>", unsafe_allow_html=True)
status_bar()
with st.sidebar:
    control_panel()

live_tab, hist_tab, comp_tab = st.tabs(["Live", "History", "Company financials"])

with live_tab:
    initial = st.query_params.get("source", "replay")  # ?source=live opens the delayed Yahoo view
    labels = list(SOURCES)
    picked = st.segmented_control("Source", labels, key="live_source", label_visibility="collapsed",
                                  default=labels[1] if initial == "live" else labels[0])
    source = SOURCES[picked or labels[0]]
    st.markdown(f'<div class="mi-source">{live_view.SOURCE_NOTE[source]} Times are event times in UTC; '
                "prices in USD; volume in shares. Refreshes every 3 seconds.</div>", unsafe_allow_html=True)

    @st.fragment(run_every=3)
    def _live():
        live_view.render(_repo(settings, source), source)
    _live()

with hist_tab:
    historical_view.render(settings)

with comp_tab:
    historical_view.render_companies(settings)
