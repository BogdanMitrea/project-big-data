"""Live (speed-layer) view: everything here comes from Redis."""
from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from market_pipeline.dashboard import data_access as da
from market_pipeline.dashboard.theme import ALERT, SERIES, base

SOURCE_NOTE = {
    "replay": "Simulated replay of historical daily bars, not live exchange data. Windows cover 7 days of event "
              "time.",
    "live": "Yahoo Finance 1-minute bars, delayed about 15 minutes (unofficial; no new bars outside US trading "
            "hours). Windows cover 30 minutes of event time.",
}
EMPTY_HINT = {
    "replay": "No live results yet. The saved market history is streamed automatically once the streaming job is "
              "up; metrics appear here within a few seconds (progress in the left panel).",
    "live": "No delayed market data yet. Switch on **Yahoo 1-minute feed** in the left panel; the first bars arrive "
            "within about a minute.",
}


def render_status(snapshot: da.LiveSnapshot, n_alerts: int) -> None:
    f = da.freshness(snapshot.health)
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Stream", "Running" if f["alive"] else "Not reporting",
              help=f"Heartbeat {f['heartbeat_age_s']:.0f} s ago" if f["heartbeat_age_s"] is not None else "No heartbeat")
    ts = f["last_event_timestamp"]
    if not ts and "latest_event_timestamp" in snapshot.metrics:  # health reset by a restart; results still there
        ts = snapshot.metrics["latest_event_timestamp"].dropna().max() or None
    c2.metric("Latest bar", ts[:16].replace("T", " ") if ts else "–",
              help="Event time (UTC) of the newest processed bar. Shown once new events arrive.")
    c3.metric("Latency", f"{float(f['latency_s']):.1f} s" if f["latency_s"] else "–",
              help="Time from Kafka ingestion to the result in Redis for the newest events. "
                   "High values mean a backlog was being drained.")
    c4.metric("Symbols", f"{len(snapshot.metrics):,}" if not snapshot.metrics.empty else "–")
    c5.metric("Alerts", f"{n_alerts:,}", help="Recent bars whose volume exceeded 3× the recent average.")
    if not f["alive"]:
        st.warning("The streaming job for this source is not reporting, so the numbers may be stale. "
                   "Check the status bar at the top.", icon=":material/warning:")


def render(repo, source: str = "replay") -> None:
    try:
        snap = da.load_live(repo)
    except da.ServiceUnavailable as exc:
        st.error(f"{exc}.", icon=":material/error:")
        return
    render_status(snap, len(snap.alerts))
    if snap.metrics.empty:
        st.info(EMPTY_HINT[source], icon=":material/info:")
        return

    m = snap.metrics.sort_values("symbol")
    st.markdown("#### Latest window per symbol")
    table = pd.DataFrame({
        "Symbol": m["symbol"], "Price (USD)": m["latest_price"].round(2),
        "Change in window": (m["window_price_change_pct"] * 100).round(2),
        "Volume in window": m["window_volume"], "Bars": m["event_count"],
        "Volume alert": m["anomaly_detected"].map({True: "Unusual volume", False: "–"}),
        "Window": [da.window_label(s, e) for s, e in zip(m["window_start"], m["window_end"])],
        "As of (UTC)": m["latest_event_timestamp"].str[:16].str.replace("T", " "),
    })
    st.dataframe(table, hide_index=True, use_container_width=True,
                 column_config={"Change in window": st.column_config.NumberColumn(format="%+.2f %%"),
                                "Volume in window": st.column_config.NumberColumn(format="%.0f")})

    left, right = st.columns([2.2, 1], gap="large")
    with left:
        st.markdown("#### Price and volume")
        sym = st.selectbox("Symbol", list(m["symbol"]), key=f"live_symbol_{source}", label_visibility="collapsed")
        series = da.load_series(repo, sym)
        if series.empty:
            st.info("No price series for this symbol yet.")
        else:
            x = alt.X("time:T", title=None, scale=alt.Scale(type="utc"))
            tip_t = alt.Tooltip("utcyearmonthdatehoursminutes(time):T", title="Time (UTC)")
            price = (alt.Chart(series).mark_line(strokeWidth=1.8, color=SERIES[0])
                     .encode(x=x, y=alt.Y("price:Q", title="Price (USD)", scale=alt.Scale(zero=False)),
                             tooltip=[tip_t, alt.Tooltip("price:Q", format=",.2f", title="Price")]))
            vol = (alt.Chart(series).mark_bar(color="#B9C4CF")
                   .encode(x=x, y=alt.Y("volume:Q", title="Volume", axis=alt.Axis(tickCount=3, format="~s")),
                           tooltip=[tip_t, alt.Tooltip("volume:Q", format=",.0f", title="Volume")]))
            if not snap.alerts.empty:
                a = snap.alerts[snap.alerts["symbol"] == sym].copy()
                if not a.empty:
                    a["time"] = pd.to_datetime(a["event_timestamp"], utc=True)
                    a = a[(a["time"] >= series["time"].min()) & (a["time"] <= series["time"].max())]
                if not a.empty:  # only alerts inside the plotted range, so old ones never stretch the axis
                    pts = (alt.Chart(a).mark_point(size=60, filled=True, color=ALERT, opacity=1)
                           .encode(x=alt.X("time:T", scale=alt.Scale(type="utc")),
                                   y=alt.Y("price:Q", scale=alt.Scale(zero=False)),
                                   tooltip=[alt.Tooltip("event_timestamp:N", title="Time (UTC)"),
                                            alt.Tooltip("volume:Q", format=",.0f", title="Volume")]))
                    price = price + pts
            st.altair_chart(base(price.properties(height=250, title=f"{sym} · price (dots = unusual volume)")),
                            use_container_width=True)
            st.altair_chart(base(vol.properties(height=110)), use_container_width=True)
    with right:
        st.markdown("#### Volume alerts")
        if snap.alerts.empty:
            st.caption("No unusual volume detected so far.")
        else:
            a = snap.alerts.copy()
            a["ratio"] = (a["volume"] / a["baseline_mean_volume"]).round(1)
            st.dataframe(pd.DataFrame({"Symbol": a["symbol"],
                                       "Time (UTC)": a["event_timestamp"].str[:16].str.replace("T", " "),
                                       "× normal": a["ratio"]}),
                         hide_index=True, use_container_width=True, height=380)
            st.caption("Volume compared with the average of the previous 20 bars of the same symbol.")
