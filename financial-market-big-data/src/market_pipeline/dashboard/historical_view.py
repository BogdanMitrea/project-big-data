"""Historical (batch-layer) view: everything here comes from processed Parquet in MinIO."""
from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from market_pipeline.dashboard import data_access as da
from market_pipeline.dashboard.theme import HEAT, INK, MAX_COMPARE, base, color_scale

SOURCE_LABEL = {"historical_replay": "real daily bars", "synthetic_replay": "synthetic sample"}


def render(settings) -> None:
    try:
        mf = _cached_manifest(settings)
        h = _cached_run(settings, mf["run_id"]) if mf else None
    except da.ServiceUnavailable as exc:
        st.error(f"{exc}.", icon=":material/error:")
        return
    if not mf:
        st.info("No historical results yet. They are computed automatically after the market history has been "
                "streamed (about a minute after start-up; progress in the left panel).", icon=":material/info:")
        return
    sources = ", ".join(SOURCE_LABEL.get(s, s) for s in mf.get("sources", []))
    if mf.get("company_records"):
        sources += f" + SEC EDGAR fundamentals ({mf['company_records']} fiscal years)"
    st.markdown(f'<div class="mi-source">Batch run <b>{mf["run_id"]}</b> · {sources} · '
                f'{mf["input_distinct_event_ids"]:,} events · finished {mf["completed_at"][:16].replace("T", " ")} UTC · '
                f'daily bars, simple returns between trading days</div>', unsafe_allow_html=True)
    daily, risk, corr = h["daily_metrics"], h["risk_summary"], h["correlations"]
    _summary(risk)

    symbols = sorted(daily["symbol"].unique())
    pick = sorted(st.multiselect(f"Compare up to {MAX_COMPARE} symbols", symbols, default=symbols[:3],
                                 max_selections=MAX_COMPARE, key="hist_syms"))
    t1, t2, t3, t4 = st.tabs(["Performance", "Risk over time", "Correlation", "Risk table"])
    with t1:
        perf = da.indexed_performance(daily, pick)
        if perf.empty:
            st.info("Select at least one symbol.")
        else:
            ch = (alt.Chart(perf).mark_line(strokeWidth=1.8)
                  .encode(x=alt.X("trade_date:T", title=None),
                          y=alt.Y("indexed:Q", title="Growth of 100 invested", scale=alt.Scale(zero=False)),
                          color=alt.Color("symbol:N", scale=color_scale(pick)),
                          tooltip=["symbol", alt.Tooltip("trade_date:T", title="Date"),
                                   alt.Tooltip("indexed:Q", format=".1f", title="Value")]))
            st.altair_chart(base(ch.properties(height=360)), use_container_width=True)
            st.caption("Closing prices rebased to 100 on the first common date.")
    d = daily[daily["symbol"].isin(pick)].copy()
    d["trade_date"] = pd.to_datetime(d["trade_date"])
    with t2:
        if d.empty:
            st.info("Select at least one symbol.")
        else:
            v = (alt.Chart(d.dropna(subset=["rolling_volatility"])).mark_line(strokeWidth=1.6)
                 .encode(x=alt.X("trade_date:T", title=None),
                         y=alt.Y("rolling_volatility:Q", title="Volatility (20-day σ of daily returns)",
                                 axis=alt.Axis(format="%")),
                         color=alt.Color("symbol:N", scale=color_scale(pick)),
                         tooltip=["symbol", alt.Tooltip("trade_date:T", title="Date"),
                                  alt.Tooltip("rolling_volatility:Q", format=".2%", title="Volatility")]))
            dd = (alt.Chart(d).mark_line(strokeWidth=1.6)
                  .encode(x=alt.X("trade_date:T", title=None),
                          y=alt.Y("drawdown:Q", title="Drop from previous peak", axis=alt.Axis(format="%")),
                          color=alt.Color("symbol:N", scale=color_scale(pick)),
                          tooltip=["symbol", alt.Tooltip("trade_date:T", title="Date"),
                                   alt.Tooltip("drawdown:Q", format=".1%", title="Drawdown")]))
            st.altair_chart(base(v.properties(height=230, title="Volatility")), use_container_width=True)
            st.altair_chart(base(dd.properties(height=230, title="Drawdown")), use_container_width=True)
    with t3:
        if corr.empty:
            st.info("No correlation data.")
        else:
            both = pd.concat([corr, corr.rename(columns={"symbol_a": "symbol_b", "symbol_b": "symbol_a"})])
            diag = pd.DataFrame({"symbol_a": symbols, "symbol_b": symbols, "correlation": 1.0, "n_obs": None})
            full = pd.concat([both, diag])
            heat = (alt.Chart(full).mark_rect(stroke="#F5F4F0", strokeWidth=2)
                    .encode(x=alt.X("symbol_a:N", title=None, sort=symbols, axis=alt.Axis(labelAngle=0)),
                            y=alt.Y("symbol_b:N", title=None, sort=symbols),
                            color=alt.Color("correlation:Q", title="Correlation",
                                            scale=alt.Scale(range=HEAT, domain=[0, 1], clamp=True)),
                            tooltip=["symbol_a", "symbol_b", alt.Tooltip("correlation:Q", format=".2f"), "n_obs"]))
            txt = (alt.Chart(full).mark_text(fontSize=11)
                   .encode(x=alt.X("symbol_a:N", sort=symbols), y=alt.Y("symbol_b:N", sort=symbols),
                           text=alt.Text("correlation:Q", format=".2f"),
                           color=alt.condition("datum.correlation > 0.6", alt.value("white"), alt.value(INK))))
            st.altair_chart(base((heat + txt).properties(height=430)), use_container_width=True)
            st.caption("How closely daily returns move together (1 = always together, 0 = unrelated). "
                       "Negative values use the lightest shade.")
    with t4:
        r = risk.sort_values("symbol")
        table = pd.DataFrame({
            "Symbol": r["symbol"], "From": r["start_date"].astype(str), "To": r["end_date"].astype(str),
            "Total return": r["total_return"] * 100, "Annualized volatility": r["annualized_volatility"] * 100,
            "Max drawdown": r["max_drawdown"] * 100, "Trading days": r["n_days"]})
        fund = h.get("fundamentals")
        cfg = {c: st.column_config.NumberColumn(format="%.1f %%") for c in
               ("Total return", "Annualized volatility", "Max drawdown", "Net margin")}
        if fund is not None and not fund.empty:  # price risk next to company fundamentals (SEC EDGAR join)
            latest = fund[fund["is_latest"]][["symbol", "pe_ratio", "net_margin"]]
            table = table.merge(latest.rename(columns={"symbol": "Symbol", "pe_ratio": "P/E",
                                                       "net_margin": "Net margin"}), on="Symbol", how="left")
            table["Net margin"] = table["Net margin"] * 100
            cfg["P/E"] = st.column_config.NumberColumn(format="%.1f")
        st.dataframe(table, hide_index=True, use_container_width=True, column_config=cfg)
        if fund is not None and not fund.empty:
            st.caption("P/E and net margin come from SEC EDGAR 10-K filings (latest fiscal year); SPY is an ETF.")


def render_companies(settings) -> None:
    """Top-level "Company financials" tab: SEC EDGAR fundamentals joined with prices by the batch job."""
    try:
        mf = _cached_manifest(settings)
        h = _cached_run(settings, mf["run_id"]) if mf else None
    except da.ServiceUnavailable as exc:
        st.error(f"{exc}.", icon=":material/error:")
        return
    fund = h.get("fundamentals") if h else None
    if fund is None or fund.empty:
        _fundamentals(None, [])
        return
    companies = sorted(fund["symbol"].unique())
    pick = sorted(st.multiselect(f"Compare up to {MAX_COMPARE} companies", companies, default=companies[:3],
                                 max_selections=MAX_COMPARE, key="fund_syms"))
    _fundamentals(fund, pick)


def _fundamentals(fund: pd.DataFrame, pick: list[str]) -> None:
    if fund is None or fund.empty:
        st.info("No company financials yet. They are loaded from SEC EDGAR and joined with prices automatically "
                "(progress in the left panel).", icon=":material/info:")
        return
    st.markdown('<div class="mi-source">Annual 10-K figures from SEC EDGAR (US companies only; SPY is an ETF and has '
                "none). P/E uses the latest close in the price data and the latest fiscal year's diluted EPS.</div>",
                unsafe_allow_html=True)
    latest = fund[fund["is_latest"]].sort_values("symbol")
    st.dataframe(pd.DataFrame({
        "Symbol": latest["symbol"], "Company": latest["company_name"],
        "Fiscal year": latest["fiscal_year"].astype(int).astype(str),
        "Revenue ($B)": latest["revenue"] / 1e9, "Net income ($B)": latest["net_income"] / 1e9,
        "Revenue growth": latest["revenue_growth"] * 100, "Net margin": latest["net_margin"] * 100,
        "Return on equity": latest["roe"] * 100, "EPS (diluted)": latest["eps_diluted"],
        "P/E": latest["pe_ratio"]}),
        hide_index=True, use_container_width=True,
        column_config={**{c: st.column_config.NumberColumn(format="%.1f") for c in ("Revenue ($B)", "Net income ($B)")},
                       **{c: st.column_config.NumberColumn(format="%.1f %%") for c in
                          ("Revenue growth", "Net margin", "Return on equity")},
                       "EPS (diluted)": st.column_config.NumberColumn(format="%.2f"),
                       "P/E": st.column_config.NumberColumn(format="%.1f")})
    sel = fund[fund["symbol"].isin(pick)].copy()
    if sel.empty:
        st.caption("Pick companies above to compare revenue and margins over time.")
        return
    sel["Revenue ($B)"] = sel["revenue"] / 1e9
    sel["fy"] = sel["fiscal_year"].astype(int).astype(str)
    sym_scale = color_scale(sorted(sel["symbol"].unique()))
    rev = (alt.Chart(sel).mark_bar(width={"band": 0.8})
           .encode(x=alt.X("fy:N", title="Fiscal year"), xOffset="symbol:N",
                   y=alt.Y("Revenue ($B):Q", title="Revenue ($B)"),
                   color=alt.Color("symbol:N", scale=sym_scale),
                   tooltip=["symbol", alt.Tooltip("fy:N", title="Fiscal year"),
                            alt.Tooltip("Revenue ($B):Q", format=",.1f")]))
    margin = (alt.Chart(sel.dropna(subset=["net_margin"])).mark_line(point=True, strokeWidth=1.8)
              .encode(x=alt.X("fy:N", title="Fiscal year"),
                      y=alt.Y("net_margin:Q", title="Net margin", axis=alt.Axis(format="%")),
                      color=alt.Color("symbol:N", scale=sym_scale),
                      tooltip=["symbol", alt.Tooltip("fy:N", title="Fiscal year"),
                               alt.Tooltip("net_margin:Q", format=".1%", title="Net margin")]))
    c1, c2 = st.columns(2, gap="large")
    c1.altair_chart(base(rev.properties(height=280, title="Revenue by fiscal year")), use_container_width=True)
    c2.altair_chart(base(margin.properties(height=280, title="Net margin by fiscal year")), use_container_width=True)


def _summary(risk: pd.DataFrame) -> None:
    if risk.empty:
        return
    best = risk.loc[risk["total_return"].idxmax()]
    calm = risk.loc[risk["annualized_volatility"].idxmin()]
    wild = risk.loc[risk["annualized_volatility"].idxmax()]
    deep = risk.loc[risk["max_drawdown"].idxmin()]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Top return", f"{best['symbol']} {best['total_return']:+.0%}", help="Total return over the period.")
    c2.metric("Calmest", f"{calm['symbol']} {calm['annualized_volatility']:.0%}",
              help="Lowest annualized volatility of daily returns.")
    c3.metric("Most volatile", f"{wild['symbol']} {wild['annualized_volatility']:.0%}",
              help="Highest annualized volatility of daily returns.")
    c4.metric("Deepest drop", f"{deep['symbol']} {deep['max_drawdown']:.0%}",
              help="Largest fall from a previous peak (maximum drawdown).")


@st.cache_data(ttl=5, show_spinner=False)
def _cached_manifest(_settings):
    return da.load_manifest(_settings)


@st.cache_data(show_spinner="Loading batch results from MinIO…", max_entries=4)
def _cached_run(_settings, run_id: str):
    return da.load_run(_settings, run_id)
