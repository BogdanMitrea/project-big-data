"""Visual system: light, matte, flat. Muted palette, 1px borders instead of shadows, no glow or gradients.

Colours are defined once here and used by the CSS and by every Altair chart.
"""
import altair as alt
import streamlit as st

INK = "#26272B"        # main text
MUTED = "#6E6D68"      # secondary text, axis labels
LINE = "#E3E1DA"       # borders, grid
SURFACE = "#FFFFFF"    # cards
CANVAS = "#F5F4F0"     # page background
ACCENT = "#3F5E7A"     # slate blue (primary actions, first series)
OK, WARN, BAD = "#4F7A5A", "#A67B2E", "#A84A3F"

SERIES = ["#3F5E7A", "#C07A54", "#6E9277", "#B8964A"]  # slate, clay, sage, ochre: fixed order, max 4 series
ALERT = BAD
MAX_COMPARE = len(SERIES)
HEAT = ["#F1EFEA", "#3F5E7A"]
FONT = '-apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, "Helvetica Neue", Arial, sans-serif'

CSS = f"""
<style>
html, body, [class*="css"], .stApp {{ font-family: {FONT}; color: {INK}; }}
.stApp {{ background: {CANVAS}; }}
.block-container {{ padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1280px; }}
h1, h2, h3 {{ font-weight: 600; letter-spacing: -0.01em; color: {INK}; }}
h1 {{ font-size: 1.75rem !important; }}
h3 {{ font-size: 1.1rem !important; }}

/* flat surfaces: no shadows anywhere */
* {{ box-shadow: none !important; text-shadow: none !important; }}

section[data-testid="stSidebar"] {{ background: #EFEDE7; border-right: 1px solid {LINE}; }}
section[data-testid="stSidebar"] .block-container {{ padding-top: 1.5rem; }}

/* metric cards */
div[data-testid="stMetric"] {{ background: {SURFACE}; border: 1px solid {LINE}; border-radius: 10px;
  padding: 0.7rem 0.9rem; }}
div[data-testid="stMetricLabel"] p {{ color: {MUTED}; font-size: 0.75rem; text-transform: uppercase;
  letter-spacing: 0.04em; }}
div[data-testid="stMetricValue"] {{ font-size: clamp(1rem, 1.6vw, 1.4rem); font-weight: 600; color: {INK}; }}

/* buttons: flat, bordered, calm hover */
.stButton > button, .stDownloadButton > button {{ border-radius: 8px; border: 1px solid {LINE};
  background: {SURFACE}; color: {INK}; font-weight: 500; transition: background .15s ease; }}
.stButton > button:hover {{ background: #F0EEE9; border-color: #D6D3CA; color: {INK}; }}
.stButton > button[kind="primary"] {{ background: {ACCENT}; border-color: {ACCENT}; color: #fff; }}
.stButton > button[kind="primary"]:hover {{ background: #344F68; border-color: #344F68; color: #fff; }}
.stButton > button:disabled {{ opacity: .55; }}

/* tabs: simple underline */
.stTabs [data-baseweb="tab-list"] {{ gap: 1.5rem; border-bottom: 1px solid {LINE}; }}
.stTabs [data-baseweb="tab"] {{ padding: 0.4rem 0; background: transparent; }}
.stTabs [aria-selected="true"] p {{ color: {INK}; font-weight: 600; }}
.stTabs [data-baseweb="tab-highlight"] {{ background: {ACCENT}; height: 2px; }}

/* tables, alerts, expanders */
div[data-testid="stDataFrame"] {{ border: 1px solid {LINE}; border-radius: 8px; }}
div[data-testid="stAlert"] {{ border-radius: 8px; border: 1px solid {LINE}; }}
div[data-testid="stExpander"] details {{ border: 1px solid {LINE}; border-radius: 8px; background: {SURFACE}; }}
div[data-testid="stProgress"] > div > div > div > div {{ background: {ACCENT}; }}

/* custom pieces */
.mi-sub {{ color: {MUTED}; margin-top: -0.6rem; margin-bottom: 0.9rem; font-size: 0.95rem; }}
.mi-chips {{ display: flex; flex-wrap: wrap; gap: 0.4rem; margin-bottom: 1.2rem; }}
.mi-chip {{ display: inline-flex; align-items: center; gap: 0.4rem; padding: 0.2rem 0.65rem; border-radius: 999px;
  border: 1px solid {LINE}; background: {SURFACE}; font-size: 0.8rem; color: {INK}; }}
.mi-dot {{ width: 7px; height: 7px; border-radius: 50%; display: inline-block; }}
.mi-step {{ font-size: 0.72rem; font-weight: 600; letter-spacing: 0.06em; text-transform: uppercase; color: {MUTED};
  margin: 0.2rem 0 0.1rem 0; }}
.mi-title {{ font-weight: 600; font-size: 1rem; margin-bottom: 0.15rem; }}
.mi-note {{ color: {MUTED}; font-size: 0.82rem; line-height: 1.35; margin: 0.15rem 0 0.4rem 0; }}
.mi-status {{ font-size: 0.85rem; margin: 0.3rem 0; }}
.mi-card {{ background: {SURFACE}; border: 1px solid {LINE}; border-radius: 10px; padding: 1rem 1.2rem; }}
.mi-source {{ color: {MUTED}; font-size: 0.85rem; margin: 0.1rem 0 0.8rem 0; }}
.mi-flow {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.82rem;
  background: {SURFACE}; border: 1px solid {LINE}; border-radius: 8px; padding: 0.9rem 1rem; white-space: pre;
  overflow-x: auto; color: {INK}; }}
hr {{ border-color: {LINE}; }}
</style>
"""

STATE_COLOR = {"ok": OK, "warn": WARN, "bad": BAD, "idle": "#B4B1A8"}


def apply() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def chip(label: str, state: str) -> str:
    return (f'<span class="mi-chip"><span class="mi-dot" style="background:{STATE_COLOR[state]}"></span>'
            f"{label}</span>")


def color_scale(symbols: list[str]) -> alt.Scale:
    # Colour follows the entity: map by position in the sorted selection kept stable by the caller.
    return alt.Scale(domain=symbols, range=SERIES[: len(symbols)])


def base(chart: alt.Chart) -> alt.Chart:
    return (chart.configure(font=FONT, background="transparent")
            .configure_axis(grid=True, gridColor=LINE, domainColor=LINE, tickColor=LINE, labelColor=MUTED,
                            titleColor=MUTED, labelFontSize=11, titleFontSize=11, titleFontWeight="normal")
            .configure_view(stroke=None)
            .configure_title(color=INK, fontSize=13, fontWeight=600, anchor="start", offset=8)
            .configure_legend(orient="top", title=None, labelFontSize=12, labelColor=INK, symbolStrokeWidth=3))
