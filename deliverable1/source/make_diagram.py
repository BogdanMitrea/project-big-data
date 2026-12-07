import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

BLUE, ORANGE, GRAY, INK = "#2a78d6", "#eb6834", "#8a8a85", "#1a1a19"
fig, ax = plt.subplots(figsize=(13, 6.6))
ax.set_xlim(0, 13); ax.set_ylim(0, 6.6); ax.axis("off")

def box(x, y, w, h, title, sub="", c=GRAY, dashed=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12", fc="white",
                                ec=c, lw=1.8, ls="--" if dashed else "-"))
    ax.add_patch(FancyBboxPatch((x, y), 0.12, h, boxstyle="round,pad=0,rounding_size=0.05", fc=c, ec=c))
    ax.text(x + 0.25, y + h - 0.28, title, fontsize=10, fontweight="bold", color=INK, va="top")
    if sub:
        ax.text(x + 0.25, y + h - 0.62, sub, fontsize=8.3, color="#444", va="top", linespacing=1.35)

def arrow(a, b, c=GRAY, rad=0.0):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=14, lw=1.8, color=c,
                                 connectionstyle=f"arc3,rad={rad}"))

for x, t in ((0.1, "DATA SOURCES"), (3.2, "INGESTION"), (6.2, "PROCESSING"), (9.4, "STORAGE"), (11.5, "SERVING")):
    ax.text(x + 0.05, 6.35, t, fontsize=9, color="#666", fontweight="bold")

# sources
box(0.1, 5.0, 2.6, 1.15, "Historical prices", "Yahoo Finance daily OHLCV\n10 symbols, 5 years, Parquet")
box(0.1, 3.65, 2.6, 1.15, "Replay stream", "Historical bars replayed\n(SIMULATED, default)")
box(0.1, 2.3, 2.6, 1.15, "Delayed live bars", "Yahoo 1-min bars, ~15 min\ndelay (optional)", dashed=True)
box(0.1, 0.95, 2.6, 1.15, "Company data", "SEC EDGAR public API\n(optional extension)", dashed=True)
# ingestion
box(3.2, 2.2, 2.5, 2.9, "Python collectors", "Normalise provider fields\nValidate schema, prices,\nvolumes, timestamps\nInvalid -> dead-letter topic")
box(3.2, 0.75, 2.5, 1.2, "Apache Kafka", "market-events (replay)\nmarket-events-live")
# processing
box(6.2, 4.3, 2.8, 1.8, "Raw archiver", "Kafka consumer -> Parquet\npartitioned by event date", c=BLUE)
box(6.2, 2.35, 2.8, 1.65, "PySpark batch", "Returns, rolling volatility,\nmax drawdown, correlations", c=BLUE)
box(6.2, 0.45, 2.8, 1.65, "Spark Streaming", "Structured Streaming:\nevent-time windows,\nvolume-anomaly detection", c=ORANGE)
# storage
box(9.4, 3.3, 1.95, 2.8, "MinIO data lake", "S3-compatible\nParquet\nraw/ + processed/", c=BLUE)
box(9.4, 0.45, 1.95, 1.65, "Redis", "Latest metrics,\nrecent alerts,\nhealth", c=ORANGE)
# serving
box(11.5, 1.6, 1.4, 3.3, "Streamlit", "Live metrics\nHistorical\nanalytics\nAnomaly alerts\nData freshness", c=GRAY)

# arrows
arrow((2.7, 5.55), (3.2, 4.7)); arrow((2.7, 4.2), (3.2, 4.0)); arrow((2.7, 2.85), (3.2, 3.2)); arrow((2.7, 1.5), (3.2, 2.5))
arrow((4.45, 2.2), (4.45, 1.95))
arrow((5.7, 1.7), (6.2, 4.7), BLUE, rad=-0.12)           # kafka -> archiver
arrow((5.7, 1.2), (6.2, 1.2), ORANGE)                    # kafka -> streaming
arrow((9.0, 5.0), (9.4, 5.0), BLUE)                      # archiver -> lake
arrow((9.4, 3.75), (9.0, 3.6), BLUE); arrow((9.0, 2.75), (9.4, 3.45), BLUE)  # lake <-> batch
arrow((9.0, 1.3), (9.4, 1.3), ORANGE)                    # streaming -> redis
arrow((11.35, 4.4), (11.5, 4.1), BLUE); arrow((11.35, 1.5), (11.5, 2.3), ORANGE)

ax.text(6.5, 0.1, "Blue = batch path    Orange = speed path    Dashed = optional    "
        "Replay and delayed-live streams use separate topics and streaming instances", fontsize=8.5, color="#555")
fig.savefig("architecture_diagram.png", dpi=170, bbox_inches="tight", facecolor="white")
